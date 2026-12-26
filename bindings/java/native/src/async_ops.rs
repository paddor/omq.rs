//! Java future completion and asynchronous operations.

use crate::convert::optional_duration_from_millis;
use crate::error::{guard, jni_error, throw_omq};
use crate::message::{
    bytes_from_parts, java_message, message_to_java_object, received_message_object,
};
use crate::socket::recv::receive_any_loop;
use crate::socket::socket_from_handle;
use jni::objects::{GlobalRef, JClass, JLongArray, JObject, JObjectArray, JValue};
use jni::sys::{JNI_FALSE, JNI_TRUE, jboolean, jint, jlong, jobject};
use jni::{JNIEnv, JavaVM};
use omq_tokio::blocking::Socket as BlockingSocket;
use omq_tokio::{Error, Message};
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::task::AbortHandle;

#[derive(Default)]
enum Outcome {
    #[default]
    Open,
    Finished,
    GivenUp,
}

struct JavaAsyncTask {
    abort: AbortHandle,
    outcome: Arc<Mutex<Outcome>>,
}

fn lock(outcome: &Mutex<Outcome>) -> MutexGuard<'_, Outcome> {
    outcome.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Polls `work` only under the lock, so it takes or sends no message once the
/// Java future was completed from elsewhere.
async fn unless_given_up<T>(
    outcome: Arc<Mutex<Outcome>>,
    work: impl Future<Output = T>,
) -> Option<T> {
    let mut work = pin!(work);
    poll_fn(|cx| {
        let mut outcome = lock(&outcome);
        if matches!(*outcome, Outcome::GivenUp) {
            return Poll::Ready(None);
        }
        let result = work.as_mut().poll(cx);
        if result.is_ready() {
            *outcome = Outcome::Finished;
        }
        result.map(Some)
    })
    .await
}

/// Turns the result of a finished task into a Java object. It runs in a call
/// of `Native.asyncTaskResult`, so that `FindClass` uses the class loader of
/// OMQ.java and the VM frees the local references. On a runtime thread it
/// would use the system class loader and nothing would free them.
type TaskResult = Box<dyn for<'l> FnOnce(&mut JNIEnv<'l>) -> Result<JObject<'l>, Error> + Send>;

/// A Java `NativeFuture` whose native task has not finished.
struct PendingFuture {
    jvm: JavaVM,
    future: GlobalRef,
}

impl PendingFuture {
    fn new(env: &JNIEnv<'_>, future: &JObject<'_>) -> Result<Self, Error> {
        Ok(Self {
            jvm: env.get_java_vm().map_err(jni_error)?,
            future: env.new_global_ref(future).map_err(jni_error)?,
        })
    }

    fn finish(&self, result: TaskResult) {
        let Ok(mut env) = self.jvm.attach_current_thread_as_daemon() else {
            return;
        };
        let result = Box::into_raw(Box::new(result)) as jlong;
        let called = env.call_method(&self.future, "taskFinished", "(J)V", &[result.into()]);
        if called.is_err() {
            let _ = env.exception_clear();
        }
    }

    /// Runs `work` on `runtime` and completes the future with its result,
    /// which `to_java` converts. Returns the task's handle.
    fn complete_with<T: Send + 'static>(
        self,
        runtime: &Handle,
        work: impl Future<Output = Result<T, Error>> + Send + 'static,
        to_java: impl for<'l> FnOnce(&mut JNIEnv<'l>, T) -> Result<JObject<'l>, Error> + Send + 'static,
    ) -> jlong {
        let outcome = Arc::<Mutex<Outcome>>::default();
        let task = unless_given_up(Arc::clone(&outcome), work);
        let pending = OpenFuture {
            future: self,
            outcome: Arc::clone(&outcome),
        };
        let join = runtime.spawn(async move {
            if let Some(result) = task.await {
                let to_java: TaskResult = Box::new(move |env| to_java(env, result?));
                pending.future.finish(to_java);
            }
        });
        let abort = join.abort_handle();
        Box::into_raw(Box::new(JavaAsyncTask { abort, outcome })) as jlong
    }
}

/// Fails the Java future if its task is dropped open. A context that ends
/// drops tasks that have not seen yet that their socket is closed.
struct OpenFuture {
    future: PendingFuture,
    outcome: Arc<Mutex<Outcome>>,
}

impl Drop for OpenFuture {
    fn drop(&mut self) {
        let mut outcome = lock(&self.outcome);
        if !matches!(*outcome, Outcome::Open) {
            return;
        }
        *outcome = Outcome::Finished;
        drop(outcome);
        self.future.finish(Box::new(|_env| Err(Error::Closed)));
    }
}

/// Returns the result of a finished task, or throws its error.
#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_asyncTaskResult(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    result: jlong,
) -> jobject {
    guard(&mut env, std::ptr::null_mut(), |env| {
        // SAFETY: Java passes each pointer that `PendingFuture::finish` made
        // here once.
        let result = unsafe { Box::from_raw(result as *mut TaskResult) };
        match result(env) {
            Ok(object) => object.into_raw(),
            Err(error) => {
                // The VM's own exception, such as OutOfMemoryError, says more.
                if !env.exception_check().unwrap_or(false) {
                    throw_omq(env, error);
                }
                std::ptr::null_mut()
            }
        }
    })
}

fn receive_event_object<'local>(
    env: &mut JNIEnv<'local>,
    socket: &GlobalRef,
    message: Message,
) -> Result<JObject<'local>, Error> {
    let message = message_to_java_object(env, message)?;
    let socket = env.new_local_ref(socket.as_obj()).map_err(jni_error)?;
    env.new_object(
        "io/omq/ReceiveEvent",
        "(Lio/omq/Socket;Lio/omq/Message;)V",
        &[JValue::Object(&socket), JValue::Object(&message)],
    )
    .map_err(jni_error)
}

fn optional_receive_event_object<'local>(
    env: &mut JNIEnv<'local>,
    event: Option<(GlobalRef, Message)>,
) -> Result<JObject<'local>, Error> {
    match event {
        Some((socket, message)) => {
            let event = receive_event_object(env, &socket, message)?;
            env.call_static_method(
                "java/util/Optional",
                "of",
                "(Ljava/lang/Object;)Ljava/util/Optional;",
                &[JValue::Object(&event)],
            )
            .and_then(|value| value.l())
            .map_err(jni_error)
        }
        None => env
            .call_static_method("java/util/Optional", "empty", "()Ljava/util/Optional;", &[])
            .and_then(|value| value.l())
            .map_err(jni_error),
    }
}

/// Gives up a task and frees its handle. False if the task has finished: then
/// it completes the Java future.
#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_asyncTaskCancel(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
) -> jboolean {
    guard(&mut env, JNI_FALSE, |_env| {
        if handle == 0 {
            return JNI_TRUE;
        }
        // SAFETY: Java passes each handle of `complete_with` here once.
        let task = unsafe { Box::from_raw(handle as *mut JavaAsyncTask) };
        let mut outcome = lock(&task.outcome);
        if matches!(*outcome, Outcome::Finished) {
            return JNI_FALSE;
        }
        *outcome = Outcome::GivenUp;
        drop(outcome);
        task.abort.abort();
        JNI_TRUE
    })
}

/// Returns the handle of a started task, or throws.
fn task_or_throw(env: &mut JNIEnv<'_>, task: Result<jlong, Error>) -> jlong {
    task.unwrap_or_else(|error| {
        throw_omq(env, error);
        0
    })
}

fn receive_any_entries(
    env: &mut JNIEnv<'_>,
    sockets: &JObjectArray<'_>,
    handles: &JLongArray<'_>,
) -> Result<(Handle, Vec<(BlockingSocket, GlobalRef)>), Error> {
    let len = env.get_array_length(sockets).map_err(jni_error)?;
    if len <= 0 {
        return Err(Error::Config("at least one socket is required".to_string()));
    }
    if env.get_array_length(handles).map_err(jni_error)? != len {
        return Err(Error::Config("socket and handle arrays differ".to_string()));
    }
    let mut raw_handles = vec![0; len as usize];
    env.get_long_array_region(handles, 0, &mut raw_handles)
        .map_err(jni_error)?;
    let mut entries = Vec::with_capacity(len as usize);
    for i in 0..len {
        let java_socket = env
            .get_object_array_element(sockets, i)
            .map_err(jni_error)?;
        if java_socket.is_null() {
            return Err(Error::Config(format!("socket {i} must not be null")));
        }
        let socket = socket_from_handle(raw_handles[i as usize])?.materialize()?;
        let java_socket = env.new_global_ref(&java_socket).map_err(jni_error)?;
        entries.push((socket, java_socket));
    }
    let runtime = socket_from_handle(raw_handles[0])?.context().handle();
    Ok((runtime.clone(), entries))
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_receiveAnyAsync(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    sockets: JObjectArray<'_>,
    handles: JLongArray<'_>,
    future: JObject<'_>,
) -> jlong {
    guard(&mut env, 0, |env| {
        let task = (|| {
            let future = PendingFuture::new(env, &future)?;
            let (runtime, entries) = receive_any_entries(env, &sockets, &handles)?;
            let receive = receive_any_loop(entries, None);
            Ok(future.complete_with(&runtime, receive, |env, event| {
                let (socket, message) = event.ok_or(Error::Closed)?;
                receive_event_object(env, &socket, message)
            }))
        })();
        task_or_throw(env, task)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_receiveAnyAsyncOptional(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    sockets: JObjectArray<'_>,
    handles: JLongArray<'_>,
    timeout_millis: jlong,
    future: JObject<'_>,
) -> jlong {
    guard(&mut env, 0, |env| {
        let task = (|| {
            let timeout = optional_duration_from_millis(timeout_millis)?;
            let future = PendingFuture::new(env, &future)?;
            let (runtime, entries) = receive_any_entries(env, &sockets, &handles)?;
            let receive = receive_any_loop(entries, timeout);
            Ok(future.complete_with(&runtime, receive, optional_receive_event_object))
        })();
        task_or_throw(env, task)
    })
}

async fn within<T>(
    timeout: Option<Duration>,
    work: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match timeout {
        Some(timeout) => tokio::time::timeout(timeout, work)
            .await
            .unwrap_or(Err(Error::Timeout)),
        None => work.await,
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_socketSendAsync(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
    parts: JObjectArray<'_>,
    routing_id: jint,
    timeout_millis: jlong,
    future: JObject<'_>,
) -> jlong {
    guard(&mut env, 0, |env| {
        let task = (|| {
            let socket = socket_from_handle(handle)?;
            let timeout = optional_duration_from_millis(timeout_millis)?;
            let future = PendingFuture::new(env, &future)?;
            let message = java_message(bytes_from_parts(env, parts)?, routing_id)?;
            let runtime = socket.context().handle();
            let earlier = socket.earlier_sends();
            let socket = socket.materialize()?.into_async();
            let send = async move {
                earlier.await?;
                socket.send(message).await
            };
            Ok(
                future.complete_with(runtime, within(timeout, send), |_env, ()| {
                    Ok(JObject::null())
                }),
            )
        })();
        task_or_throw(env, task)
    })
}

/// Starts a receive that completes `future` with the message as `to_java`
/// makes it.
fn start_receive(
    env: &JNIEnv<'_>,
    handle: jlong,
    timeout_millis: jlong,
    future: &JObject<'_>,
    to_java: impl for<'l> FnOnce(&mut JNIEnv<'l>, Message) -> Result<JObject<'l>, Error>
    + Send
    + 'static,
) -> Result<jlong, Error> {
    let socket = socket_from_handle(handle)?;
    let timeout = optional_duration_from_millis(timeout_millis)?;
    let future = PendingFuture::new(env, future)?;
    let runtime = socket.context().handle();
    let socket = socket.materialize()?.into_async();
    let receive = within(timeout, async move { socket.recv().await });
    Ok(future.complete_with(runtime, receive, to_java))
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_socketRecvAsync(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
    timeout_millis: jlong,
    future: JObject<'_>,
) -> jlong {
    guard(&mut env, 0, |env| {
        let task = start_receive(env, handle, timeout_millis, &future, message_to_java_object);
        task_or_throw(env, task)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_socketRecvFromAsync(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
    timeout_millis: jlong,
    future: JObject<'_>,
) -> jlong {
    guard(&mut env, 0, |env| {
        let task = start_receive(
            env,
            handle,
            timeout_millis,
            &future,
            received_message_object,
        );
        task_or_throw(env, task)
    })
}
