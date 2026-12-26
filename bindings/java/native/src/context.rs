//! Context handles and lifecycle.

use crate::error::{guard, jni_error, throw_java, throw_omq};
use jni::JNIEnv;
use jni::objects::JClass;
use jni::sys::{jint, jlong, jlongArray};
use omq_tokio::{Context, ContextConfig, Error};
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, Weak};

/// The open contexts by share key.
static CONTEXTS: LazyLock<Mutex<HashMap<u128, Weak<SharedContext>>>> =
    LazyLock::new(Mutex::default);

fn contexts() -> MutexGuard<'static, HashMap<u128, Weak<SharedContext>>> {
    CONTEXTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A context that its Java handles and their sockets share. The last of them
/// terminates it, because a call on a terminated context panics.
pub(crate) struct SharedContext(Context);

impl SharedContext {
    fn new(ctx: Context) -> Arc<Self> {
        let key = ctx.share_key();
        let shared = Arc::new(Self(ctx));
        contexts().insert(key, Arc::downgrade(&shared));
        shared
    }
}

impl Deref for SharedContext {
    type Target = Context;

    fn deref(&self) -> &Context {
        &self.0
    }
}

impl Drop for SharedContext {
    fn drop(&mut self) {
        contexts().remove(&self.0.share_key());
        self.0.term();
    }
}

fn into_handle(ctx: Arc<SharedContext>) -> jlong {
    Box::into_raw(Box::new(ctx)) as jlong
}

pub(crate) fn context_from_handle(handle: jlong) -> Result<&'static Arc<SharedContext>, Error> {
    if handle == 0 {
        return Err(Error::Closed);
    }
    // SAFETY: Java uses a handle only until it passes it to `contextClose`.
    Ok(unsafe { &*(handle as *const Arc<SharedContext>) })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_contextCreate(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    io_threads: jint,
) -> jlong {
    guard(&mut env, 0, |env| {
        if io_threads <= 0 {
            throw_java(
                env,
                "java/lang/IllegalArgumentException",
                "ioThreads must be greater than zero",
            );
            return 0;
        }

        into_handle(SharedContext::new(Context::with_config(ContextConfig {
            io_threads: io_threads as usize,
        })))
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_contextClose(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
) {
    guard(&mut env, (), |_env| {
        if handle != 0 {
            // SAFETY: Java passes each handle here once.
            drop(unsafe { Box::from_raw(handle as *mut Arc<SharedContext>) });
        }
    });
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_contextShareKey(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    handle: jlong,
) -> jlongArray {
    guard(&mut env, std::ptr::null_mut(), |env| {
        let result = (|| {
            let ctx = context_from_handle(handle)?;
            let key = ctx.share_key();
            let high = (key >> 64) as u64 as jlong;
            let low = key as u64 as jlong;
            let out = env.new_long_array(2).map_err(jni_error)?;
            env.set_long_array_region(&out, 0, &[high, low])
                .map_err(jni_error)?;
            Ok(out.into_raw())
        })();
        match result {
            Ok(value) => value,
            Err(error) => {
                throw_omq(env, error);
                std::ptr::null_mut()
            }
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_io_omq_Native_contextFromShareKey(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    high: jlong,
    low: jlong,
) -> jlong {
    guard(&mut env, 0, |_env| {
        let key = ((high as u64 as u128) << 64) | (low as u64 as u128);
        let ctx = contexts().get(&key).and_then(Weak::upgrade);
        ctx.map_or(0, into_handle)
    })
}
