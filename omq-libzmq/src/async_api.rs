//! Small C ABI for operations that must remain asynchronous across FFI.

use std::ffi::c_void;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use omq_tokio::Message;
use omq_tokio::engine::StateSignal;

use crate::context::WorkGuard;
use crate::error::{ETERM, fail};
use crate::notify::NotifyHandle;
use crate::send_recv::{send_errno, send_when_connected, waits_for_ready_peer};

const ROUTED_MESSAGE_MAGIC: &[u8; 8] = b"OMQROUTE";

#[allow(unreachable_pub)]
pub type OMQAsyncCallback = extern "C" fn(*mut c_void, i32);

#[derive(Debug)]
pub struct OmqAsyncTask {
    cancel: Arc<StateSignal>,
    _join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Completion {
    callback: Option<OMQAsyncCallback>,
    userdata: usize,
    // Dropped after `Drop::drop` runs the callback, so term waits for it.
    _work: WorkGuard,
}

impl Completion {
    fn finish(&mut self, status: i32) {
        if let Some(callback) = self.callback.take() {
            callback(self.userdata as *mut c_void, status);
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        // Runtime teardown may drop the send before it is ever polled.
        self.finish(ETERM);
    }
}

fn decode_message(encoded: *const u8, length: usize) -> Option<Message> {
    if encoded.is_null() || length < 8 {
        return None;
    }

    // SAFETY: caller supplies a readable buffer of `length` bytes.
    let bytes = unsafe { std::slice::from_raw_parts(encoded, length) };
    let (count, routing_id, table_start) = if bytes.starts_with(ROUTED_MESSAGE_MAGIC) {
        if length < 20 {
            return None;
        }

        let routing_id = u32::from_le_bytes(bytes[8..12].try_into().ok()?);
        if routing_id == 0 {
            return None;
        }

        let count = usize::try_from(u64::from_le_bytes(bytes[12..20].try_into().ok()?)).ok()?;
        (count, Some(routing_id), 20usize)
    } else {
        let count = usize::try_from(u64::from_le_bytes(bytes[..8].try_into().ok()?)).ok()?;
        (count, None, 8usize)
    };

    let table_end = table_start.checked_add(count.checked_mul(8)?)?;
    if table_end > length {
        return None;
    }

    let mut parts = Vec::with_capacity(count);
    let mut offset = table_end;

    for index in 0..count {
        let start = table_start + index * 8;
        let size =
            usize::try_from(u64::from_le_bytes(bytes[start..start + 8].try_into().ok()?)).ok()?;
        let end = offset.checked_add(size)?;

        if end > length {
            return None;
        }

        parts.push(Bytes::copy_from_slice(&bytes[offset..end]));
        offset = end;
    }

    if offset != length {
        return None;
    }

    let message = Message::multipart(parts);
    Some(match routing_id {
        Some(routing_id) => message.with_routing_id(routing_id),
        None => message,
    })
}

/// Copy an encoded multipart message and submit it asynchronously. The callback
/// receives 0 once the message is sent, or the errno of `zmq_send`. After
/// `ECANCELED` the message is not sent.
#[unsafe(no_mangle)]
pub extern "C" fn omq_socket_send_async(
    socket_ptr: *mut c_void,
    encoded: *const u8,
    encoded_len: usize,
    callback: Option<OMQAsyncCallback>,
    userdata: *mut c_void,
) -> *mut OmqAsyncTask {
    if socket_ptr.is_null() {
        fail(libc::ENOTSOCK);
        return std::ptr::null_mut();
    }

    let Some(message) = decode_message(encoded, encoded_len) else {
        fail(libc::EINVAL);
        return std::ptr::null_mut();
    };

    // SAFETY: socket_ptr is an active zmq socket handle, represented by Arc<OmqSocket>.
    let socket = match unsafe { crate::handle::socket(socket_ptr) } {
        Ok(socket) => socket.clone(),
        Err(errno) => {
            fail(errno);
            return std::ptr::null_mut();
        }
    };

    if let Err(errno) = crate::socket::materialize_for_io(&socket) {
        fail(errno);
        return std::ptr::null_mut();
    }

    let Some(inner) = socket.inner.get().cloned() else {
        fail(ETERM);
        return std::ptr::null_mut();
    };

    let Some(runtime) = socket.ctx.handle().cloned() else {
        fail(ETERM);
        return std::ptr::null_mut();
    };

    let cancel = Arc::new(StateSignal::new());
    let cancel_seen = cancel.generation();
    let cancel_wait = cancel.clone();
    let context = socket.ctx.clone();
    let socket_type = socket.socket_type;
    let gated = waits_for_ready_peer(&socket);
    // The next request becomes input with the reply.
    let replies = socket.socket_type == omq_tokio::SocketType::Rep;
    let notify = (replies && socket.notify.is_watched()).then(|| socket.notify.clone());
    let mut completion = Completion {
        callback,
        userdata: userdata as usize,
        _work: context.begin_work(),
    };

    let join = runtime.spawn(async move {
        let status = tokio::select! {
            biased;
            () = context.wait_for_shutdown() => ETERM,
            () = cancel_wait.changed_after(cancel_seen) => libc::ECANCELED,
            result = send_when_connected(&inner, gated, message) => match result {
                Ok(()) => 0,
                Err(error) => send_errno(socket_type, &error),
            },
        };

        if let Some(notify) = notify {
            notify.recv_notifier().signal();
        }
        completion.finish(status);
    });

    Box::into_raw(Box::new(OmqAsyncTask {
        cancel,
        _join: Mutex::new(Some(join)),
    }))
}

/// Request cancellation of a live async send task; a null handle is ignored.
#[unsafe(no_mangle)]
pub extern "C" fn omq_async_task_cancel(task: *mut OmqAsyncTask) {
    if task.is_null() {
        return;
    }

    // SAFETY: caller retains ownership of the task handle until free.
    let task = unsafe { &*task };
    task.cancel.notify_changed();
}

/// Release an async task handle; this does not wait for or cancel its callback.
#[unsafe(no_mangle)]
pub extern "C" fn omq_async_task_free(task: *mut OmqAsyncTask) {
    if task.is_null() {
        return;
    }

    // SAFETY: caller owns this task handle and frees it exactly once.
    drop(unsafe { Box::from_raw(task) });
}

#[cfg(test)]
mod tests;
