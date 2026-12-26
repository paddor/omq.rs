//! Receive operations and buffer conversion.

use crate::cancel::OmqGoCancel;
use crate::convert::bytes_from_c_mut;
use crate::error::{AGAIN, CANCELED, CLOSED, CONFIG, status_from_result};
use crate::ffi::{OmqGoMessage, OmqGoPart, OmqGoStatus};
use crate::message::{message_from_c, message_to_c};
use crate::socket::OmqGoSocket;
use crate::socket::read_ahead::Next;
use futures::future::{Either, select, select_all};
use omq_tokio::blocking::{BlockingRecvCancel, Socket as BlockingSocket};
use omq_tokio::{Error, Message};
use std::sync::atomic::Ordering;
use std::{ptr, slice};

fn recv_ready(socket: &OmqGoSocket) -> Result<Message, Error> {
    if socket.closed.load(Ordering::Acquire) {
        return Err(Error::Closed);
    }

    socket
        .read_ahead
        .next(&socket.materialize()?)?
        .ok_or(Error::WouldBlock)
}

fn recv_cancelable(
    socket: &OmqGoSocket,
    cancel: &BlockingRecvCancel,
) -> Result<Option<Message>, Error> {
    if socket.closed.load(Ordering::Acquire) {
        return Err(Error::Closed);
    }

    let native = socket.materialize()?;
    let _waiting = match socket.read_ahead.next_or_wait(&native)? {
        Next::Message(message) => return Ok(Some(message)),
        Next::Wait(waiting) => waiting,
    };
    cancel.register_current_thread_once();
    let mut received = Vec::with_capacity(1);
    native.recv_many_registered_cancelable_into(1, cancel, &mut received)?;
    Ok(received.pop())
}

struct ReceiveAnyEntry<'a> {
    index: usize,
    socket: &'a OmqGoSocket,
    native: BlockingSocket,
}

/// Without `cancel`, returns at once. Otherwise returns `None` only after it.
async fn receive_any(
    entries: Vec<ReceiveAnyEntry<'_>>,
    cancel: Option<&OmqGoCancel>,
) -> Result<Option<(usize, Message)>, Error> {
    loop {
        // From before the look at the sockets, so that it misses nothing.
        let put_back = select_all(
            entries
                .iter()
                .map(|entry| Box::pin(entry.socket.read_ahead.next_put_back())),
        );
        let mut waiting = Vec::with_capacity(entries.len());
        for entry in &entries {
            if entry.socket.closed.load(Ordering::Acquire) {
                return Err(Error::Closed);
            }
            match entry.socket.read_ahead.next_or_wait(&entry.native)? {
                Next::Message(message) => return Ok(Some((entry.index, message))),
                Next::Wait(wait) => waiting.push(wait),
            }
        }
        let Some(cancel) = cancel else {
            return Ok(None);
        };

        // Async receives are cancel-safe: the losers consume nothing.
        let received = select_all(entries.iter().map(|entry| {
            let index = entry.index;
            let socket = entry.native.clone_shared().into_async();
            Box::pin(async move { socket.recv().await.map(|message| (index, message)) })
        }));
        let canceled = std::pin::pin!(cancel.canceled());
        match select(received, select(canceled, put_back)).await {
            Either::Left(((result, _, _), _)) => return result.map(Some),
            Either::Right((Either::Left(_), _)) => return Ok(None),
            Either::Right((Either::Right(_), _)) => {}
        }
    }
}

fn copy_message_into(message: &Message, destination: &mut [u8]) -> Result<usize, Error> {
    if message.len() != 1 {
        return Err(Error::Config(
            "RecvInto requires a single-part message".to_string(),
        ));
    }
    let part = message
        .part_slice(0)
        .ok_or_else(|| Error::Config("missing message part".to_string()))?;
    if part.len() > destination.len() {
        return Err(Error::MessageTooLarge {
            size: part.len(),
            max: destination.len(),
        });
    }
    destination[..part.len()].copy_from_slice(part);
    Ok(part.len())
}

/// Receives from the first ready socket. Waits for one until `cancel` fires, or
/// not at all if that is null.
#[unsafe(no_mangle)]
pub extern "C" fn omq_go_receive_any(
    sockets: *const *mut OmqGoSocket,
    socket_count: usize,
    cancel: *const OmqGoCancel,
    index: *mut usize,
    out: *mut OmqGoMessage,
) -> OmqGoStatus {
    if socket_count == 0 {
        return OmqGoStatus::err(CONFIG, "receive-any requires at least one socket");
    }
    if sockets.is_null() || index.is_null() || out.is_null() {
        return OmqGoStatus::err(CONFIG, "null receive-any pointer");
    }
    unsafe {
        *index = 0;
        *out = OmqGoMessage {
            parts: ptr::null_mut(),
            part_count: 0,
            routing_id: 0,
        };
    }

    let raw_sockets = unsafe { slice::from_raw_parts(sockets, socket_count) };
    let mut entries = Vec::with_capacity(socket_count);
    for (entry_index, socket) in raw_sockets.iter().copied().enumerate() {
        if socket.is_null() {
            return OmqGoStatus::err(CONFIG, "receive-any socket is null");
        }
        let socket = unsafe { &*socket };
        if socket.closed.load(Ordering::Acquire) {
            return OmqGoStatus::err(CLOSED, "socket closed");
        }
        match socket.materialize() {
            Ok(native) => entries.push(ReceiveAnyEntry {
                index: entry_index,
                socket,
                native,
            }),
            Err(error) => return OmqGoStatus::from_error(error),
        }
    }

    let cancel = unsafe { cancel.as_ref() };
    let ctx = entries[0].socket.ctx.clone();
    match ctx.block_on(receive_any(entries, cancel)) {
        Ok(Some((event_index, message))) => unsafe {
            *index = event_index;
            *out = message_to_c(message);
            OmqGoStatus::ok()
        },
        Ok(None) if cancel.is_none() => OmqGoStatus::err(AGAIN, "operation would block"),
        Ok(None) => OmqGoStatus::err(CANCELED, "operation canceled"),
        Err(error) => OmqGoStatus::from_error(error),
    }
}

/// Returns a received message, so that the next receive gets it.
#[unsafe(no_mangle)]
pub extern "C" fn omq_go_socket_put_back(
    socket: *mut OmqGoSocket,
    parts: *const OmqGoPart,
    part_count: usize,
    routing_id: u32,
) -> OmqGoStatus {
    if socket.is_null() {
        return OmqGoStatus::err(CLOSED, "socket closed");
    }
    let socket = unsafe { &*socket };
    let result = message_from_c(parts, part_count, routing_id)
        .map(|message| socket.read_ahead.put_back(std::iter::once(message)));
    status_from_result(result)
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_socket_recv(
    socket: *mut OmqGoSocket,
    out: *mut OmqGoMessage,
) -> OmqGoStatus {
    if socket.is_null() {
        return OmqGoStatus::err(CLOSED, "socket closed");
    }
    if out.is_null() {
        return OmqGoStatus::err(CONFIG, "null receive output pointer");
    }
    let socket = unsafe { &*socket };
    match recv_ready(socket) {
        Ok(message) => {
            unsafe {
                *out = message_to_c(message);
            }
            OmqGoStatus::ok()
        }
        Err(error) => OmqGoStatus::from_error(error),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_socket_recv_cancelable(
    socket: *mut OmqGoSocket,
    cancel: *const OmqGoCancel,
    out: *mut OmqGoMessage,
) -> OmqGoStatus {
    if socket.is_null() {
        return OmqGoStatus::err(CLOSED, "socket closed");
    }
    if out.is_null() {
        return OmqGoStatus::err(CONFIG, "null receive output pointer");
    }
    if cancel.is_null() {
        return OmqGoStatus::err(CONFIG, "receive cancel handle is null");
    }
    let socket = unsafe { &*socket };
    let cancel = unsafe { &*cancel };
    match recv_cancelable(socket, cancel.token()) {
        Ok(Some(message)) => {
            unsafe {
                *out = message_to_c(message);
            }
            OmqGoStatus::ok()
        }
        Ok(None) => OmqGoStatus::err(CANCELED, "operation canceled"),
        Err(error) => OmqGoStatus::from_error(error),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_socket_recv_one_into(
    socket: *mut OmqGoSocket,
    data: *mut u8,
    capacity: usize,
    written: *mut usize,
) -> OmqGoStatus {
    if socket.is_null() {
        return OmqGoStatus::err(CLOSED, "socket closed");
    }
    if written.is_null() {
        return OmqGoStatus::err(CONFIG, "null receive length pointer");
    }
    unsafe {
        *written = 0;
    }
    let socket = unsafe { &*socket };
    let result = (|| {
        let destination = bytes_from_c_mut(data, capacity)?;
        let message = recv_ready(socket)?;
        let copied = copy_message_into(&message, destination)?;
        unsafe {
            *written = copied;
        }
        Ok(())
    })();
    status_from_result(result)
}

#[unsafe(no_mangle)]
pub extern "C" fn omq_go_socket_recv_one_into_cancelable(
    socket: *mut OmqGoSocket,
    cancel: *const OmqGoCancel,
    data: *mut u8,
    capacity: usize,
    written: *mut usize,
) -> OmqGoStatus {
    if socket.is_null() {
        return OmqGoStatus::err(CLOSED, "socket closed");
    }
    if written.is_null() {
        return OmqGoStatus::err(CONFIG, "null receive length pointer");
    }
    if cancel.is_null() {
        return OmqGoStatus::err(CONFIG, "receive cancel handle is null");
    }
    unsafe {
        *written = 0;
    }
    let socket = unsafe { &*socket };
    let cancel = unsafe { &*cancel };
    let result = (|| -> Result<Option<usize>, Error> {
        let destination = bytes_from_c_mut(data, capacity)?;
        let Some(message) = recv_cancelable(socket, cancel.token())? else {
            return Ok(None);
        };
        let copied = copy_message_into(&message, destination)?;
        Ok(Some(copied))
    })();
    match result {
        Ok(Some(copied)) => {
            unsafe {
                *written = copied;
            }
            OmqGoStatus::ok()
        }
        Ok(None) => OmqGoStatus::err(CANCELED, "operation canceled"),
        Err(error) => OmqGoStatus::from_error(error),
    }
}
