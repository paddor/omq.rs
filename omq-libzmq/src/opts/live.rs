//! Options of libzmq that OMQ sockets have only for the C library.

use std::ffi::c_int;
use std::sync::Arc;

use bytes::Bytes;
use omq_tokio::options::LibzmqOptions;

#[allow(
    clippy::wildcard_imports,
    reason = "option code table; the lint skips test builds"
)]
use super::codes::*;
use super::overlay;
use super::raw::OptIn;
use crate::socket::{OmqSocket, run_on_socket};

/// Change an option for the backend socket, or for the one to come.
fn change(sock: &Arc<OmqSocket>, change: impl FnOnce(&mut LibzmqOptions)) -> Result<bool, c_int> {
    let options = {
        let mut overlay = overlay(sock)?;
        change(&mut overlay.libzmq);
        overlay.libzmq.clone()
    };

    if let Some(inner) = sock.inner.get() {
        run_on_socket(sock, inner, |s| async move {
            s.set_libzmq_options(options).await
        })?;
    }

    Ok(true)
}

/// Change an option that each bind and connect takes for its connections.
fn change_upcoming(
    sock: &OmqSocket,
    change: impl FnOnce(&mut LibzmqOptions),
) -> Result<bool, c_int> {
    change(&mut overlay(sock)?.libzmq);
    Ok(true)
}

/// A message to send or receive on an occasion. An empty value means none.
fn message(optval: OptIn) -> Result<Option<Bytes>, c_int> {
    let bytes = optval.bytes()?;
    Ok((!bytes.is_empty()).then(|| Bytes::from(bytes)))
}

/// `ZMQ_CONNECT_ROUTING_ID` of the next connect. A REP takes it, but its
/// messages have no routing IDs that it could change.
pub(super) fn set_connect_routing_id(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    if option != ZMQ_CONNECT_ROUTING_ID {
        return Ok(false);
    }

    let id = message(optval)?.ok_or(libc::EINVAL)?;
    change_upcoming(sock, |options| options.connect_routing_id = Some(id))
}

/// A connect has succeeded, and with the routing ID that was set for it.
pub(crate) fn connected(sock: &OmqSocket) -> Result<(), c_int> {
    overlay(sock)?.libzmq.connect_routing_id = None;
    Ok(())
}

/// How a publisher treats its subscribers.
pub(super) fn set_publisher_option(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_XPUB_WELCOME_MSG => {
            let welcome = message(optval)?;
            change(sock, |options| options.welcome_message = welcome)
        }
        // A SUB takes it too, but leaves the matching to the publisher.
        ZMQ_INVERT_MATCHING => {
            let invert = optval.i32()? != 0;
            change(sock, |options| options.invert_matching = invert)
        }
        _ => Ok(false),
    }
}

/// What a socket says to a new peer and hears of a lost one.
pub(super) fn set_connection_message(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_HELLO_MSG => {
            let hello = message(optval)?;
            change_upcoming(sock, |options| options.hello_message = hello)
        }
        ZMQ_DISCONNECT_MSG => {
            let farewell = message(optval)?;
            change_upcoming(sock, |options| options.disconnect_message = farewell)
        }
        ZMQ_HICCUP_MSG => {
            let farewell = message(optval)?;
            change_upcoming(sock, |options| options.hiccup_message = farewell)
        }
        _ => Ok(false),
    }
}
