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
use crate::socket::OmqSocket;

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
