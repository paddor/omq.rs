//! Options of libzmq that OMQ sockets have only for the C library.

use std::ffi::c_int;
use std::sync::Arc;

use bytes::Bytes;
use omq_tokio::SocketType;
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

/// What a ROUTER or STREAM hears of its peers. A REP takes these options too,
/// without effect: it receives no routing IDs and no messages without a body.
pub(super) fn set_peer_routing_option(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        // For the next connect.
        ZMQ_CONNECT_ROUTING_ID => {
            let id = message(optval)?.ok_or(libc::EINVAL)?;
            change_upcoming(sock, |options| options.connect_routing_id = Some(id))
        }
        ZMQ_STREAM_NOTIFY => {
            let quiet = optval.i32()? == 0;
            change_upcoming(sock, |options| options.stream_without_notify = quiet)
        }
        ZMQ_ROUTER_NOTIFY => {
            let notify = optval.i32()?;
            change_upcoming(sock, |options| options.router_notify = notify)
        }
        _ => Ok(false),
    }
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
        ZMQ_XPUB_MANUAL => {
            let manual = optval.i32()? != 0;
            change(sock, |options| options.xpub_manual = manual)
        }
        ZMQ_XPUB_MANUAL_LAST_VALUE => {
            let manual = optval.i32()? != 0;
            change(sock, |options| {
                options.xpub_manual = manual;
                options.xpub_last_value = manual;
            })
        }
        _ => Ok(false),
    }
}

pub(super) fn set_xsub_option(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    if option != ZMQ_XSUB_VERBOSE_UNSUBSCRIBE {
        return Ok(false);
    }

    let verbose = optval.i32()? != 0;
    change(sock, |options| options.xsub_verbose_unsubscribe = verbose)
}

/// Subscribe the peer whose notification an XPUB in manual mode received last,
/// or cancel that. `false` for the sockets that subscribe themselves.
pub(super) fn change_subscriber(
    sock: &OmqSocket,
    prefix: &[u8],
    subscribe: bool,
) -> Result<bool, c_int> {
    if !matches!(sock.socket_type, SocketType::Pub | SocketType::XPub) {
        return Ok(false);
    }
    if !overlay(sock)?.libzmq.xpub_manual {
        return Err(libc::EINVAL);
    }

    // Before the first bind or connect, there is no peer.
    if let Some(inner) = sock.inner.get() {
        inner.change_subscriber(prefix, subscribe);
    }

    Ok(true)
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
