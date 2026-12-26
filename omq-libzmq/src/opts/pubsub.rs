//! Options of the publish/subscribe sockets that need the backend socket.

use std::collections::HashMap;
use std::ffi::c_int;
use std::sync::Arc;

use omq_tokio::SocketType;
use omq_tokio::proto::Command;

use crate::error::ETERM;
use crate::socket::{OmqSocket, run_on_socket};

/// `ZMQ_TOPICS_COUNT`: the distinct prefixes that a SUB or XSUB subscribed to,
/// or that the peers of a PUB or XPUB did.
pub(super) fn topics_count(sock: &Arc<OmqSocket>) -> Result<c_int, c_int> {
    use SocketType::{Pub, Sub, XPub, XSub};
    if !matches!(sock.socket_type, Pub | XPub | Sub | XSub) {
        return Err(libc::EINVAL);
    }

    let count = match sock.inner.get() {
        Some(inner) => run_on_socket(sock, inner, |s| async move { s.topics_count().await })?,
        None => early_topics_count(sock)?,
    };

    Ok(c_int::try_from(count).unwrap_or(c_int::MAX))
}

/// The prefixes of a SUB that has no backend socket yet.
fn early_topics_count(sock: &OmqSocket) -> Result<usize, c_int> {
    let topics = sock.endpoints.early_topics.lock().map_err(|_| ETERM)?;
    let mut counts = HashMap::<&[u8], u64>::new();
    for change in topics.iter() {
        match change {
            Command::Subscribe(prefix) => *counts.entry(prefix).or_default() += 1,
            Command::Cancel(prefix) => {
                if let Some(count) = counts.get_mut(&prefix[..]) {
                    *count = count.saturating_sub(1);
                }
            }
            _ => {}
        }
    }

    Ok(counts.into_values().filter(|count| *count > 0).count())
}
