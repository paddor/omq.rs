//! The full receive queue of a closed socket. Another handle may still read
//! it, but nobody has to.

use crate::socket::recv::SharedRecvPipe;
use std::{
    sync::Weak,
    time::{Duration, Instant},
};

/// How long the queue may stay full before it counts as abandoned while other
/// handles could read it, but none receives.
const ABANDONED_AFTER: Duration = Duration::from_secs(10);
/// Bytes to read ahead of an abandoned queue: they may hold the PONG that
/// proves the peer alive. The rest stays with the peer.
const READ_AHEAD_BYTES: usize = 64 * 1024;

/// Tells whether a closed socket's full queue will ever have room again.
#[derive(Debug, Default)]
pub(super) struct ClosedQueue {
    /// Counts the handles that may receive. The closing one doesn't.
    handles: Weak<()>,
    /// The socket's [`SharedRecvPipe::uses`] at the last turn.
    uses: u64,
    /// When the queue counts as abandoned. `None` while the socket is open or
    /// its queue takes messages.
    abandoned_at: Option<Instant>,
    abandoned: bool,
    /// Bytes read since the queue last took every decoded message.
    read_ahead: usize,
}

impl ClosedQueue {
    pub(super) fn new(handles: Weak<()>) -> Self {
        Self {
            handles,
            ..Self::default()
        }
    }

    /// Note once per turn the closed `socket` that a message waits for.
    pub(super) fn observe(&mut self, socket: Option<&SharedRecvPipe>) {
        let Some(socket) = socket else {
            self.abandoned_at = None;
            self.abandoned = false;
            self.read_ahead = 0;
            return;
        };

        // Read before the count, so `changed` notices a handle that goes now.
        let uses = socket.uses();
        if uses != self.uses {
            self.uses = uses;
            self.abandoned_at = None;
        }

        let now = Instant::now();
        let at = *self.abandoned_at.get_or_insert(now + ABANDONED_AFTER);
        self.abandoned = now >= at || self.handles.strong_count() == 0;
    }

    /// Whether nobody reads the queue any more, as of the last [`Self::observe`].
    pub(super) fn abandoned(&self) -> bool {
        self.abandoned
    }

    pub(super) fn note_read_ahead(&mut self, bytes: usize) {
        self.read_ahead = self.read_ahead.saturating_add(bytes);
    }

    pub(super) fn may_read_ahead(&self) -> bool {
        self.abandoned && self.read_ahead < READ_AHEAD_BYTES
    }

    /// Ready once the socket closes. After that, once a handle receives or
    /// goes, or the queue is abandoned.
    pub(super) async fn changed(&self, socket: Option<&SharedRecvPipe>) {
        let Some(socket) = socket else {
            return std::future::pending().await;
        };

        match self.abandoned_at {
            _ if self.abandoned => {}
            Some(at) => {
                let _ = tokio::time::timeout_at(at.into(), socket.used_after(self.uses)).await;
            }
            None => socket.closed().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::socket::recv::{BlockingRecvWaker, ReceiveHandle, recv_pipe};

    #[test]
    fn a_queue_is_abandoned_once_no_handle_receives_or_none_is_left() {
        let (socket, _consumer, _, space) = recv_pipe(1, BlockingRecvWaker::new());
        let reading = ReceiveHandle::new(space.clone());
        let mut closing = reading.clone();
        let mut queue = ClosedQueue::new(reading.downgrade());
        closing.retire();
        queue.observe(Some(&socket));
        assert!(!queue.abandoned());

        queue.abandoned_at = Some(Instant::now());
        queue.observe(Some(&socket));
        assert!(queue.abandoned());

        // A receive restarts the wait, whether or not it makes room.
        space.notify_changed();
        queue.observe(Some(&socket));
        assert!(!queue.abandoned());

        drop(reading);
        queue.observe(Some(&socket));
        assert!(queue.abandoned());

        queue.observe(None);
        assert!(!queue.abandoned());
    }
}
