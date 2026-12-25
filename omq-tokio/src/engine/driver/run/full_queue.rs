//! A full receive queue that maybe nobody reads: that of a closed socket, or of
//! an open one whose application never receives. Whatever waits behind it would
//! wait for ever.

use crate::socket::recv::SharedRecvPipe;
use std::{sync::Weak, time::Duration};
use tokio::time::Instant;

/// How long the queue of a closed socket may stay full before it counts as
/// abandoned while other handles could read it, but none receives.
const ABANDONED_AFTER: Duration = Duration::from_secs(10);
/// The same for an open socket, from the moment that output waits. The
/// application may still come to its first receive, and loses the messages if
/// it is late.
const NEVER_READ_AFTER: Duration = Duration::from_secs(60);
/// How often to look whether output waits. New output doesn't wake the driver
/// of a connection that takes no more.
const LOOK_AGAIN_AFTER: Duration = Duration::from_secs(10);
/// Bytes to read ahead of an abandoned queue: they may hold the PONG that
/// proves the peer alive. The rest stays with the peer.
const READ_AHEAD_BYTES: usize = 64 * 1024;

/// Tells whether a full queue will ever have room again.
#[derive(Debug, Default)]
pub(super) struct FullQueue {
    /// Counts the handles that may receive. A closing one doesn't.
    handles: Weak<()>,
    /// The socket's [`SharedRecvPipe::uses`] at the last turn.
    uses: u64,
    /// When the queue counts as abandoned. `None` while nobody has to know or
    /// the queue takes messages.
    abandoned_at: Option<Instant>,
    /// When to look at an open socket again that has no output waiting.
    look_at: Option<Instant>,
    abandoned: bool,
    /// The endpoint is dialed again once this connection has ended.
    redials: bool,
    /// Bytes read since the queue last took every decoded message.
    read_ahead: usize,
}

impl FullQueue {
    pub(super) fn new(handles: Weak<()>, redials: bool) -> Self {
        Self {
            handles,
            redials,
            ..Self::default()
        }
    }

    pub(super) fn redials(&self) -> bool {
        self.redials
    }

    /// Note once per turn the `socket` that a message waits for, if that is
    /// closed or has never received. An open one may take its time while no
    /// output `waits` behind the message.
    pub(super) fn observe(&mut self, socket: Option<&SharedRecvPipe>, waits: bool) {
        self.look_at = None;
        let Some(socket) = socket else {
            self.abandoned_at = None;
            self.abandoned = false;
            self.read_ahead = 0;
            return;
        };

        // Read before the rest, so `changed` notices a socket that closes now
        // and a handle that goes now.
        let uses = socket.uses();
        if uses != self.uses {
            self.uses = uses;
            self.abandoned_at = None;
        }

        let now = Instant::now();
        let open = !socket.is_closed();
        if open && !waits {
            self.abandoned_at = None;
            self.abandoned = false;
            self.look_at = Some(now + LOOK_AGAIN_AFTER);
            return;
        }

        let patience = if open {
            NEVER_READ_AFTER
        } else {
            ABANDONED_AFTER
        };
        let at = *self.abandoned_at.get_or_insert(now + patience);
        self.abandoned = now >= at || (!open && self.handles.strong_count() == 0);
    }

    /// The queue took a message.
    pub(super) fn note_space(&mut self) {
        self.abandoned_at = None;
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

    /// Ready once the observed socket has a receive or its last handle goes,
    /// or once it is time to observe again. Without one, once `socket` closes.
    pub(super) async fn changed(&self, socket: Option<&SharedRecvPipe>) {
        let Some(socket) = socket else {
            return std::future::pending().await;
        };

        match self.abandoned_at.or(self.look_at) {
            _ if self.abandoned => {}
            Some(at) => {
                let _ = tokio::time::timeout_at(at, socket.used_after(self.uses)).await;
            }
            None => socket.closed().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::socket::recv::{BlockingRecvWaker, ReceiveHandle, recv_pipe};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    const ROUNDS: u32 = 3_000;

    #[test]
    fn a_queue_is_abandoned_once_no_handle_receives_or_none_is_left() {
        let (socket, _consumer, _, space) = recv_pipe(1, BlockingRecvWaker::new());
        let reading = ReceiveHandle::new(space.clone());
        let mut closing = reading.clone();
        let uses = socket.uses();
        drop(reading.clone());
        assert_eq!(socket.uses(), uses, "a handle that goes is no receive");
        let mut queue = FullQueue::new(reading.downgrade(), false);
        closing.retire();
        socket.close();
        queue.observe(Some(&socket), false);
        assert!(!queue.abandoned());

        queue.abandoned_at = Some(Instant::now());
        queue.observe(Some(&socket), false);
        assert!(queue.abandoned());

        // A receive restarts the wait, whether or not it makes room.
        space.notify_changed();
        queue.observe(Some(&socket), false);
        assert!(!queue.abandoned());

        drop(reading);
        queue.observe(Some(&socket), false);
        assert!(queue.abandoned());

        queue.observe(None, false);
        assert!(!queue.abandoned());
    }

    /// Either a turn sees that the socket is closed, or `changed` is ready.
    #[test]
    fn a_close_during_a_turn_is_not_missed() {
        let (rounds, sockets) = std::sync::mpsc::sync_channel::<Arc<SharedRecvPipe>>(0);
        let ended = Arc::new(AtomicU32::new(0));
        let count = ended.clone();
        let closing = std::thread::spawn(move || {
            for socket in sockets {
                socket.close();
                count.fetch_add(1, Ordering::Release);
            }
        });

        for round in 1..=ROUNDS {
            let (socket, _consumer, _, space) = recv_pipe(1, BlockingRecvWaker::new());
            let reading = ReceiveHandle::new(space);
            let mut queue = FullQueue::new(reading.downgrade(), true);
            rounds.send(socket.clone()).unwrap();
            loop {
                queue.observe(Some(&socket), true);
                let patience = queue.abandoned_at.unwrap() - Instant::now();
                if patience <= ABANDONED_AFTER {
                    break;
                }
                let is_closed = ended.load(Ordering::Acquire) == round;
                assert!(!is_closed || queue.uses != socket.uses(), "round {round}");
            }
        }

        drop(rounds);
        closing.join().unwrap();
    }
}
