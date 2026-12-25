//! The end of a connection while received messages still wait for the socket.

use super::Session;
use crate::socket::recv::{ABANDONED_AFTER, SharedRecvPipe};
use tokio::time::Instant;

/// What a connection has seen of its closed socket.
#[derive(Debug, Default)]
pub(super) struct ClosedSocket {
    /// The socket's [`SharedRecvPipe::uses`] at the last turn.
    uses: u64,
    /// When output that the peer doesn't take has waited for too long. `None`
    /// while there is none, or while somebody may still receive.
    stuck_at: Option<Instant>,
    /// The socket has dropped its receive queues.
    abandoned: bool,
}

impl ClosedSocket {
    /// The peer took output.
    pub(super) fn note_progress(&mut self) {
        self.stuck_at = None;
    }

    /// Whether output `waits` and the peer has taken none for a while.
    fn is_stuck(&mut self, waits: bool) -> bool {
        if !waits {
            self.stuck_at = None;
            return false;
        }

        let now = Instant::now();
        now >= *self.stuck_at.get_or_insert(now + ABANDONED_AFTER)
    }

    /// Ready when it is time to observe the `socket` again.
    pub(super) async fn changed(&self, socket: Option<&SharedRecvPipe>) {
        let Some(socket) = socket else {
            return std::future::pending().await;
        };

        let used = socket.used_after(self.uses);
        match self.stuck_at {
            Some(at) => {
                let _ = tokio::time::timeout_at(at, used).await;
            }
            None => used.await,
        }
    }
}

impl Session<'_> {
    /// Look once per turn whether the closed socket has dropped its receive
    /// queues. This connection then drops its end too, or the messages in there
    /// would stay. Over SHM they hold memory that the peer needs to send.
    ///
    /// Nobody can receive any more once the last handle has closed, but what
    /// the peer sends is left for the next socket on the endpoint. That ends
    /// when the peer takes no output for a while: maybe it waits for this side
    /// to read, or even closes in the same way. It also ends once the socket
    /// waits only for its peers to read the rest, and discards what they send.
    pub(super) fn observe_closed_socket(&mut self) {
        let Some(socket) = self.delivery.close_state.as_deref() else {
            return;
        };

        // Read before the rest, so `changed` notices what happens now.
        let closed = &mut self.delivery.closed_socket;
        closed.uses = socket.uses();
        if closed.abandoned {
            return;
        }

        let slot = self.transmit_slot.as_deref();
        let nobody_receives = self.delivery.full_queue.has_no_reader();
        let waits = nobody_receives && !self.output.drained(&self.connection, true, slot);
        let discards = nobody_receives && self.control.discard_receive;
        if closed.is_stuck(waits) || discards {
            socket.abandon();
        }

        if socket.is_abandoned() {
            closed.abandoned = true;
            self.control.discard_receive = true;
            self.delivery.sink = None;
        }
    }

    /// Whether the closed socket can still change what this connection does.
    pub(super) fn watches_closed_socket(&self) -> bool {
        self.control.socket_closed
            && !self.delivery.closed_socket.abandoned
            && !self.peer_events.blocked()
    }

    /// Whether heartbeats judge a peer that has output to take when nothing
    /// else would ever end the socket. A linger deadline does that, and leaves
    /// a slow peer all the time there is.
    pub(super) fn watch_last_output(&mut self, data_plane_open: bool) -> bool {
        let socket = self.delivery.close_state.as_deref();
        if !self.control.socket_closed || !socket.is_some_and(SharedRecvPipe::lingers_forever) {
            return false;
        }

        let slot = self.transmit_slot.as_deref();
        let waits = data_plane_open && !self.output.drained(&self.connection, true, slot);
        let watch = waits && self.heartbeat.watches(&self.connection);
        self.heartbeat
            .watch_last_output(watch, self.control.is_closing());

        watch
    }

    /// Whether a graceful close may shut the transport down now: every
    /// accepted input and output is drained.
    pub(super) fn shutdown_ready(&mut self, data_plane_open: bool, message_blocked: bool) -> bool {
        let writer_closed = self.output.writer_closed();
        let receive_drained = self.control.discard_receive
            || self.delivery.full_queue.abandoned()
            || (!message_blocked && !self.peer_events.blocked());
        if receive_drained {
            self.control
                .limit_close_reply(&self.connection, writer_closed);
        }

        if writer_closed {
            return false;
        }

        let drained = self.control.is_closing()
            && self.inbox.is_empty()
            && receive_drained
            && self.output.drained(
                &self.connection,
                data_plane_open,
                self.transmit_slot.as_deref(),
            );

        self.control.shutdown_ready(&mut self.connection, drained)
    }

    /// Whether this driver has something to do once the queue is abandoned.
    pub(super) fn waits_for_abandoned_queue(&self) -> bool {
        let error_waits = self.pending_input_error.is_some() && !self.peer_events.blocked();
        let peer_judged = self.connection.is_closed() || self.heartbeat.watches(&self.connection);

        error_waits || (peer_judged && !self.delivery.full_queue.abandoned())
    }

    /// Look once per turn whether anybody receives, if a message waits for a
    /// closed socket, or for one that has never received, on a connection that
    /// the peer has closed. Output that such a socket queues can only leave
    /// with its next dial, which waits for the end of this connection. When
    /// the peer dials, nothing is gained by giving up its messages.
    pub(super) fn observe_full_queue(&mut self, message_blocked: bool) {
        let redials = self.connection.is_closed() && self.delivery.full_queue.redials();
        let slot = self.transmit_slot.as_deref();
        let output_waits = redials && !self.output.drained(&self.connection, true, slot);
        let socket = self.delivery.close_state.as_deref().filter(|socket| {
            message_blocked && (socket.is_closed() || (redials && socket.never_received()))
        });
        self.delivery.full_queue.observe(socket, output_waits);
    }
}
