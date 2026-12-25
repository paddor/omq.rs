//! The end of a connection while received messages still wait for the socket.

use super::Session;

impl Session<'_> {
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
