//! The messages that a socket receives when a connection is lost.

use super::{MessageDelivery, Session};
use omq_proto::error::Result;

impl Session<'_> {
    /// Whether the peer or the transport ended this connection, not the socket,
    /// which still receives.
    fn is_lost(&self, result: &Result<()>) -> bool {
        !self.control.drains()
            && !self.control.discard_receive
            && (result.is_err() || self.input_ended || self.control.peer_closed_first())
    }

    /// Deliver the messages for a lost connection behind what the peer sent.
    /// Waits for space as other messages do, unless the socket closes.
    pub(super) async fn deliver_farewells(&mut self, result: &Result<()>) {
        if self.messages.farewells.is_empty() || !self.is_lost(result) {
            return;
        }

        while self.push_farewells() {
            let socket = self.delivery.close_state.as_ref();
            let closed = async {
                match socket {
                    Some(socket) => socket.closed().await,
                    None => std::future::pending().await,
                }
            };
            let space = async {
                match &mut self.delivery.sink {
                    Some(sink) => sink.receive_space_ready().await,
                    // A closed output refuses the next message.
                    None => _ = self.outlet.output.ready().await,
                }
            };

            tokio::select! {
                biased;
                () = closed => return,
                () = space => {}
            }
        }
    }

    /// Push the messages that wait and then the farewells. True if some of them
    /// still wait for space.
    fn push_farewells(&mut self) -> bool {
        loop {
            let waiting = self.delivery.pending.take();
            let mut delivery = MessageDelivery {
                sink: &mut self.delivery.sink,
                outlet: self.outlet.view(),
                pending: &mut self.delivery.pending,
                reserved_admission: false,
                expected_parts: None,
            };

            if !delivery.retry_pending() {
                return false;
            }
            if delivery.blocked() {
                *delivery.pending = waiting;
                return true;
            }

            let Some(message) = waiting.or_else(|| self.messages.farewells.pop_front()) else {
                return false;
            };
            if !delivery.send(message, false, &mut false) {
                return false;
            }
            if delivery.blocked() {
                return true;
            }
        }
    }
}
