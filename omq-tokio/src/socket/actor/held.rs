//! PEER handshakes that wait until older connections of their identity end.
//!
//! A replaced connection first delivers what its client sent. How many may do
//! that at once is limited, for the application may not receive for long. Later
//! connections of a client that starts again and again wait here. The socket
//! reads nothing from them meanwhile, and they keep their place among the
//! pending handshakes, so that further clients have to wait before they connect.

use bytes::Bytes;
use omq_proto::proto::command::PeerProperties;
use std::sync::Arc;

use super::SocketDriver;

/// A handshake that is complete on the wire.
pub(super) struct HeldHandshake {
    pub(super) peer_id: u64,
    pub(super) peer_minor: u8,
    pub(super) identity: Bytes,
    pub(super) properties: Arc<PeerProperties>,
}

impl SocketDriver {
    /// Whether a new connection of `identity` has to wait: for older ones that
    /// still deliver, or behind one that waits itself.
    pub(super) fn handshake_waits(&self, identity: &Bytes) -> bool {
        let Some(routes) = &self.link.peer_recv_routes else {
            return false;
        };
        let mut held = self.mail.held_handshakes.iter();

        held.any(|held| held.identity == *identity) || !routes.may_replace(identity)
    }

    /// A connection ended. Complete the handshakes that waited for it, in the
    /// order in which they came.
    pub(super) async fn resume_held_handshakes(&mut self) {
        // Those that still have to wait go back to the list, in order.
        for held in std::mem::take(&mut self.mail.held_handshakes) {
            if self.peers.contains_key(&held.peer_id) {
                self.handle_handshake_succeeded(held.peer_id, held.peer_minor, held.properties)
                    .await;
            }
        }
    }
}
