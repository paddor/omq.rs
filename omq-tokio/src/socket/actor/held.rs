//! Handshakes that wait until an older connection ends.
//!
//! PAIR and CHANNEL take one peer. An inproc client that closed can still be
//! that peer for a moment, and one that lingers for longer. The next client
//! waits here. A refusal would lose what it sent.
//!
//! At a PEER, a replaced connection first delivers what its client sent. How
//! many may do that at once is limited, for the application may not receive for
//! long. Later connections of a client that starts again and again wait here. The
//! socket reads nothing from them meanwhile, and they keep their place among the
//! pending handshakes, so that further clients have to wait before they connect.

use bytes::Bytes;
use omq_proto::proto::command::PeerProperties;
use std::sync::Arc;

use super::{PeerEntry, SocketDriver, max_peer_count};

/// A handshake that is complete on the wire.
pub(super) struct HeldHandshake {
    pub(super) peer_id: u64,
    pub(super) peer_minor: u8,
    pub(super) identity: Bytes,
    pub(super) properties: Arc<PeerProperties>,
}

impl SocketDriver {
    /// Whether a new connection of `identity` has to wait: for older ones that
    /// still deliver, behind one that waits itself, or for the only place.
    pub(super) fn handshake_waits(&self, identity: &Bytes) -> bool {
        if max_peer_count(self.socket_type) == Some(1) {
            // A peer that stays would have the place, and refuse this one.
            return self.peers.values().any(PeerEntry::live);
        }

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

#[cfg(test)]
mod tests;
