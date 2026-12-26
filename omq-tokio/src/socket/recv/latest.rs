//! What waits in a conflating socket: the latest message of each peer.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;

use omq_proto::message::Message;
use omq_proto::proto::command::PeerProperties;
use rustc_hash::FxHashMap;

use super::ConflateRecvSlot;

/// Most UDP senders whose latest messages wait. Anyone can make up addresses.
const MAX_DATAGRAM_LANES: usize = 1024;

/// The peer of a conflating socket. Its next message replaces the last one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Lane {
    /// A connection that this socket accepted, by its peer ID.
    Accepted(u64),
    /// An endpoint that this socket dialed, by its first route ID. All of its
    /// connections share the lane, one after the other.
    Dialed(u64),
    /// A UDP sender.
    Datagrams(SocketAddr),
}

impl Lane {
    /// The endpoint that this socket dialed, if it did.
    pub(crate) fn dialed(self) -> Option<u64> {
        match self {
            Self::Dialed(route_id) => Some(route_id),
            Self::Accepted(_) | Self::Datagrams(_) => None,
        }
    }
}

/// The latest message of one peer.
#[derive(Debug)]
pub(crate) struct LatestMessage {
    pub(crate) message: Message,
    /// For a binding that reports them.
    pub(crate) properties: Option<Arc<PeerProperties>>,
    /// Peer ID of the connection. Later connections have higher ones.
    pub(crate) connection: u64,
}

/// At most one message per lane, in the order in which the lanes became ready.
/// So a peer that sends all the time does not hold up the others.
#[derive(Debug, Default)]
pub(super) struct Waiting {
    turns: VecDeque<Lane>,
    latest: FxHashMap<Lane, LatestMessage>,
}

impl Waiting {
    /// Returns the message to drop: the one that this one replaces, or this
    /// one if a newer connection of its peer was faster.
    pub(super) fn put(&mut self, lane: Lane, message: LatestMessage) -> Option<LatestMessage> {
        if let Some(waiting) = self.latest.get_mut(&lane) {
            if waiting.connection > message.connection {
                return Some(message);
            }

            return Some(std::mem::replace(waiting, message));
        }

        let evicted = self.make_room_for(lane);
        self.turns.push_back(lane);
        self.latest.insert(lane, message);
        evicted
    }

    /// Forget the UDP sender that waits the longest if there are too many.
    fn make_room_for(&mut self, lane: Lane) -> Option<LatestMessage> {
        let is_datagrams = |lane: &Lane| matches!(lane, Lane::Datagrams(_));
        if !is_datagrams(&lane) || self.latest.len() < MAX_DATAGRAM_LANES {
            return None;
        }

        let oldest = self.turns.iter().position(is_datagrams)?;
        self.latest.remove(&self.turns.remove(oldest)?)
    }

    pub(super) fn take(&mut self) -> Option<LatestMessage> {
        self.latest.remove(&self.turns.pop_front()?)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    /// How many accepted peers left a message, given which are still there.
    pub(super) fn departed(&self, is_connected: impl Fn(u64) -> bool) -> usize {
        let departed =
            |lane: &&Lane| matches!(lane, Lane::Accepted(peer_id) if !is_connected(*peer_id));
        self.turns.iter().filter(departed).count()
    }
}

/// Delivers what one connection of a conflating socket receives.
#[derive(Debug)]
pub(crate) struct LatestSink {
    slot: Arc<ConflateRecvSlot>,
    lane: Lane,
    connection: u64,
    properties: Option<Arc<PeerProperties>>,
    /// The peer needs the memory of its messages back for the next ones. So a
    /// message that waits must not lie there.
    copies: bool,
}

impl LatestSink {
    pub(crate) fn new(slot: Arc<ConflateRecvSlot>, lane: Lane, connection: u64) -> Self {
        Self {
            slot,
            lane,
            connection,
            properties: None,
            copies: false,
        }
    }

    /// For a connection over shared memory.
    pub(crate) fn copying(mut self) -> Self {
        self.copies = true;
        self
    }

    pub(crate) fn set_peer_properties(&mut self, properties: Arc<PeerProperties>) {
        self.properties = Some(properties);
    }

    /// Returns whether the socket still receives.
    pub(crate) fn send(&self, mut message: Message) -> bool {
        if self.copies {
            message.bound_storage();
        }

        let latest = LatestMessage {
            message,
            properties: self.properties.clone(),
            connection: self.connection,
        };
        self.slot.send_latest(self.lane, latest)
    }
}

/// Takes the messages out of a conflating socket for a binding: the latest one
/// of each peer in turn.
#[derive(Debug)]
pub struct LatestReceiver(pub(super) Arc<ConflateRecvSlot>);

impl LatestReceiver {
    /// The next message, with what its peer sent in the handshake. A UDP
    /// sender has none.
    pub fn try_recv(&self) -> Option<(Message, Option<Arc<PeerProperties>>)> {
        let latest = self.0.take()?;
        Some((latest.message, latest.properties))
    }

    /// Whether no message waits.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests;
