//! Direct receive queues that a binding drains itself.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use omq_proto::message::Message;

use super::{RecvSink, YringSink};
use crate::engine::signal::StateSignal;

/// Shared config for creating and recycling [`RecvSink::Yring`] instances.
///
/// One peer at a time owns the direct sink, and only its end triggers the
/// replacement. The others use the socket's own receive path meanwhile. A
/// PAIR or CHANNEL socket gives each connection its own ring instead, and the
/// application adopts them one after the other.
///
/// Rings that wait for the application keep their messages across churn.
pub struct RecvSinkConfig {
    slot: Mutex<SinkSlot>,
    pending: Mutex<PendingRings>,
    signal: Arc<dyn Fn() + Send + Sync>,
    space: Arc<StateSignal>,
    cap: usize,
}

#[derive(Debug)]
struct SinkSlot {
    sink: Option<RecvSink>,
    owner_peer: Option<u64>,
    /// PAIR and CHANNEL: no peer shares a source with another one.
    one_peer: bool,
}

/// Rings that the application has not adopted yet, in the order in which it
/// will.
#[derive(Debug, Default)]
struct PendingRings {
    rings: VecDeque<PendingRing>,
    /// The application receives no more. Every ring loses its consumer.
    closed: bool,
}

#[derive(Debug)]
struct PendingRing {
    consumer: yring::Consumer<Message>,
    /// The peer that owns the ring, on a one-peer socket.
    peer_id: Option<u64>,
    stage: Stage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// The peer has not completed its handshake.
    Opening,
    Ready,
    /// The peer is gone and left messages.
    Departed,
}

impl PendingRings {
    fn push(&mut self, consumer: yring::Consumer<Message>, peer_id: Option<u64>, stage: Stage) {
        if !self.closed {
            self.rings.push_back(PendingRing {
                consumer,
                peer_id,
                stage,
            });
        }
    }

    fn position(&self, peer_id: u64) -> Option<usize> {
        let owner = Some(peer_id);
        self.rings.iter().position(|ring| ring.peer_id == owner)
    }

    fn take_next(&mut self) -> Option<yring::Consumer<Message>> {
        let ready = |ring: &PendingRing| ring.stage != Stage::Opening;
        let next = self.rings.iter().position(ready)?;
        self.rings.remove(next).map(|ring| ring.consumer)
    }

    /// Queue the ring of a peer that is ready now behind those of earlier ones.
    fn peer_ready(&mut self, peer_id: u64) {
        let index = self.position(peer_id);
        if let Some(mut ring) = index.and_then(|index| self.rings.remove(index)) {
            ring.stage = Stage::Ready;
            self.rings.push_back(ring);
        }
    }

    /// Keep the ring of a peer that is gone only for messages it left.
    fn peer_departed(&mut self, peer_id: u64) {
        let Some(index) = self.position(peer_id) else {
            return;
        };

        let ring = &mut self.rings[index];
        if ring.stage == Stage::Opening || ring.consumer.is_empty() {
            self.rings.remove(index);
        } else {
            ring.stage = Stage::Departed;
        }
    }

    fn departed(&self) -> usize {
        let departed = |ring: &&PendingRing| ring.stage == Stage::Departed;
        self.rings.iter().filter(departed).count()
    }
}

impl std::fmt::Debug for RecvSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecvSinkConfig")
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

impl RecvSinkConfig {
    /// Configure the initial sink and capacity for replacement receive rings.
    pub fn new(
        mut initial_sink: RecvSink,
        signal: Arc<dyn Fn() + Send + Sync>,
        space: Arc<StateSignal>,
        cap: usize,
    ) -> Self {
        if let RecvSink::Authenticated(sink) = &mut initial_sink {
            sink.space = Some(space.clone());
        }
        Self {
            slot: Mutex::new(SinkSlot {
                sink: Some(initial_sink),
                owner_peer: None,
                one_peer: false,
            }),
            pending: Mutex::default(),
            signal,
            space,
            cap,
        }
    }

    /// Serve a PAIR or CHANNEL socket. The application gets every message of
    /// one connection before those of the next one.
    pub(crate) fn serve_one_peer(&self) {
        let mut slot = self.slot.lock().unwrap();
        slot.one_peer = true;
        if let Some(RecvSink::Authenticated(sink)) = &slot.sink {
            sink.registration.serve_one_peer();
        }
    }

    /// Refill an unowned sink if its previous replacement was adopted.
    pub fn refill_sink(&self) {
        let mut slot = self.slot.lock().unwrap();
        if slot.owner_peer.is_none() && !slot.one_peer {
            self.refill_unowned(&mut slot);
        }
    }

    fn refill_unowned(&self, slot: &mut SinkSlot) {
        if slot.sink.is_some() {
            return;
        }

        let mut pending = self.pending.lock().unwrap();
        if !pending.rings.is_empty() {
            // Never discard a replacement ring before application adoption.
            // New peers can use the bounded fallback receive path meanwhile.
            return;
        }

        let (sink, consumer) = self.new_ring(self.cap);
        slot.sink = Some(sink);
        pending.push(consumer, None, Stage::Ready);
    }

    fn new_ring(&self, capacity: usize) -> (RecvSink, yring::Consumer<Message>) {
        let (producer, consumer) = crate::engine::queue_ring(capacity);
        let signal = self.signal.clone();
        let sink = RecvSink::Yring(YringSink {
            producer,
            signal: Box::new(move || signal()),
            space: self.space.clone(),
        });

        (sink, consumer)
    }

    /// Replace a sink that no peer has used with one over a ring of
    /// `capacity`. The application adopts the new ring once it sees that
    /// the old one lost its producer.
    fn resize_unused(&self, sink: RecvSink, capacity: usize) -> RecvSink {
        if capacity == self.cap || !matches!(sink, RecvSink::Yring(_)) {
            return sink;
        }

        let (resized, consumer) = self.new_ring(capacity);
        let mut pending = self.pending.lock().unwrap();
        // A ring still pending here is the unused sink's own, so it is empty.
        // Publish the new one before the old producer drops with `sink`.
        pending.rings.clear();
        pending.push(consumer, None, Stage::Ready);
        resized
    }

    /// Take the current sink, or register a separate authenticated peer lane.
    pub fn take_sink(&self) -> Option<RecvSink> {
        self.take_for_owner(None, self.cap)
    }

    pub(crate) fn take_sink_for_peer(&self, peer_id: u64) -> Option<RecvSink> {
        self.take_for_owner(Some(peer_id), self.cap)
    }

    /// Take a sink for an inproc peer. Its queue is the whole pipe between
    /// both sockets, so it also holds the peer's send HWM, as in libzmq.
    pub(crate) fn take_sink_for_inproc_peer(
        &self,
        peer_id: u64,
        peer_send_hwm: usize,
    ) -> Option<RecvSink> {
        self.take_for_owner(Some(peer_id), self.cap.saturating_add(peer_send_hwm))
    }

    fn take_for_owner(&self, peer_id: Option<u64>, capacity: usize) -> Option<RecvSink> {
        let mut slot = self.slot.lock().unwrap();
        if let Some(RecvSink::Authenticated(sink)) = slot.sink.as_ref() {
            let mut peer = sink.clone();
            peer.sender = sink.registration.register(peer_id, capacity);
            return Some(RecvSink::Authenticated(peer));
        }

        if self.pending.lock().unwrap().closed {
            // Nobody reads this ring, so the driver discards its input.
            return Some(self.new_ring(capacity).0);
        }

        if slot.one_peer {
            // The application moves on from the initial ring once that lost
            // its producer.
            slot.sink = None;
            return Some(self.open_ring(peer_id, capacity));
        }

        if slot.owner_peer.is_none() {
            self.refill_unowned(&mut slot);
        }

        let sink = slot.sink.take()?;
        slot.owner_peer = peer_id;
        Some(self.resize_unused(sink, capacity))
    }

    /// A ring for one connection. The application adopts it only once the peer
    /// is ready: of several connections in their handshake, any can win.
    fn open_ring(&self, peer_id: Option<u64>, capacity: usize) -> RecvSink {
        let (sink, consumer) = self.new_ring(capacity);
        let mut pending = self.pending.lock().unwrap();
        pending.push(consumer, peer_id, Stage::Opening);
        sink
    }

    /// The peer of a one-peer socket is ready, which it is only after the one
    /// before it ended. The caller lets its messages in after this.
    pub(crate) fn peer_ready(&self, peer_id: u64) {
        let slot = self.slot.lock().unwrap();
        if let Some(RecvSink::Authenticated(sink)) = &slot.sink {
            sink.registration.peer_ready(peer_id);
        } else {
            self.pending.lock().unwrap().peer_ready(peer_id);
        }
    }

    pub(crate) fn peer_disconnected(&self, peer_id: u64) {
        let mut slot = self.slot.lock().unwrap();
        if slot.one_peer {
            self.pending.lock().unwrap().peer_departed(peer_id);
            return;
        }

        if slot.owner_peer != Some(peer_id) {
            return;
        }

        slot.owner_peer = None;
        self.refill_unowned(&mut slot);
    }

    /// The socket closed its receive side. Input for a ring that the application
    /// has not adopted is dropped from now on, so that no driver waits for
    /// space there.
    pub(crate) fn close_receive(&self) {
        let mut pending = self.pending.lock().unwrap();
        pending.closed = true;
        let rings = std::mem::take(&mut pending.rings);
        drop(pending);
        drop(rings);
        self.space.notify_changed();
    }

    pub(crate) fn authenticated_sink(&self) -> Option<RecvSink> {
        let slot = self.slot.lock().unwrap();
        let RecvSink::Authenticated(sink) = slot.sink.as_ref()? else {
            return None;
        };

        Some(RecvSink::Authenticated(sink.clone()))
    }

    /// Unread queues of departed peers.
    pub(crate) fn departed_queues(&self) -> usize {
        // Registration and receive take only the lane lock, never this slot lock.
        let slot = self.slot.lock().unwrap();
        match slot.sink.as_ref() {
            Some(RecvSink::Authenticated(sink)) => sink.registration.departed_lanes(),
            _ => self.pending.lock().unwrap().departed(),
        }
    }

    /// Take the next ring consumer, if one is pending. The application asks
    /// once its current ring is empty and lost its producer. Never waits for
    /// a ring, only for a driver that holds the lock at this moment: a caller
    /// that got `None` instead would sleep with messages in the ring.
    #[allow(private_interfaces)]
    pub fn try_take_pending_consumer(&self) -> Option<yring::Consumer<Message>> {
        self.pending.lock().unwrap().take_next()
    }

    /// Wake drivers waiting for receive capacity.
    pub fn notify_space(&self) {
        self.space.notify_changed();
    }
}

#[cfg(test)]
mod tests;
