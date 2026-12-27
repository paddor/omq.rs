//! Direct receive queues that a binding drains itself.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use omq_proto::message::Message;

use super::peer_rings::{Arrivals, Berth, PeerRings};
use super::{AuthenticatedRecvReceiver, RecvSink, YringSink};
use crate::engine::signal::StateSignal;
use crate::socket::recv::latest::Lane;

/// Shared config for creating and recycling [`RecvSink::Yring`] instances.
///
/// One peer at a time owns the direct sink, and only its end triggers the
/// replacement. The others get rings of [`PeerRings`] meanwhile, if the
/// application reads those, or use the socket's own receive path. A PAIR or
/// CHANNEL socket gives each connection its own ring instead, and the
/// application adopts them one after the other.
///
/// Rings that wait for the application keep their messages across churn. Those
/// of an endpoint that the socket dialed are read in the order of the
/// connections, so that a reconnect does not change the order of messages.
pub struct RecvSinkConfig {
    slot: Mutex<SinkSlot>,
    pending: Mutex<PendingRings>,
    signal: Arc<dyn Fn() + Send + Sync>,
    space: Arc<StateSignal>,
    pub(super) cap: usize,
    others: Option<Arc<Arrivals>>,
}

#[derive(Debug)]
struct SinkSlot {
    sink: Option<RecvSink>,
    owner_peer: Option<u64>,
    /// The endpoint of the last owner, if the socket dialed it.
    dialed: Option<u64>,
    /// Where the other dialed endpoints have their rings.
    berths: HashMap<u64, Arc<Berth>>,
    /// PAIR and CHANNEL: no peer shares a source with another one.
    one_peer: bool,
}

impl SinkSlot {
    /// The berth in which an earlier connection to this endpoint has a ring.
    fn berth(&mut self, dialed: Option<u64>) -> Option<Arc<Berth>> {
        let dialed = dialed?;
        if self.berths.get(&dialed)?.is_vacant() {
            self.berths.remove(&dialed);
        }
        self.berths.get(&dialed).cloned()
    }

    fn keep_berth(&mut self, dialed: Option<u64>, berth: Option<Arc<Berth>>) {
        let Some((dialed, berth)) = dialed.zip(berth) else {
            return;
        };

        if self.berths.len() == self.berths.capacity() {
            self.berths.retain(|_, berth| !berth.is_vacant());
        }
        self.berths.insert(dialed, berth);
    }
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
    /// The peer that owns the ring.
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

    /// The last ring, if the application has not adopted it, is the one of the
    /// peer that took the direct sink.
    fn set_owner(&mut self, peer_id: Option<u64>) {
        if let Some(ring) = self.rings.back_mut() {
            ring.peer_id = peer_id;
        }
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
                dialed: None,
                berths: HashMap::new(),
                one_peer: false,
            }),
            pending: Mutex::default(),
            signal,
            space,
            cap,
            others: None,
        }
    }

    /// Give each peer beside the owner of the direct sink a ring of `rings`,
    /// whose direct ring is that of the initial sink.
    #[must_use]
    pub fn with_peer_rings(mut self, rings: &PeerRings) -> Self {
        self.others = Some(rings.arrivals().clone());
        self
    }

    /// Give the peers from now on queues that keep what their handshake said.
    /// Those before keep theirs, which the application has to go on reading.
    #[doc(hidden)]
    pub fn keep_properties(&self) -> AuthenticatedRecvReceiver {
        let (mut sink, receiver) = RecvSink::authenticated(self.cap, self.signal.clone());
        let mut slot = self.slot.lock().unwrap();
        if let RecvSink::Authenticated(sink) = &mut sink {
            sink.space = Some(self.space.clone());
            if slot.one_peer {
                sink.registration.serve_one_peer();
            }
        }
        slot.sink = Some(sink);

        receiver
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
        pending
            .rings
            .retain(|ring| !ring.consumer.is_disconnected());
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
        self.take_for_owner(None, None, self.cap)
    }

    /// Take a sink for one peer, with a queue for `capacity` messages.
    #[cfg(any(test, feature = "dart"))]
    pub(crate) fn take_sink_for_peer(&self, peer_id: u64, capacity: usize) -> Option<RecvSink> {
        self.take_for_owner(Some(peer_id), None, capacity)
    }

    /// Take a sink with a queue for `capacity` messages, for a connection
    /// whose messages come after those of the earlier ones in its lane.
    pub(crate) fn take_sink_in_lane(
        &self,
        peer_id: u64,
        lane: Lane,
        capacity: usize,
    ) -> Option<RecvSink> {
        self.take_for_owner(Some(peer_id), lane.dialed(), capacity)
    }

    fn take_for_owner(
        &self,
        peer_id: Option<u64>,
        dialed: Option<u64>,
        capacity: usize,
    ) -> Option<RecvSink> {
        let mut slot = self.slot.lock().unwrap();
        let earlier = slot.berth(dialed);
        if let Some(RecvSink::Authenticated(sink)) = slot.sink.as_ref() {
            // An endpoint from before the socket kept properties goes on without
            // them while it may have messages. These come first.
            let direct = dialed.is_some() && slot.dialed == dialed;
            if !slot.one_peer && (direct || earlier.is_some()) {
                return self.take_after(&mut slot, peer_id, earlier, capacity);
            }

            let mut peer = sink.clone();
            peer.sender = sink.registration.register(peer_id, dialed, capacity);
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

        if earlier.is_none()
            && slot.owner_peer.is_none()
            && let Some(sink) = self.take_direct(&mut slot, dialed, capacity)
        {
            slot.owner_peer = peer_id;
            self.pending.lock().unwrap().set_owner(peer_id);
            return Some(sink);
        }

        // An inproc peer's `capacity` includes its send HWM. The consumed
        // slots that the ring still holds must leave room for that.
        let others = self.others.as_ref()?;
        let (sink, berth) = others.open(earlier, capacity, self.cap);
        slot.keep_berth(dialed, Some(berth));
        Some(RecvSink::Yring(sink))
    }

    /// Take a sink for the next connection to an endpoint whose earlier ones have
    /// rings: in their `berth`, or else as the direct one.
    fn take_after(
        &self,
        slot: &mut SinkSlot,
        peer_id: Option<u64>,
        berth: Option<Arc<Berth>>,
        capacity: usize,
    ) -> Option<RecvSink> {
        if berth.is_some() {
            let (sink, _) = self.others.as_ref()?.open(berth, capacity, self.cap);
            return Some(RecvSink::Yring(sink));
        }

        // The application goes through the direct rings in order.
        slot.owner_peer = peer_id;
        let (sink, consumer) = self.new_ring(capacity);
        let mut pending = self.pending.lock().unwrap();
        pending.push(consumer, peer_id, Stage::Ready);
        Some(sink)
    }

    /// Take the direct sink, which has no owner. Earlier owners can have left
    /// messages in its ring and in pending ones.
    fn take_direct(
        &self,
        slot: &mut SinkSlot,
        dialed: Option<u64>,
        capacity: usize,
    ) -> Option<RecvSink> {
        self.refill_unowned(slot);
        let sink = if let Some(sink) = slot.sink.take() {
            self.resize_unused(sink, capacity)
        } else {
            self.others.as_ref()?;
            let (sink, consumer) = self.new_ring(capacity);
            self.pending
                .lock()
                .unwrap()
                .push(consumer, None, Stage::Ready);
            sink
        };

        // After a reconnect the application goes through the rings in order.
        let reconnected = dialed.is_some() && slot.dialed == dialed;
        if !reconnected && let Some(others) = &self.others {
            // Until the end of this, the application must not miss the rings.
            let mut pending = self.pending.lock().unwrap();
            let mut rings: Vec<_> = pending.rings.drain(..).map(|ring| ring.consumer).collect();
            if let Some(ring) = rings.pop() {
                let berth = others.replace_direct(rings, ring);
                slot.keep_berth(slot.dialed, berth);
            }
        }
        slot.dialed = dialed;
        Some(sink)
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
        }
        // It may have its ring from before the socket kept properties.
        self.pending.lock().unwrap().peer_ready(peer_id);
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
        let mut pending = self.pending.lock().unwrap();
        if let Some(index) = pending.position(peer_id) {
            pending.rings[index].stage = Stage::Departed;
        }
        drop(pending);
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
        if let Some(others) = &self.others {
            others.close();
        }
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
        let lanes = match slot.sink.as_ref() {
            Some(RecvSink::Authenticated(sink)) => sink.registration.departed_lanes(),
            _ => 0,
        };
        let others = self.others.as_ref().map_or(0, |others| others.departed());
        lanes + self.pending.lock().unwrap().departed() + others
    }

    /// How many of these queues are allowed beyond the limit for all sockets.
    /// A binding takes the receive HWM of messages, also if each comes from
    /// another peer.
    pub(crate) fn departed_allowance(&self) -> usize {
        let others = self.others.as_ref();
        others.map_or(0, |others| others.departed().min(self.cap))
    }

    /// Whether messages of earlier connections to this dialed endpoint may
    /// wait. The next connection to it has to come after them.
    pub(crate) fn is_unread(&self, dialed: u64) -> bool {
        let slot = self.slot.lock().unwrap();
        let berth = slot.berths.get(&dialed);
        let in_lane = match &slot.sink {
            Some(RecvSink::Authenticated(sink)) => sink.registration.is_unread(dialed),
            _ => false,
        };
        let in_berth = berth.is_some_and(|berth| !berth.is_vacant());
        slot.dialed == Some(dialed) || in_berth || in_lane
    }

    /// Take the next ring consumer, if one is pending. The application asks
    /// once its current ring is empty and lost its producer. Never waits for
    /// a ring, only for a driver that holds the lock at this moment: a caller
    /// that got `None` instead would sleep with messages in the ring.
    #[allow(private_interfaces)]
    pub fn try_take_pending_consumer(&self) -> Option<yring::Consumer<Message>> {
        let mut pending = self.pending.lock().unwrap();
        // The rings on their way to [`PeerRings`] come first.
        let others = self.others.as_ref();
        if others.is_some_and(|others| others.replaces_direct()) {
            return None;
        }
        pending.take_next()
    }

    /// Wake drivers waiting for receive capacity.
    pub fn notify_space(&self) {
        self.space.notify_changed();
    }
}

#[cfg(test)]
mod tests;
