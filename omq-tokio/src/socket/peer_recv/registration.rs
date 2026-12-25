//! One receive queue per peer identity. The connections of an identity use it
//! one after another, so their messages stay in order.

use std::collections::VecDeque;
use std::collections::hash_map::Entry;

use super::{
    Arc, AtomicU8, AtomicUsize, Budget, Bytes, CancellationToken, Coordinated, FxHashMap,
    QueueState, RecvItem, RecvLimits, StateSignal, mpsc,
};

pub(super) type Producer = mpsc::Sender<RecvItem, Coordinated>;

/// The receive queue of one identity. All its connections together have one
/// place among the peers, one turn per receive round and one set of limits.
#[derive(Debug)]
struct PeerQueue {
    lane: mpsc::LaneId,
    budget: Arc<Budget>,
    /// Connections that have not ended, oldest first. Only the first writes.
    connections: VecDeque<Arc<QueueState>>,
    /// Left by the last connection for the next one.
    producer: Option<Producer>,
}

/// A new connection of an identity.
pub(super) struct Joined {
    pub(super) state: Arc<QueueState>,
    /// `None` while an older connection still writes to the queue.
    pub(super) producer: Option<Producer>,
    /// The connection that this one replaces.
    pub(super) replaced: Option<Arc<QueueState>>,
}

/// Cold registration and shutdown only. Ready-peer selection belongs to fanring.
/// The receiver may lock this while it is itself locked, never the reverse.
#[derive(Debug)]
pub(super) struct Registration {
    pub(super) registrar: Producer,
    queues: FxHashMap<Bytes, PeerQueue>,
    /// Connections that a newer one replaced and that have not ended.
    replaced: usize,
    /// Identities without a connection, whose queues close once they are empty.
    departed: Vec<Bytes>,
}

impl Registration {
    pub(super) fn new(registrar: Producer) -> Self {
        Self {
            registrar,
            queues: FxHashMap::default(),
            replaced: 0,
            departed: Vec::new(),
        }
    }

    /// Add a connection. `None` if its identity is new and the peer limit is
    /// reached.
    pub(super) fn connect(
        &mut self,
        identity: omq_proto::Identity,
        cancel: CancellationToken,
        limits: RecvLimits,
        socket_messages: &Arc<AtomicUsize>,
    ) -> Option<Joined> {
        let queue = match self.queues.entry(identity.to_bytes()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                // The idle registrar owns one internal lane.
                let lanes = limits.peers.saturating_add(1);
                let producer = self.registrar.try_register_bounded(lanes).ok()?;
                entry.insert(PeerQueue {
                    lane: producer.lane(),
                    budget: Arc::new(Budget::new(
                        limits.messages,
                        limits.bytes,
                        socket_messages.clone(),
                    )),
                    connections: VecDeque::new(),
                    producer: Some(producer),
                })
            }
        };

        let state = Arc::new(QueueState {
            identity,
            status: AtomicU8::new(QueueState::LIVE),
            space: StateSignal::new(),
            cancel,
            lane: queue.lane,
            data: StateSignal::new(),
            budget: queue.budget.clone(),
        });
        let replaced = queue.connections.back().cloned();
        queue.connections.push_back(state.clone());
        let producer = if replaced.is_none() {
            self.departed
                .retain(|identity| identity != state.identity.as_ref());
            queue.producer.take()
        } else {
            self.replaced += 1;
            None
        };

        Some(Joined {
            state,
            producer,
            replaced,
        })
    }

    /// The producer, once every older connection of the identity has ended.
    pub(super) fn take_producer(&mut self, state: &Arc<QueueState>) -> Option<Producer> {
        let queue = self.queues.get_mut(state.identity.as_ref())?;
        let first = queue.connections.front()?;

        Arc::ptr_eq(first, state)
            .then(|| queue.producer.take())
            .flatten()
    }

    /// End a connection and keep its producer. Returns the connection that may
    /// write next.
    pub(super) fn disconnect(
        &mut self,
        state: &Arc<QueueState>,
        producer: &mut Option<Producer>,
    ) -> Option<Arc<QueueState>> {
        let queue = self.queues.get_mut(state.identity.as_ref())?;
        queue
            .connections
            .retain(|connection| !Arc::ptr_eq(connection, state));
        if producer.is_some() {
            queue.producer = producer.take();
        }

        let next = queue.connections.front().cloned();
        if next.is_some() {
            self.replaced -= 1;
        } else {
            self.departed.push(state.identity.to_bytes());
        }

        next
    }

    /// Whether a new connection of `identity` may take over now. One replaced
    /// connection per identity may deliver the rest of its input, and up to
    /// `limit` in all. That bounds what waits in front of full queues.
    pub(super) fn may_replace(&self, identity: &Bytes, limit: usize) -> bool {
        let one_connection = |queue: &PeerQueue| queue.connections.len() < 2;
        self.replaced < limit || self.queues.get(identity).is_none_or(one_connection)
    }

    pub(super) fn has_departed(&self) -> bool {
        !self.departed.is_empty()
    }

    /// Close the queues of departed identities that hold no message. A
    /// claimed message still counts for its queue.
    pub(super) fn close_empty(&mut self, receiver: &mut mpsc::Receiver<RecvItem, Coordinated>) {
        let queues = &mut self.queues;
        self.departed.retain(|identity| {
            let unread = |queue: &PeerQueue| !queue.budget.is_empty();
            if queues.get(identity).is_some_and(unread) {
                return true;
            }

            if let Some(queue) = queues.remove(identity) {
                // Without a producer, the lane cannot fill any more.
                drop(queue.producer);
                let _ = receiver.close_lane(&queue.lane);
            }

            false
        });
    }

    /// Every connection that has not ended.
    pub(super) fn connections(&self) -> impl Iterator<Item = &Arc<QueueState>> {
        self.queues.values().flat_map(|queue| &queue.connections)
    }
}
