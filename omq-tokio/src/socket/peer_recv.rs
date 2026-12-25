//! Socket-owned PEER fan-in. Each peer identity has one bounded queue, which
//! its connections fill one after another; ordinary receives share one fair
//! receiver. What a connection left unread stays readable, also after another
//! one took over its identity.

use crate::engine::receive_cell::ReceiveCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::Wake;

use bytes::Bytes;
use fanring::{mpsc, teardown::Coordinated};
use omq_proto::flow::DrainBudget;
use omq_proto::{Error, Message, Result};
use rustc_hash::FxHashMap;
use tokio_util::sync::CancellationToken;

use crate::engine::signal::{DataSignal, StateSignal};

mod budget;
mod registration;
mod sink;
mod slab;
mod source;

pub use source::{ReceiveLane, ReceiveReceipt, UnshiftError};

#[cfg(test)]
mod tests;

use budget::Budget;
use registration::{Joined, Registration};
pub(crate) use sink::PeerRecvSink;

#[derive(Debug, Clone, Copy)]
struct RecvLimits {
    // Includes peers without a connection whose messages await draining.
    peers: usize,
    // Per peer identity, including the one message claimed or held for its
    // current connection.
    messages: usize,
    // Retained allocation backing and frame tables, per peer identity.
    // Identity is stored once per connection.
    bytes: usize,
}

impl From<&omq_proto::Options> for RecvLimits {
    fn from(options: &omq_proto::Options) -> Self {
        Self {
            peers: options.peer_max_peers,
            messages: options.peer_recv_max_messages,
            bytes: options.peer_recv_max_bytes.unwrap_or_else(|| {
                omq_proto::options::DEFAULT_PEER_MAX_BYTES
                    .max(options.max_message_size.unwrap_or(0))
            }),
        }
    }
}

/// Socket-owned receiver, serialized by the ordinary receive path.
#[derive(Debug)]
pub(crate) struct PeerReceiver {
    shared: Arc<RecvShared>,
    receiver: Option<mpsc::Receiver<RecvItem, Coordinated>>,
    async_waiters: usize,
    handoff_pending: bool,
    paused: Vec<PausedSource>,
    /// Messages that left their lane and that nobody can target any more.
    /// Every receive delivers them before anything else.
    given_back: VecDeque<GivenBack>,
    observed_empty: bool,
    /// Queues without a connection may wait for their last receive.
    departed: bool,
    deferred: DeferredRelease,
    sources: LaneSources,
}

/// Registration spans only the async wait, never a drain. Cancellation must
/// pass a pending wake to another receiver if messages remain buffered.
#[derive(Debug)]
pub(super) struct ReceiveWaiter<'a>(&'a ReceiveCell<PeerReceiver>);

impl Drop for ReceiveWaiter<'_> {
    fn drop(&mut self) {
        let mut receiver = self.0.lock();
        receiver.async_waiters -= 1;
        receiver.handoff_pending = false;

        if !receiver.is_empty() && (!receiver.observed_empty || !receiver.shared.data.is_idle()) {
            receiver.wake_waiter();
        }
    }
}

#[derive(Debug)]
struct RecvShared {
    registration: Mutex<Registration>,
    closed: AtomicBool,
    /// Fires once `closed` is set, for connections that have no other work.
    receive_ended: CancellationToken,
    data: Arc<DataSignal>,
    blocking: Arc<super::recv::BlockingRecvWaker>,
    // Observation only. One source never consumes another source's capacity.
    messages: Arc<AtomicUsize>,
    /// Work for the receiver, as `CLAIM_CHANGED` and `PEER_DEPARTED` bits.
    control_pending: AtomicU8,
}

impl RecvShared {
    const CLAIM_CHANGED: u8 = 1;
    /// A queue without a connection closes once it is empty.
    const PEER_DEPARTED: u8 = 2;

    fn registration(&self) -> MutexGuard<'_, Registration> {
        self.registration
            .lock()
            .expect("PEER registration poisoned")
    }

    /// A claim was released, or its connection ended.
    fn source_changed(&self) {
        self.request(Self::CLAIM_CHANGED);
        self.mark();
    }

    fn request(&self, work: u8) {
        self.control_pending.fetch_or(work, Ordering::Release);
    }

    fn mark(&self) {
        self.data.mark();
        self.blocking.wake();
    }

    fn wake_all(&self) {
        self.data.wake_all();
        self.blocking.wake();
    }
}

/// Receive state of one connection. The lane and the budget belong to the queue
/// of its identity.
#[derive(Debug)]
struct QueueState {
    identity: omq_proto::Identity,
    status: AtomicU8,
    space: StateSignal,
    cancel: CancellationToken,
    lane: mpsc::LaneId,
    data: StateSignal,
    budget: Arc<Budget>,
}

impl QueueState {
    /// No other connection took over the identity. Without this, the
    /// connection's lane takes no more claims for it.
    const CURRENT: u8 = 1;
    const CONNECTED: u8 = 2;
    /// The connection's lane is paused for one message, which a receipt or
    /// [`PausedSource::held`] has. Whoever clears this returns its charge.
    const CLAIMED: u8 = 4;
    /// A rival took over the identity, so this connection delivers nothing
    /// more.
    const BEATEN: u8 = 8;
    const LIVE: u8 = Self::CURRENT | Self::CONNECTED;

    fn live(&self) -> bool {
        self.status.load(Ordering::Acquire) & Self::LIVE == Self::LIVE
    }

    fn connected(&self) -> bool {
        self.status.load(Ordering::Acquire) & Self::CONNECTED != 0
    }

    /// Replaced, but free to deliver the rest of its input.
    fn finishes(&self) -> bool {
        self.status.load(Ordering::Acquire) & (Self::CURRENT | Self::BEATEN) == 0
    }

    fn claim(&self) -> bool {
        // Claim and retirement modify the same atomic. Whichever runs second
        // observes the first and requests a control scan.
        self.status.fetch_or(Self::CLAIMED, Ordering::AcqRel) & Self::LIVE == Self::LIVE
    }

    fn release_claim(&self) -> bool {
        self.status.fetch_and(!Self::CLAIMED, Ordering::AcqRel) & Self::CLAIMED != 0
    }

    /// Another connection takes over the identity, maybe as a rival. Returns
    /// whether a claim is left.
    fn retire(&self, by_rival: bool) -> bool {
        if by_rival {
            self.status.fetch_or(Self::BEATEN, Ordering::Relaxed);
        }

        self.status.fetch_and(!Self::CURRENT, Ordering::AcqRel) & Self::CLAIMED != 0
    }

    fn disconnect(&self) -> bool {
        self.status.fetch_and(!Self::CONNECTED, Ordering::AcqRel) & Self::CLAIMED != 0
    }

    /// Wake everything that waits for this connection.
    fn notify(&self) {
        self.space.notify_changed();
        self.data.notify_changed();
        self.budget.space.notify_changed();
    }
}

#[derive(Debug)]
struct PausedSource {
    state: Arc<QueueState>,
    held: Option<Message>,
    /// Charge of the claimed message, held or not.
    bytes: usize,
}

/// A message that left its lane, still charged.
#[derive(Debug)]
struct GivenBack {
    state: Arc<QueueState>,
    message: Message,
    bytes: usize,
}

impl Wake for QueueState {
    fn wake(self: Arc<Self>) {
        self.space.notify_changed();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.space.notify_changed();
    }
}

/// One queued message and its source charge. A connection's first item also
/// carries its source state; later items name their source only by lane,
/// so producer and receiver share no reference count per message.
///
/// The receiver returns the charge of every item it takes. Items left at
/// receive teardown are dropped without it: a closed socket admits nothing.
#[derive(Debug)]
struct RecvItem {
    message: Message,
    bytes: usize,
    announce: Option<Arc<QueueState>>,
}

impl RecvItem {
    fn budget_bytes(&self, state: &QueueState) -> usize {
        self.message
            .max_message_size_len()
            .saturating_add(state.identity.as_ref().len())
            .saturating_add(std::mem::size_of::<omq_proto::message::Payload>())
    }
}

/// The connection behind each receive lane, learned from its first item. Items
/// after that are its own until the first one of the next connection.
/// Lane IDs never repeat, so a stale entry can never match a new lane.
#[derive(Debug, Default)]
struct LaneSources {
    states: FxHashMap<mpsc::LaneId, Arc<QueueState>>,
}

impl LaneSources {
    fn resolve(
        &mut self,
        lane: mpsc::LaneId,
        announce: Option<Arc<QueueState>>,
    ) -> &Arc<QueueState> {
        if let Some(state) = announce {
            self.adopt(lane, state);
        }

        self.states.get(&lane).expect("announced source")
    }

    /// Runs once per connection. Each one also drops the sources that can
    /// queue nothing more: disconnected with no charge left.
    #[cold]
    fn adopt(&mut self, lane: mpsc::LaneId, state: Arc<QueueState>) {
        self.states
            .retain(|_, state| state.connected() || !state.budget.is_empty());
        self.states.insert(lane, state);
    }
}

/// Charges of delivered messages not yet returned, one entry per source.
/// Returning them in batches keeps the receiver from writing a source's
/// budget counters once per message.
#[derive(Debug, Default)]
struct DeferredRelease {
    entries: Vec<DeferredCharge>,
    /// Index of the entry used last.
    last: usize,
}

#[derive(Debug)]
struct DeferredCharge {
    budget: Arc<Budget>,
    messages: usize,
    bytes: usize,
    /// The budget's deferral limits, read once: the budget's own cache line
    /// belongs to the producer while it admits messages.
    max_messages: usize,
    max_bytes: usize,
}

impl DeferredRelease {
    fn add(&mut self, budget: &Arc<Budget>, bytes: usize) {
        let index = match self.entries.get(self.last) {
            Some(entry) if Arc::ptr_eq(&entry.budget, budget) => self.last,
            _ => self.find_or_insert(budget),
        };

        self.last = index;
        let entry = &mut self.entries[index];
        entry.messages += 1;
        entry.bytes = entry.bytes.saturating_add(bytes);

        if entry.messages >= entry.max_messages || entry.bytes >= entry.max_bytes {
            entry.budget.release(entry.messages, entry.bytes);
            entry.messages = 0;
            entry.bytes = 0;
        }
    }

    fn find_or_insert(&mut self, budget: &Arc<Budget>) -> usize {
        if let Some(index) = self
            .entries
            .iter()
            .position(|entry| Arc::ptr_eq(&entry.budget, budget))
        {
            return index;
        }

        let (max_messages, max_bytes) = budget.deferred_limit();
        self.entries.push(DeferredCharge {
            budget: budget.clone(),
            messages: 0,
            bytes: 0,
            max_messages,
            max_bytes,
        });
        self.entries.len() - 1
    }

    /// Return every held charge. Called before the receiver reports empty,
    /// so a source never waits on charges of messages already delivered.
    fn flush(&mut self) {
        for entry in self.entries.drain(..) {
            entry.budget.release(entry.messages, entry.bytes);
        }

        self.last = 0;
    }
}

/// Actor-owned connection registration and identity handover. Registration and
/// shutdown share a cold lock; message drains never take it.
#[derive(Debug)]
pub(crate) struct PeerRecvRoutes {
    shared: Arc<RecvShared>,
    /// Unset in tests that own their receiver.
    receiver: Weak<ReceiveCell<PeerReceiver>>,
    limits: RecvLimits,
}

impl PeerRecvRoutes {
    pub(crate) fn new(
        hwm: usize,
        handles: &super::recv::SpscHandles,
        options: &omq_proto::Options,
    ) -> (Self, PeerReceiver) {
        Self::with_limits(hwm, handles, options.into())
    }

    fn with_limits(
        hwm: usize,
        handles: &super::recv::SpscHandles,
        limits: RecvLimits,
    ) -> (Self, PeerReceiver) {
        let (registrar, receiver) = mpsc::channel_with_policy(hwm);
        let shared = Arc::new(RecvShared {
            registration: Mutex::new(Registration::new(registrar)),
            closed: AtomicBool::new(false),
            receive_ended: CancellationToken::new(),
            data: handles.recv_signal.clone(),
            blocking: handles.blocking_recv_waker.clone(),
            messages: Arc::new(AtomicUsize::new(0)),
            control_pending: AtomicU8::new(0),
        });

        let receiver = PeerReceiver {
            shared: shared.clone(),
            receiver: Some(receiver),
            async_waiters: 0,
            handoff_pending: false,
            paused: Vec::new(),
            given_back: VecDeque::new(),
            observed_empty: true,
            departed: false,
            deferred: DeferredRelease::default(),
            sources: LaneSources::default(),
        };

        (
            Self {
                shared,
                receiver: Weak::new(),
                limits,
            },
            receiver,
        )
    }

    pub(crate) fn set_receiver(&mut self, receiver: &Arc<ReceiveCell<PeerReceiver>>) {
        self.receiver = Arc::downgrade(receiver);
    }

    /// Free the places of departed peers that left no message. A receive does
    /// that as well, but the application may only be sending.
    fn close_departed_queues(&self) {
        let departed = self.shared.registration().has_departed();
        if departed && let Some(receiver) = self.receiver.upgrade() {
            let mut receiver = receiver.lock();
            receiver.process_source_changes();
            receiver.close_departed_queues();
        }
    }

    /// Whether a new connection of `identity` need not wait until older ones
    /// have delivered the rest of their input.
    pub(crate) fn may_replace(&self, identity: &Bytes) -> bool {
        self.shared
            .registration()
            .may_replace(identity, self.limits.peers)
    }

    /// Add a connection, which takes over from the current one of its identity.
    /// Unread messages keep their places in the queue that both share. The
    /// current one still delivers the rest of its input, unless the new one is
    /// its `rival`.
    pub(crate) fn register_peer(
        &mut self,
        identity: omq_proto::Identity,
        cancel: CancellationToken,
        rival: bool,
    ) -> Result<PeerRecvSink> {
        self.close_departed_queues();
        let mut registration = self.shared.registration();
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }

        let messages = &self.shared.messages;
        let Some(joined) = registration.connect(identity, cancel, self.limits, messages) else {
            return Err(Error::Protocol(
                "PEER receive closed or peer queue limit reached".into(),
            ));
        };
        drop(registration);

        let Joined {
            state,
            producer,
            replaced,
        } = joined;
        if let Some(replaced) = replaced {
            let claimed = replaced.retire(rival);
            replaced.cancel.cancel();
            replaced.notify();

            if claimed {
                self.shared.source_changed();
            }
        }

        Ok(PeerRecvSink::new(producer, state, self.shared.clone()))
    }

    pub(crate) fn close_receive(&self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.receive_ended.cancel();
        self.shared.wake_all();

        for state in self.shared.registration().connections() {
            state.notify();
        }
    }
}

impl Drop for PeerRecvRoutes {
    fn drop(&mut self) {
        self.close_receive();
        for state in self.shared.registration().connections() {
            state.cancel.cancel();
        }
    }
}

impl PeerReceiver {
    pub(super) fn wait(receiver: &ReceiveCell<Self>) -> ReceiveWaiter<'_> {
        receiver.lock().async_waiters += 1;
        ReceiveWaiter(receiver)
    }

    fn wake_waiter(&mut self) {
        if self.async_waiters != 0 && !self.handoff_pending {
            self.handoff_pending = true;
            self.shared.data.reschedule();
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.shared.messages.load(Ordering::Acquire) == 0
    }

    /// Returns the unread messages, to be dropped without the lock. That can run
    /// code of the application.
    pub(crate) fn shutdown(&mut self) -> Vec<Message> {
        let connections: Vec<_> = {
            let registration = self.shared.registration();
            self.shared.closed.store(true, Ordering::Release);
            registration.connections().cloned().collect()
        };
        self.shared.receive_ended.cancel();

        // They discard their input from now on, and may still send.
        for state in connections {
            state.notify();
        }

        // Coordinated teardown reclaims unread payloads even while senders
        // remain alive. Never run payload drops under the registration lock.
        self.deferred.flush();
        let receiver = self.receiver.take();
        let unread = receiver.map_or_else(Vec::new, |receiver| self.release_unread(receiver));
        self.sources.states.clear();
        self.shared.wake_all();
        unread
    }

    /// Return the charges of messages nobody will read, held lanes included, and
    /// the messages themselves, to be dropped without the lock.
    /// A send racing this teardown can still publish; its charge is never
    /// returned, which a closed socket no longer observes.
    fn release_unread(
        &mut self,
        mut receiver: mpsc::Receiver<RecvItem, Coordinated>,
    ) -> Vec<Message> {
        let mut unread = Vec::new();
        for paused in self.paused.drain(..) {
            let _ = receiver.resume(&paused.state.lane);
            if paused.held.is_some() && paused.state.release_claim() {
                paused.state.budget.release(1, paused.bytes);
            }
            unread.extend(paused.held);
        }
        for given_back in self.given_back.drain(..) {
            given_back.state.budget.release(1, given_back.bytes);
            unread.push(given_back.message);
        }

        while let Ok((lane, mut item)) = receiver.with_lane_ids().try_recv() {
            let state = self.sources.resolve(lane, item.announce.take());
            state.budget.release(1, item.bytes);
            unread.push(item.message);
        }

        unread
    }

    /// Close the queues of departed peers that hold no message.
    fn close_departed_queues(&mut self) {
        // Delivered messages must not count as unread.
        self.deferred.flush();
        if let Some(receiver) = &mut self.receiver {
            let mut registration = self.shared.registration();
            registration.close_empty(receiver);
            self.departed = registration.has_departed();
        }
    }

    /// Receive one currently queued message without waiting.
    pub(crate) fn try_recv(&mut self) -> Result<Message> {
        self.process_source_changes();
        if !self.given_back.is_empty() {
            return self.receive_given_back();
        }

        self.shared.data.begin_drain();
        let mut budget = DrainBudget::WORKER;

        self.drain_one(&mut budget)
    }

    fn drain_one(&mut self, budget: &mut DrainBudget) -> Result<Message> {
        let receiver = self.receiver.as_mut().ok_or(Error::Closed)?;
        let Ok((lane, mut item)) = receiver.with_lane_ids().try_recv_fair() else {
            self.observed_empty = true;
            receiver.release_consumed();
            self.deferred.flush();
            if self.departed {
                self.close_departed_queues();
            }

            if self.shared.data.clear_after(true) {
                self.shared.blocking.wake();
            }

            return if self.shared.closed.load(Ordering::Acquire) {
                Err(Error::Closed)
            } else {
                Err(Error::WouldBlock)
            };
        };

        let state = self.sources.resolve(lane, item.announce.take());
        let _ = budget.account(item.budget_bytes(state));
        self.deferred.add(&state.budget, item.bytes);
        let message = Message::with_identity(state.identity.clone(), item.message);
        self.observed_empty = false;
        // Another caller may already be parked on this batch's
        // coalesced signal. No handoff work for a sole receiver.
        self.wake_waiter();

        Ok(message)
    }

    /// Fair bulk drain into reusable caller storage. Never waits to fill a batch.
    /// Returns `WouldBlock` only if no message was appended; zero limit succeeds.
    pub(crate) fn try_recv_many_into(
        &mut self,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize> {
        self.drain_many(Self::bulk_budget(max), out)
    }

    pub(crate) fn try_recv_many_after_first(
        &mut self,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize> {
        let mut budget = Self::bulk_budget(max);
        let first = out.last().expect("first message already received");
        let _ = budget.account(first.max_message_size_len());

        // Even an exhausted budget must release the first message's credits.
        self.drain_many(budget, out)
    }

    fn bulk_budget(max: usize) -> DrainBudget {
        DrainBudget::new(
            max.min(super::recv::RECV_BATCH_MESSAGES),
            omq_proto::flow::max_batch_bytes(),
        )
    }

    fn drain_many(&mut self, mut budget: DrainBudget, out: &mut Vec<Message>) -> Result<usize> {
        self.process_source_changes();
        let start = out.len();
        while !self.given_back.is_empty() && !budget.exhausted() {
            let message = self.receive_given_back()?;
            let _ = budget.account(message.max_message_size_len());
            out.push(message);
        }

        self.shared.data.begin_drain();
        let mut error = None;

        while !budget.exhausted() {
            match self.drain_one(&mut budget) {
                Ok(message) => {
                    out.push(message);
                }
                Err(stopped) => {
                    error = Some(stopped);
                    break;
                }
            }
        }

        if let Some(receiver) = &mut self.receiver {
            receiver.release_consumed();
        }

        if out.len() == start
            && let Some(error) = error
        {
            Err(error)
        } else {
            Ok(out.len() - start)
        }
    }
}

impl Drop for PeerReceiver {
    fn drop(&mut self) {
        drop(self.shutdown());
    }
}
