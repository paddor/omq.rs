//! Socket-owned PEER fan-in. Each connection owns a bounded producer;
//! ordinary receives share one fair receiver with reconnect fencing.

use crate::engine::receive_cell::ReceiveCell;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Wake;

use bytes::Bytes;
use fanring::{mpsc, teardown::Coordinated};
use omq_proto::flow::DrainBudget;
use omq_proto::{Error, Message, Result};
use rustc_hash::FxHashMap;
use tokio_util::sync::CancellationToken;

use crate::engine::signal::{DataSignal, StateSignal};

mod budget;
mod sink;
mod source;

pub use source::{ReceiveLane, ReceiveReceipt, UnshiftError};

#[cfg(test)]
mod tests;

use budget::{Budget, QueuedMessage};
pub(crate) use sink::PeerRecvSink;

#[derive(Debug, Clone, Copy)]
struct RecvLimits {
    // Includes disconnected queues awaiting draining.
    peers: usize,
    // Per connection, including its one claimed or held message.
    messages: usize,
    // Retained allocation backing and frame tables, per connection.
    // Identity is stored once per peer.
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
    yield_pending: bool,
    async_waiters: usize,
    handoff_pending: bool,
    paused: Vec<PausedSource>,
    observed_empty: bool,
    deferred: DeferredRelease,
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
    data: Arc<DataSignal>,
    blocking: Arc<super::recv::BlockingRecvWaker>,
    // Observation only. One source never consumes another source's capacity.
    messages: Arc<AtomicUsize>,
    control_pending: AtomicBool,
}

/// Cold registration and shutdown only. Ready-peer selection belongs to fanring.
#[derive(Debug)]
struct Registration {
    registrar: mpsc::Sender<RecvItem, Coordinated>,
    states: Vec<Weak<QueueState>>,
}

impl RecvShared {
    fn source_changed(&self) {
        self.control_pending.swap(true, Ordering::Release);
        self.mark();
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

#[derive(Debug)]
struct QueueState {
    identity: omq_proto::Identity,
    // Identity handover invalidates the old queue before publishing its replacement.
    status: AtomicU8,
    space: StateSignal,
    cancel: CancellationToken,
    lane: mpsc::LaneId,
    data: StateSignal,
    budget: Arc<Budget>,
}

impl QueueState {
    const CURRENT: u8 = 1;
    const CONNECTED: u8 = 2;
    const CLAIMED: u8 = 4;
    const LIVE: u8 = Self::CURRENT | Self::CONNECTED;

    fn current(&self) -> bool {
        self.status.load(Ordering::Acquire) & Self::CURRENT != 0
    }

    fn live(&self) -> bool {
        self.status.load(Ordering::Acquire) & Self::LIVE == Self::LIVE
    }

    fn claim(&self) -> bool {
        // Claim and retirement modify the same atomic. Whichever runs second
        // observes the first and requests a control scan.
        self.status.fetch_or(Self::CLAIMED, Ordering::AcqRel) & Self::LIVE == Self::LIVE
    }

    fn release_claim(&self) -> bool {
        self.status.fetch_and(!Self::CLAIMED, Ordering::AcqRel) & Self::CLAIMED != 0
    }

    fn retire(&self) -> bool {
        self.status.fetch_and(!Self::CURRENT, Ordering::AcqRel) & Self::CLAIMED != 0
    }

    fn disconnect(&self) -> bool {
        self.status.fetch_and(!Self::CONNECTED, Ordering::AcqRel) & Self::CLAIMED != 0
    }
}

#[derive(Debug)]
struct PausedSource {
    state: Arc<QueueState>,
    held: Option<QueuedMessage>,
}

impl Wake for QueueState {
    fn wake(self: Arc<Self>) {
        self.space.notify_changed();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.space.notify_changed();
    }
}

/// One queued message and its source charge. Dropping an item still holding
/// its message returns the charge; a receiver that takes the message owns
/// the release.
#[derive(Debug)]
struct RecvItem {
    message: Option<Message>,
    bytes: usize,
    state: Arc<QueueState>,
}

impl RecvItem {
    fn budget_bytes(&self) -> usize {
        self.message
            .as_ref()
            .map_or(0, Message::max_message_size_len)
            .saturating_add(self.state.identity.as_ref().len())
            .saturating_add(std::mem::size_of::<omq_proto::message::Payload>())
    }

    /// Take the message for a receipt, which then holds the charge.
    fn into_claim(mut self) -> (Arc<QueueState>, QueuedMessage) {
        let message = self.message.take().expect("queued message");
        let permit = budget::Permit::new(&self.state.budget, self.bytes);
        (
            self.state.clone(),
            QueuedMessage::with_permit(message, permit),
        )
    }
}

impl Drop for RecvItem {
    fn drop(&mut self) {
        if self.message.is_some() {
            self.state.budget.release(1, self.bytes);
        }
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

        let (max_messages, max_bytes) = entry.budget.deferred_limit();
        if entry.messages >= max_messages || entry.bytes >= max_bytes {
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

        self.entries.push(DeferredCharge {
            budget: budget.clone(),
            messages: 0,
            bytes: 0,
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
    previous: FxHashMap<Bytes, Weak<QueueState>>,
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
        let (registrar, receiver) = mpsc::channel_with_policy(hwm.max(16));
        let shared = Arc::new(RecvShared {
            registration: Mutex::new(Registration {
                registrar,
                states: Vec::new(),
            }),
            closed: AtomicBool::new(false),
            data: handles.recv_signal.clone(),
            blocking: handles.blocking_recv_waker.clone(),
            messages: Arc::new(AtomicUsize::new(0)),
            control_pending: AtomicBool::new(false),
        });

        let receiver = PeerReceiver {
            shared: shared.clone(),
            receiver: Some(receiver),
            yield_pending: false,
            async_waiters: 0,
            handoff_pending: false,
            paused: Vec::new(),
            observed_empty: true,
            deferred: DeferredRelease::default(),
        };

        (
            Self {
                shared,
                previous: FxHashMap::default(),
                limits,
            },
            receiver,
        )
    }

    pub(crate) fn register_peer(
        &mut self,
        identity: omq_proto::Identity,
        cancel: CancellationToken,
    ) -> Result<PeerRecvSink> {
        let mut registration = self
            .shared
            .registration
            .lock()
            .expect("PEER registration poisoned");

        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }

        // The idle registrar owns one internal lane. Retired connection rings
        // still count until fanring observes them disconnected and empty.
        let Ok(producer) = registration
            .registrar
            .try_register_bounded(self.limits.peers.saturating_add(1))
        else {
            return Err(Error::Protocol(
                "PEER receive closed or peer queue limit reached".into(),
            ));
        };

        // Reclaim weak keys on churn, not on the data path. This also bounds
        // identities of disconnected peers, not merely their message rings.
        self.previous.retain(|_, state| state.strong_count() != 0);
        registration
            .states
            .retain(|state| state.strong_count() != 0);

        let state = Arc::new(QueueState {
            identity,
            status: AtomicU8::new(QueueState::LIVE),
            space: StateSignal::new(),
            cancel,
            lane: producer.lane(),
            data: StateSignal::new(),
            budget: Arc::new(Budget::new(
                self.limits.messages,
                self.limits.bytes,
                self.shared.messages.clone(),
            )),
        });

        registration.states.push(Arc::downgrade(&state));
        if let Some(previous) = self
            .previous
            .insert(state.identity.to_bytes(), Arc::downgrade(&state))
            .and_then(|state| state.upgrade())
        {
            let claimed = previous.retire();
            previous.cancel.cancel();
            previous.space.notify_changed();
            previous.data.notify_changed();
            previous.budget.space.notify_changed();

            if claimed {
                self.shared.source_changed();
            }
        }

        drop(registration);
        Ok(PeerRecvSink::new(producer, state, self.shared.clone()))
    }

    pub(crate) fn close_receive(&self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.wake_all();

        for state in self.previous.values().filter_map(Weak::upgrade) {
            state.space.notify_changed();
            state.data.notify_changed();
            state.budget.space.notify_changed();
        }
    }
}

impl Drop for PeerRecvRoutes {
    fn drop(&mut self) {
        self.close_receive();
        for state in self.previous.values().filter_map(Weak::upgrade) {
            state.cancel.cancel();
            state.space.notify_changed();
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

    pub(crate) fn shutdown(&mut self) {
        let states = {
            let mut registration = self
                .shared
                .registration
                .lock()
                .expect("PEER registration poisoned");
            self.shared.closed.store(true, Ordering::Release);

            std::mem::take(&mut registration.states)
        };

        for state in states.into_iter().filter_map(|state| state.upgrade()) {
            state.cancel.cancel();
            state.space.notify_changed();
            state.data.notify_changed();
            state.budget.space.notify_changed();
        }

        // Coordinated teardown reclaims unread payloads even while senders
        // remain alive. Never run payload drops under the registration lock.
        self.deferred.flush();
        self.receiver.take();
        self.paused.clear();
        self.shared.wake_all();
    }

    pub(crate) fn take_yield_pending(&mut self) -> bool {
        std::mem::take(&mut self.yield_pending)
    }

    /// Receive one currently queued message without waiting.
    pub(crate) fn try_recv(&mut self) -> Result<Message> {
        self.process_source_changes();
        self.shared.data.begin_drain();
        let mut budget = DrainBudget::WORKER;

        self.drain_one(&mut budget)
    }

    fn drain_one(&mut self, budget: &mut DrainBudget) -> Result<Message> {
        self.yield_pending = false;
        let receiver = self.receiver.as_mut().ok_or(Error::Closed)?;

        while !budget.exhausted() {
            if let Ok(mut item) = receiver.try_recv_fair() {
                let _ = budget.account(item.budget_bytes());
                if item.state.current() {
                    self.observed_empty = false;
                    let body = item.message.take().expect("queued message");
                    self.deferred.add(&item.state.budget, item.bytes);
                    let message = Message::with_identity(item.state.identity.clone(), body);
                    // Another caller may already be parked on this batch's
                    // coalesced signal. No handoff work for a sole receiver.
                    self.wake_waiter();

                    return Ok(message);
                }
                // Dropping a stale generation releases its source's storage.
            } else {
                self.observed_empty = true;
                receiver.release_consumed();
                self.deferred.flush();

                if self.shared.data.clear_after(true) {
                    self.shared.blocking.wake();
                }

                return if self.shared.closed.load(Ordering::Acquire) {
                    Err(Error::Closed)
                } else {
                    Err(Error::WouldBlock)
                };
            }
        }

        // Reconnect churn cannot bury runtime/control work behind stale data.
        receiver.release_consumed();
        self.deferred.flush();
        self.yield_pending = true;
        self.shared.data.clear_after(false);
        self.shared.data.reschedule();
        self.shared.blocking.wake();

        Err(Error::WouldBlock)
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
        self.shutdown();
    }
}
