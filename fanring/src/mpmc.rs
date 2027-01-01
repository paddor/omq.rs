//! Dynamic MPMC channel built from one bounded SPSC ring per sender.
//!
//! Senders never contend on a shared queue tail. Receivers drain ready rings
//! into bounded local queues whose work can be stolen in batches by competing
//! receivers. Ordering is relaxed.

use crate::teardown::{Deferred, Teardown};

use std::fmt;

use arc_swap::ArcSwap;
use concurrent_queue::ConcurrentQueue;

use crate::compat::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering, lock};
use crate::config::{WaitStrategy, validate_capacity};
use crate::publication::{Publication, PublicationTracker};
use crate::ready::{LANES_PER_PAGE, LaneSignal, PAGES_PER_GROUP, ReadyGroup, ReadyPage};
use crate::wait::{MultiWaitCell, MultiWaitRegistration, WaitSource};

mod receiver;
mod sender;
mod work;

use receiver::{FinishLane, Lane, LaneToken, close_lane};
pub use receiver::{IntoIter, Iter, Receiver, TryIter};
pub use sender::Sender;
use work::WorkQueue;

pub use crate::error::{
    ChannelError, RecvError, RecvTimeoutError, SendError, SendTimeoutError, TryRecvError,
    TryRegisterError, TrySendError,
};

/// Maximum per-sender capacity accepted by [`channel`] and [`try_channel`].
///
/// A ring must also fit one allocation of at most `isize::MAX` bytes. For a
/// large `T` that lowers the limit; [`ChannelError::CapacityTooLarge`] reports
/// the one that applies.
pub const MAX_CAPACITY_PER_SENDER: usize = 1usize << (usize::BITS - 2);

#[cfg(not(all(feature = "loom", loom)))]
const PREFETCH_LIMIT: usize = 64;
#[cfg(all(feature = "loom", loom))]
const PREFETCH_LIMIT: usize = 2;
const TRY_RECV_RETRIES: usize = 1;

/// Create an MPMC channel with one bounded ring per sender.
///
/// Uses [`Deferred`] teardown. See [`channel_with_policy`] to opt into
/// cleanup independent of idle sender lifetimes.
///
/// `capacity_per_sender` must be between 1 and [`MAX_CAPACITY_PER_SENDER`] and is
/// rounded up by `yring` to the next power of two.
///
/// # Panics
///
/// Panics when `capacity_per_sender` is zero or exceeds
/// [`MAX_CAPACITY_PER_SENDER`].
#[must_use]
pub fn channel<T>(capacity_per_sender: usize) -> (Sender<T>, Receiver<T>) {
    try_channel(capacity_per_sender).unwrap_or_else(|error| panic!("{error}"))
}

/// Try to create an MPMC channel with one bounded ring per sender.
///
/// # Errors
///
/// Returns [`ChannelError`] when `capacity_per_sender` is zero or exceeds
/// [`MAX_CAPACITY_PER_SENDER`].
pub fn try_channel<T>(
    capacity_per_sender: usize,
) -> Result<(Sender<T>, Receiver<T>), ChannelError> {
    try_channel_with_policy::<T, Deferred>(capacity_per_sender)
}

/// Create a channel with an explicit teardown policy.
///
/// [`Deferred`] is the default used by [`channel`].
/// [`Coordinated`](crate::teardown::Coordinated) destroys unread payloads while
/// sender handles remain alive; an overlapping send may finish cleanup later.
/// The policy is inherited by all cloned handles.
///
/// # Panics
///
/// Panics when capacity is zero or exceeds [`MAX_CAPACITY_PER_SENDER`].
///
/// # Example
///
/// ```
/// use fanring::{mpmc, teardown::Coordinated};
/// let (mut tx, rx) = mpmc::channel_with_policy::<_, Coordinated>(4);
/// let (reply, response) = std::sync::mpsc::channel::<()>();
/// tx.try_send(reply).unwrap();
/// drop(rx);
/// assert_eq!(response.try_recv(), Err(std::sync::mpsc::TryRecvError::Disconnected));
/// drop(tx);
/// ```
#[must_use]
pub fn channel_with_policy<T, P: Teardown>(
    capacity_per_sender: usize,
) -> (Sender<T, P>, Receiver<T, P>) {
    try_channel_with_policy(capacity_per_sender).unwrap_or_else(|error| panic!("{error}"))
}

/// Fallible version of [`channel_with_policy`].
///
/// # Errors
///
/// Returns [`ChannelError`] when capacity is zero or exceeds
/// [`MAX_CAPACITY_PER_SENDER`].
#[allow(
    clippy::type_complexity,
    reason = "channel constructor returns its two endpoints"
)]
pub fn try_channel_with_policy<T, P: Teardown>(
    capacity_per_sender: usize,
) -> Result<(Sender<T, P>, Receiver<T, P>), ChannelError> {
    validate_capacity::<T>(capacity_per_sender, MAX_CAPACITY_PER_SENDER)?;
    Ok(build_channel(capacity_per_sender))
}

fn build_channel<T, P: Teardown>(capacity_per_sender: usize) -> (Sender<T, P>, Receiver<T, P>) {
    let (producer, consumer) = crate::ring::spsc(capacity_per_sender);
    let group = Arc::new(ReadyGroup::new(0));
    let work_group = Arc::new(ReadyGroup::new(0));
    let page = Arc::new(ReadyPage::new(0, group.clone()));
    let lane_page = Arc::new(LanePage::new(page.clone(), work_group.clone()));
    let signal = Arc::new(LaneSignal::new(page.clone(), 0));
    let key = LaneKey {
        slot: 0,
        generation: 0,
    };
    let local = WorkQueue::bounded(PREFETCH_LIMIT);
    let mut registry = Registry::new(group, work_group, lane_page, local.clone());
    registry.install_lane(LaneToken::new(Lane::new(key, signal.clone(), consumer)));
    let ready = std::sync::Arc::new(registry.clone_ready_topology());
    let shared = Arc::new(Shared {
        registry: Mutex::new(registry),
        #[cfg(not(all(feature = "loom", loom)))]
        work_queues: ArcSwap::from_pointee(vec![(0, local.clone())]),
        #[cfg(all(feature = "loom", loom))]
        work_queues: Mutex::new(vec![(0, local.clone())]),
        ready: ArcSwap::new(ready.clone()),
        ready_generation: AtomicUsize::new(0),
        orphaned_work: WorkQueue::unbounded(),
        publications: PublicationTracker::new(),
        registered_lanes: AtomicUsize::new(1),
        live_senders: AtomicUsize::new(1),
        live_receivers: AtomicUsize::new(1),
        receiver_alive: AtomicBool::new(true),
        data_waiters: MultiWaitCell::new(),
        capacity_per_sender,
    });

    (
        Sender {
            shared: shared.clone(),
            producer,
            key,
            signal,
            wait_strategy: WaitStrategy::default(),
        },
        Receiver {
            shared,
            id: 0,
            local,
            private: std::cell::RefCell::new(std::collections::VecDeque::with_capacity(
                PREFETCH_LIMIT,
            )),
            steal_cursor: 0,
            ready: std::cell::RefCell::new(ready),
            seen_ready_generation: std::cell::Cell::new(0),
            ready_group_cursor: std::cell::Cell::new(0),
            ready_page_cursor: std::cell::Cell::new(0),
            direct_page_cursor: std::cell::Cell::new(0),
            prefer_work: std::cell::Cell::new(false),
            capacity_per_sender: capacity_per_sender.next_power_of_two(),
            wait_strategy: WaitStrategy::default(),
        },
    )
}

pub(crate) struct Shared<T, P: Teardown> {
    registry: Mutex<Registry<T, P>>,
    #[cfg(not(all(feature = "loom", loom)))]
    work_queues: ArcSwap<Vec<(usize, WorkQueue<T>)>>,
    #[cfg(all(feature = "loom", loom))]
    work_queues: Mutex<Vec<(usize, WorkQueue<T>)>>,
    ready: ArcSwap<ReadyTopology<T, P>>,
    ready_generation: AtomicUsize,
    orphaned_work: WorkQueue<T>,
    publications: PublicationTracker,
    registered_lanes: AtomicUsize,
    live_senders: AtomicUsize,
    live_receivers: AtomicUsize,
    receiver_alive: AtomicBool,
    data_waiters: MultiWaitCell,
    capacity_per_sender: usize,
}

impl<T, P: Teardown> Shared<T, P> {
    #[allow(clippy::significant_drop_tightening)]
    #[allow(
        clippy::type_complexity,
        reason = "registration returns the lane key, readiness signal, and producer"
    )]
    fn register_sender(
        &self,
    ) -> Result<(LaneKey, Arc<LaneSignal>, crate::ring::Producer<T, P>), TryRegisterError> {
        if !self.receiver_alive.load(Ordering::Acquire) {
            return Err(TryRegisterError::Disconnected);
        }
        // Allocate outside the registry lock; receivers take it to claim and
        // park lanes.
        let (producer, consumer) = crate::ring::spsc(self.capacity_per_sender);

        let mut registry = lock(&self.registry);
        if !self.receiver_alive.load(Ordering::Acquire) {
            return Err(TryRegisterError::Disconnected);
        }

        let (key, page, topology_changed) = registry.allocate_lane();
        let signal = Arc::new(LaneSignal::new(page, key.slot));
        registry.install_lane(LaneToken::new(Lane::new(key, signal.clone(), consumer)));
        if topology_changed {
            self.ready
                .store(std::sync::Arc::new(registry.clone_ready_topology()));
            self.ready_generation.fetch_add(1, Ordering::Release);
        }
        // Receiver teardown consumes the registry and counters together.
        self.registered_lanes.fetch_add(1, Ordering::Release);
        self.live_senders.fetch_add(1, Ordering::AcqRel);
        Ok((key, signal, producer))
    }

    fn register_receiver(&self) -> (usize, WorkQueue<T>) {
        let local = WorkQueue::bounded(PREFETCH_LIMIT);
        let mut registry = lock(&self.registry);
        let id = registry.register_receiver(local.clone());
        #[cfg(not(all(feature = "loom", loom)))]
        self.work_queues
            .store(std::sync::Arc::new(registry.clone_work_queues()));
        #[cfg(all(feature = "loom", loom))]
        {
            *lock(&self.work_queues) = registry.clone_work_queues();
        }
        drop(registry);
        self.live_receivers.fetch_add(1, Ordering::AcqRel);
        self.publications.notify_change();
        (id, local)
    }

    /// Announce that this receiver is about to move work or retire a lane.
    /// Dropping the guard wakes receivers that wait for the outcome.
    #[inline]
    fn begin_publication(&self) -> Publication<'_> {
        self.publications.begin(&self.data_waiters)
    }

    fn unregister_receiver(&self, id: usize) {
        let mut registry = lock(&self.registry);
        registry.unregister_receiver(id);
        #[cfg(not(all(feature = "loom", loom)))]
        self.work_queues
            .store(std::sync::Arc::new(registry.clone_work_queues()));
        #[cfg(all(feature = "loom", loom))]
        {
            *lock(&self.work_queues) = registry.clone_work_queues();
        }
        drop(registry);
        self.publications.notify_change();
    }

    fn ready_snapshot(&self) -> (std::sync::Arc<ReadyTopology<T, P>>, usize) {
        loop {
            let generation = self.ready_generation.load(Ordering::Acquire);
            let ready = self.ready.load_full();
            if generation == self.ready_generation.load(Ordering::Acquire) {
                return (ready, generation);
            }
        }
    }

    #[inline]
    fn mark_ready(&self, signal: &LaneSignal) -> bool {
        signal.mark()
    }

    fn activate_page(&self, page_id: usize) -> Option<LaneToken<T, P>> {
        lock(&self.registry).take_ready_lane(page_id)
    }

    fn finish_empty_lane(&self, mut lane: LaneToken<T, P>) -> FinishLane<T, P> {
        let mut registry = lock(&self.registry);
        lane.signal.finish_drain();
        lane.cached_available = lane.consumer.prefetch();

        if lane.cached_available != 0 {
            let _ = lane.signal.claim_after_empty();
            return FinishLane::Ready(lane);
        }

        if lane.consumer.is_disconnected() {
            registry.retire_lane(lane.key);
            self.registered_lanes.fetch_sub(1, Ordering::AcqRel);
            drop(registry);
            drop(lane);
            FinishLane::Retired
        } else {
            registry.install_lane(lane);
            FinishLane::Parked
        }
    }

    fn close_all_receivers(&self) {
        self.receiver_alive.store(false, Ordering::Release);

        let idle = {
            let mut registry = lock(&self.registry);
            registry.take_all_lanes()
        };
        // Closing a lane and emptying the orphaned work drop payloads.
        let mut panic = crate::ring::FirstPanic::default();
        for lane in idle {
            panic.run(|| close_lane(lane));
        }
        let ready = self.ready.load();
        for page in &ready.pages {
            while let Some(lane) = page.pop_direct() {
                panic.run(|| close_lane(lane));
            }
        }
        while let Some(value) = self.orphaned_work.pop() {
            panic.run(|| drop(value));
        }
        self.data_waiters.notify_all();
        panic.resume();
    }
}

/// Receivers park on the channel data cell.
impl<T, P: Teardown> WaitSource for Shared<T, P> {
    type Registration<'a>
        = MultiWaitRegistration<'a>
    where
        Self: 'a;

    fn register(&self) -> MultiWaitRegistration<'_> {
        self.data_waiters.prepare()
    }
}

impl<T, P: Teardown> fmt::Debug for Shared<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared")
            .field(
                "registered_lanes",
                &self.registered_lanes.load(Ordering::Relaxed),
            )
            .field("live_senders", &self.live_senders.load(Ordering::Relaxed))
            .field(
                "live_receivers",
                &self.live_receivers.load(Ordering::Relaxed),
            )
            .field(
                "receiver_alive",
                &self.receiver_alive.load(Ordering::Relaxed),
            )
            .field("capacity_per_sender", &self.capacity_per_sender)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LaneKey {
    slot: usize,
    generation: usize,
}

struct Slot<T, P: Teardown> {
    generation: usize,
    lane: Option<LaneToken<T, P>>,
}

struct LanePage<T, P: Teardown> {
    ready: Arc<ReadyPage>,
    work_group: Arc<ReadyGroup>,
    work_bit: u64,
    lanes: ConcurrentQueue<LaneToken<T, P>>,
}

impl<T, P: Teardown> LanePage<T, P> {
    fn new(ready: Arc<ReadyPage>, work_group: Arc<ReadyGroup>) -> Self {
        let work_bit = 1u64 << (ready.id() % PAGES_PER_GROUP);
        Self {
            ready,
            work_group,
            work_bit,
            lanes: ConcurrentQueue::bounded(LANES_PER_PAGE),
        }
    }

    #[inline]
    fn push(&self, lane: LaneToken<T, P>) {
        self.lanes
            .push(lane)
            .unwrap_or_else(|_| unreachable!("one ready token exists per lane"));
        self.work_group.mark(self.work_bit);
    }

    /// Pop after claiming the page's summary bit.
    ///
    /// Re-publish before the pop so another receiver can claim a different
    /// queued lane without waiting for this receiver to finish its pop.
    #[inline]
    fn pop_after_claim(&self) -> Option<LaneToken<T, P>> {
        if !self.lanes.is_empty() {
            self.work_group.mark(self.work_bit);
        }
        self.lanes.pop().ok()
    }

    #[inline]
    fn pop_direct(&self) -> Option<LaneToken<T, P>> {
        self.lanes.pop().ok()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }
}

struct ReadyTopology<T, P: Teardown> {
    ready_groups: Vec<Arc<ReadyGroup>>,
    work_groups: Vec<Arc<ReadyGroup>>,
    pages: Vec<Arc<LanePage<T, P>>>,
}

struct Registry<T, P: Teardown> {
    slots: Vec<Slot<T, P>>,
    free: Vec<LaneKey>,
    groups: Vec<Arc<ReadyGroup>>,
    work_groups: Vec<Arc<ReadyGroup>>,
    pages: Vec<Arc<LanePage<T, P>>>,
    work_queues: Vec<Option<WorkQueue<T>>>,
    free_receivers: Vec<usize>,
}

impl<T, P: Teardown> Registry<T, P> {
    fn new(
        group: Arc<ReadyGroup>,
        work_group: Arc<ReadyGroup>,
        page: Arc<LanePage<T, P>>,
        work_queue: WorkQueue<T>,
    ) -> Self {
        Self {
            slots: vec![Slot {
                generation: 0,
                lane: None,
            }],
            free: Vec::new(),
            groups: vec![group],
            work_groups: vec![work_group],
            pages: vec![page],
            work_queues: vec![Some(work_queue)],
            free_receivers: Vec::new(),
        }
    }

    fn register_receiver(&mut self, work_queue: WorkQueue<T>) -> usize {
        if let Some(id) = self.free_receivers.pop() {
            debug_assert!(self.work_queues[id].is_none());
            self.work_queues[id] = Some(work_queue);
            id
        } else {
            let id = self.work_queues.len();
            self.work_queues.push(Some(work_queue));
            id
        }
    }

    fn unregister_receiver(&mut self, id: usize) {
        if self.work_queues[id].take().is_some() {
            self.free_receivers.push(id);
        }
    }

    fn clone_work_queues(&self) -> Vec<(usize, WorkQueue<T>)> {
        self.work_queues
            .iter()
            .enumerate()
            .filter_map(|(id, queue)| queue.clone().map(|queue| (id, queue)))
            .collect()
    }

    fn allocate_lane(&mut self) -> (LaneKey, Arc<ReadyPage>, bool) {
        let key = self.free.pop().unwrap_or_else(|| {
            let key = LaneKey {
                slot: self.slots.len(),
                generation: 0,
            };
            self.slots.push(Slot {
                generation: 0,
                lane: None,
            });
            key
        });
        let page_id = key.slot / LANES_PER_PAGE;
        let old_page_count = self.pages.len();
        while self.pages.len() <= page_id {
            let id = self.pages.len();
            let group_id = id / PAGES_PER_GROUP;
            while self.groups.len() <= group_id {
                self.groups
                    .push(Arc::new(ReadyGroup::new(self.groups.len())));
                self.work_groups
                    .push(Arc::new(ReadyGroup::new(self.work_groups.len())));
            }
            let ready = Arc::new(ReadyPage::new(id, self.groups[group_id].clone()));
            self.pages.push(Arc::new(LanePage::new(
                ready,
                self.work_groups[group_id].clone(),
            )));
        }
        (
            key,
            self.pages[page_id].ready.clone(),
            self.pages.len() != old_page_count,
        )
    }

    fn install_lane(&mut self, lane: LaneToken<T, P>) {
        let slot = &mut self.slots[lane.key.slot];
        debug_assert_eq!(slot.generation, lane.key.generation);
        debug_assert!(slot.lane.is_none());
        slot.lane = Some(lane);
    }

    fn take_ready_lane(&mut self, page_id: usize) -> Option<LaneToken<T, P>> {
        let page = self.pages.get(page_id)?;
        let mut selected = None;
        let mut bits = page.ready.take();
        while bits != 0 {
            let bit = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            let slot_index = page_id * LANES_PER_PAGE + bit;
            let Some(slot) = self.slots.get_mut(slot_index) else {
                continue;
            };
            let Some(lane) = slot.lane.take() else {
                continue;
            };
            if lane.signal.is_pending() {
                if selected.is_none() {
                    selected = Some(lane);
                } else {
                    page.push(lane);
                }
            } else {
                slot.lane = Some(lane);
            }
        }
        selected
    }

    fn clone_ready_topology(&self) -> ReadyTopology<T, P> {
        ReadyTopology {
            ready_groups: self.groups.clone(),
            work_groups: self.work_groups.clone(),
            pages: self.pages.clone(),
        }
    }

    fn retire_lane(&mut self, key: LaneKey) {
        let slot = &mut self.slots[key.slot];
        debug_assert_eq!(slot.generation, key.generation);
        debug_assert!(slot.lane.is_none());
        slot.generation = key.generation.wrapping_add(1);
        self.free.push(LaneKey {
            slot: key.slot,
            generation: slot.generation,
        });
    }

    fn take_all_lanes(&mut self) -> Vec<LaneToken<T, P>> {
        self.slots
            .iter_mut()
            .filter_map(|slot| slot.lane.take())
            .collect()
    }
}
