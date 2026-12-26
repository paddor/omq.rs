//! Fallback data lanes. A socket clone registers one producer per destination.
//! Reservations serialize that producer through publication; other clones
//! cannot take its capacity. Closing admission still drains accepted values.
//!
//! Once [`MAX_LANES`] clones have a lane at a destination, all further ones
//! share one more lane there, with one capacity between them.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Poll, Wake, Waker};

use arc_swap::ArcSwap;
use fanring::{mpsc, teardown::Coordinated};
use rustc_hash::FxHashMap;
use tokio::sync::mpsc as legacy;

use super::PeerDriverData;
use super::signal::StateSignal;

/// At most this many clones have a lane of their own per destination. The lane
/// of a dropped clone counts until the receiver has found it empty.
const MAX_LANES: usize = 64;
const CLOSED: usize = 1 << (usize::BITS - 1);
static NEXT_ID: AtomicU64 = AtomicU64::new(0);
type ReserveError = legacy::error::TrySendError<()>;

#[derive(Debug)]
struct Shared {
    admitted: AtomicUsize,
    drained: futures::task::AtomicWaker,
    /// Freed capacity in any lane, or a close.
    space: Arc<StateSignal>,
    close_progress: std::sync::OnceLock<Arc<StateSignal>>,
    #[cfg(feature = "dart")]
    native_progress: std::sync::OnceLock<Arc<StateSignal>>,
    #[cfg(feature = "dart")]
    endpoint: std::sync::OnceLock<Arc<super::signal::DataSignal>>,
}

impl Shared {
    /// Admission closed. Accepted values may still be queued.
    #[inline]
    fn is_closed(&self) -> bool {
        self.admitted.load(Ordering::Acquire) & CLOSED != 0
    }

    /// No admitted value is reserved, queued, or awaiting release.
    #[inline]
    fn is_idle(&self) -> bool {
        self.admitted.load(Ordering::Acquire) & !CLOSED == 0
    }

    /// Closed, and every admitted value was released.
    #[inline]
    fn is_drained(&self) -> bool {
        self.admitted.load(Ordering::Acquire) == CLOSED
    }

    fn notify_close_progress(&self) {
        if let Some(signal) = self.close_progress.get() {
            signal.notify_changed();
        }
    }

    #[cfg(feature = "dart")]
    fn notify_native_progress(&self) {
        if let Some(signal) = self.native_progress.get() {
            signal.notify_changed();
        }
    }
}

#[derive(Debug)]
pub(crate) struct Template {
    id: u64,
    /// Sends nothing itself, so its own lane has one slot.
    registrar: Mutex<mpsc::Sender<Queued, Coordinated>>,
    /// All lanes, so that a dropped receiver can free their queues. The clones
    /// keep the lanes until they bind to a new peer.
    lanes: Mutex<Vec<Weak<Lane>>>,
    /// Shared by the clones beyond [`MAX_LANES`]. It refers back to this
    /// template, so the receiver's close has to take it out.
    overflow: Mutex<Option<Arc<Lane>>>,
    shared: Arc<Shared>,
    capacity: usize,
    #[cfg(feature = "dart")]
    dart: Option<omq_proto::SocketType>,
}

#[derive(Debug)]
pub(crate) struct Lane {
    template: Arc<Template>,
    /// `None` in a lane bound after the receiver closed, and in all once the
    /// receiver is gone.
    producer: Mutex<Option<Producer>>,
    queued: AtomicUsize,
    wake: Arc<SpaceWake>,
}

#[derive(Debug)]
pub(crate) struct Producer {
    sender: mpsc::Sender<Queued, Coordinated>,
    waker: Waker,
}

#[derive(Debug)]
struct SpaceWake {
    signal: Arc<StateSignal>,
    waiting: AtomicBool,
    #[cfg(feature = "dart")]
    shared: Weak<Shared>,
}

impl Wake for SpaceWake {
    fn wake(self: Arc<Self>) {
        self.waiting.store(false, Ordering::Release);
        self.signal.notify_changed();

        #[cfg(feature = "dart")]
        if let Some(shared) = self.shared.upgrade() {
            shared.notify_native_progress();
        }
    }
}

#[derive(Debug, Default)]
struct Cache {
    table: ArcSwap<FxHashMap<u64, Sender>>,
    update: Mutex<()>,
}

#[derive(Debug, Default)]
pub(crate) struct SenderLanes(Arc<Cache>);

impl Clone for SenderLanes {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl SenderLanes {
    pub(crate) fn clone_shared(&self) -> Self {
        Self(self.0.clone())
    }

    pub(crate) fn bind(&self, sender: &Sender) -> Sender {
        let Sender::Template(template) = sender else {
            return sender.clone();
        };

        if let Some(sender) = self.0.table.load().get(&template.id) {
            return sender.clone();
        }

        // Concurrent calls through one clone must publish the same lane.
        let _update = self.0.update.lock().expect("data cache poisoned");
        if let Some(sender) = self.0.table.load().get(&template.id) {
            return sender.clone();
        }

        let sender = Sender::Lane(template.bind_lane());
        let mut next = (**self.0.table.load()).clone();
        next.retain(|_, sender| !sender.is_closed());
        next.insert(template.id, sender.clone());
        self.0.table.store(Arc::new(next));

        sender
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Sender {
    Template(Arc<Template>),
    Lane(Arc<Lane>),
    Legacy(legacy::Sender<PeerDriverData>),
}

#[derive(Debug)]
pub(crate) enum Receiver {
    Owned {
        receiver: mpsc::Receiver<Queued, Coordinated>,
        template: Arc<Template>,
    },
    Legacy(legacy::Receiver<PeerDriverData>),
}

#[derive(Debug)]
pub(crate) struct Admission {
    lane: Arc<Lane>,
    count: usize,
}

impl Admission {
    // Only consumed/acknowledged messages enter this batch. Unsent permits
    // keep their own credits, including during cancellation and close.
    // Returns whether a replaced admission's lane was full.
    fn accumulate(pending: &mut Option<Self>, mut admission: Self) -> bool {
        if let Some(current) = pending
            && Arc::ptr_eq(&current.lane, &admission.lane)
        {
            current.count += admission.count;
            admission.count = 0;
            false
        } else {
            pending
                .replace(admission)
                .is_some_and(|mut previous| previous.release())
        }
    }

    /// Return the credits to the lane. Whether the lane was full.
    fn release(&mut self) -> bool {
        let count = std::mem::take(&mut self.count);
        if count == 0 {
            return false;
        }

        let full =
            self.lane.queued.fetch_sub(count, Ordering::AcqRel) == self.lane.template.capacity;

        if full {
            self.lane.template.shared.space.notify_changed();
            #[cfg(feature = "dart")]
            self.lane.template.shared.notify_native_progress();
        }

        let remaining = self
            .lane
            .template
            .shared
            .admitted
            .fetch_sub(count, Ordering::AcqRel);

        if remaining & !CLOSED == count {
            self.lane.template.shared.notify_close_progress();
        }

        if remaining == (CLOSED | count) {
            self.lane.template.shared.drained.wake();
        }

        full
    }

    #[cfg(feature = "dart")]
    pub(crate) fn release_batch(admissions: impl Iterator<Item = Self>) {
        let mut pending = None;
        for admission in admissions {
            Self::accumulate(&mut pending, admission);
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.release();
    }
}

/// Returns consumed lane credits at batch boundaries, including on error.
#[derive(Debug)]
pub(crate) struct Batch<'a> {
    receiver: &'a mut Receiver,
    admission: Option<Admission>,
    /// A consumed message came from a full lane.
    freed_full: bool,
}

impl Batch<'_> {
    pub(crate) fn try_recv(&mut self) -> Result<PeerDriverData, legacy::error::TryRecvError> {
        let (data, admission) = self.receiver.try_recv_admitted()?;
        if let Some(admission) = admission {
            self.freed_full |= Admission::accumulate(&mut self.admission, admission);
        }

        Ok(data)
    }

    /// Return the consumed credits. Whether that freed space in a full lane.
    pub(crate) fn finish(mut self) -> bool {
        self.release_admission()
    }

    fn release_admission(&mut self) -> bool {
        if let Some(mut admission) = self.admission.take() {
            self.freed_full |= admission.release();
        }

        self.freed_full
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.release_admission();
        self.receiver.release_consumed();
    }
}

#[derive(Debug)]
pub(crate) struct Queued {
    data: PeerDriverData,
    admission: Admission,
}

pub(crate) enum Permit<'a> {
    Owned {
        producer: MutexGuard<'a, Option<Producer>>,
        admission: Admission,
    },
    Legacy(legacy::Permit<'a, PeerDriverData>),
}

/// Owned capacity for a native publication. Queue admission remains counted
/// while the producer mutex is released, including across graceful close.
#[cfg(feature = "dart")]
#[derive(Debug)]
pub(crate) struct OwnedPermit(Admission);

#[cfg(feature = "dart")]
impl OwnedPermit {
    pub(crate) fn send(self, data: PeerDriverData) {
        let lane = self.0.lane.clone();
        let producer = lane.producer.lock().expect("data producer poisoned");
        let queued = Queued {
            data,
            admission: self.0,
        };
        publish(producer, queued, lane.template.shared.endpoint.get());
    }
}

impl Permit<'_> {
    pub(crate) fn send(self, data: PeerDriverData) {
        match self {
            Self::Legacy(permit) => permit.send(data),
            Self::Owned {
                producer,
                admission,
            } => {
                #[cfg(feature = "dart")]
                let endpoint = admission.lane.template.shared.endpoint.get().cloned();
                publish(
                    producer,
                    Queued { data, admission },
                    #[cfg(feature = "dart")]
                    endpoint.as_ref(),
                );
            }
        }
    }
}

/// Push a reserved value into its lane and wake a DART endpoint.
#[inline]
fn publish(
    mut producer: MutexGuard<'_, Option<Producer>>,
    queued: Queued,
    #[cfg(feature = "dart")] endpoint: Option<&Arc<super::signal::DataSignal>>,
) {
    let result = match producer.as_mut() {
        Some(producer) => producer.sender.try_send(queued),
        None => Err(mpsc::TrySendError::Disconnected(queued)),
    };

    #[cfg(feature = "dart")]
    if let Some(signal) = endpoint {
        signal.mark();
    }

    // Payload destruction can enter a binding's buffer owner.
    // Release the producer lock before dropping a disconnected send.
    drop(producer);

    match result {
        Ok(()) | Err(mpsc::TrySendError::Disconnected(_)) => {}
        Err(mpsc::TrySendError::Full(_)) => unreachable!("reserved data lane"),
    }
}

pub(crate) fn channel(capacity: usize) -> (Sender, Receiver) {
    channel_inner(
        capacity.clamp(1, 64),
        #[cfg(feature = "dart")]
        None,
    )
}

/// An inbox that queues a peer's whole send HWM. Each lane starts with up to
/// 1024 slots, so give one only to a peer that uses it.
pub(crate) fn hwm_channel(capacity: usize) -> (Sender, Receiver) {
    channel_inner(
        capacity,
        #[cfg(feature = "dart")]
        None,
    )
}

#[cfg(feature = "dart")]
pub(crate) fn dart_channel(
    capacity: usize,
    socket_type: omq_proto::SocketType,
) -> (Sender, Receiver) {
    // DART retains admissions until acknowledgment, including after dequeue.
    // Its full outbound HWM must cover both queued and in-flight messages.
    channel_inner(capacity, Some(socket_type))
}

fn channel_inner(
    capacity: usize,
    #[cfg(feature = "dart")] dart: Option<omq_proto::SocketType>,
) -> (Sender, Receiver) {
    let capacity = capacity.max(1);
    let (registrar, receiver) = mpsc::channel_with_policy(1);

    let template = Arc::new(Template {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        registrar: Mutex::new(registrar),
        lanes: Mutex::new(Vec::new()),
        overflow: Mutex::new(None),
        shared: Arc::new(Shared {
            admitted: AtomicUsize::new(0),
            drained: futures::task::AtomicWaker::new(),
            space: Arc::new(StateSignal::new()),
            close_progress: std::sync::OnceLock::new(),
            #[cfg(feature = "dart")]
            native_progress: std::sync::OnceLock::new(),
            #[cfg(feature = "dart")]
            endpoint: std::sync::OnceLock::new(),
        }),
        capacity,
        #[cfg(feature = "dart")]
        dart,
    });

    (
        Sender::Template(template.clone()),
        Receiver::Owned { receiver, template },
    )
}

impl Template {
    /// The lane of a further clone: its own, or the shared one once
    /// [`MAX_LANES`] others have theirs.
    fn bind_lane(self: &Arc<Self>) -> Arc<Lane> {
        // The registrar holds one lane itself.
        match self.register(MAX_LANES + 1) {
            Ok(producer) => self.lane(Some(producer)),
            Err(mpsc::TryRegisterBoundedError::AtCapacity) => self.overflow_lane(),
            Err(mpsc::TryRegisterBoundedError::Disconnected) => self.lane(None),
        }
    }

    fn overflow_lane(self: &Arc<Self>) -> Arc<Lane> {
        let mut overflow = self.overflow.lock().expect("data overflow poisoned");
        if let Some(lane) = overflow.as_ref() {
            return lane.clone();
        }

        // A close takes the lane out after it closed admission. Leaving one
        // here later would keep the template alive for ever.
        if self.shared.is_closed() {
            return self.lane(None);
        }

        let lane = self.lane(self.register(MAX_LANES + 2).ok());
        *overflow = Some(lane.clone());
        lane
    }

    fn register(
        &self,
        max_lanes: usize,
    ) -> Result<mpsc::Sender<Queued, Coordinated>, mpsc::TryRegisterBoundedError> {
        let registrar = self.registrar.lock().expect("data registrar poisoned");
        // Nobody registers lanes elsewhere, so the count cannot grow here.
        if registrar.registered_lanes() >= max_lanes {
            return Err(mpsc::TryRegisterBoundedError::AtCapacity);
        }

        registrar
            .try_register_with_capacity(self.capacity)
            .map_err(|_| mpsc::TryRegisterBoundedError::Disconnected)
    }

    fn lane(self: &Arc<Self>, sender: Option<mpsc::Sender<Queued, Coordinated>>) -> Arc<Lane> {
        let wake = Arc::new(SpaceWake {
            signal: self.shared.space.clone(),
            waiting: AtomicBool::new(false),
            #[cfg(feature = "dart")]
            shared: Arc::downgrade(&self.shared),
        });

        let lane = Arc::new(Lane {
            template: self.clone(),
            producer: Mutex::new(sender.map(|sender| Producer {
                sender,
                waker: Waker::from(wake.clone()),
            })),
            queued: AtomicUsize::new(0),
            wake,
        });

        let mut lanes = self.lanes.lock().expect("data lanes poisoned");
        lanes.retain(|lane| lane.strong_count() > 0);
        lanes.push(Arc::downgrade(&lane));
        drop(lanes);

        lane
    }
}

impl Lane {
    fn ready(&self, producer: &mut Option<Producer>) -> Result<bool, ReserveError> {
        let Some(producer) = producer
            .as_mut()
            .filter(|_| !self.template.shared.is_closed())
        else {
            return Err(ReserveError::Closed(()));
        };

        let ready = super::producer_ready::ready(
            &mut producer.sender,
            &self.wake.waiting,
            &producer.waker,
            || {
                self.template.shared.space.notify_changed();
                #[cfg(feature = "dart")]
                self.template.shared.notify_native_progress();
            },
        )
        .map_err(|()| ReserveError::Closed(()))?;

        Ok(ready && self.queued.load(Ordering::Acquire) < self.template.capacity)
    }
}

impl Sender {
    /// The owned lane template; `None` for a legacy channel.
    fn template(&self) -> Option<&Arc<Template>> {
        match self {
            Self::Template(template) => Some(template),
            Self::Lane(lane) => Some(&lane.template),
            Self::Legacy(_) => None,
        }
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        let Some(template) = self.template() else {
            return;
        };

        let existing = template
            .shared
            .close_progress
            .get_or_init(|| progress.clone());
        debug_assert!(Arc::ptr_eq(existing, progress));
    }

    #[cfg(feature = "dart")]
    pub(crate) fn observe_native_progress(&self, signal: &Arc<StateSignal>) {
        let template = self
            .template()
            .expect("native fanout uses owned data lanes");
        let existing = template
            .shared
            .native_progress
            .get_or_init(|| signal.clone());
        debug_assert!(Arc::ptr_eq(existing, signal));
    }

    #[cfg(feature = "dart")]
    pub(crate) fn is_native_dart(&self) -> bool {
        self.template()
            .is_some_and(|template| template.dart.is_some())
    }

    #[cfg(feature = "dart")]
    pub(crate) fn validate_dart(
        &self,
        message: &omq_proto::Message,
        identity_prefix: bool,
    ) -> omq_proto::Result<()> {
        if let Some(kind) = self.template().and_then(|template| template.dart) {
            omq_proto::dart::validate_message(kind, message, identity_prefix)?;
        }

        Ok(())
    }

    #[cfg(feature = "dart")]
    pub(crate) fn try_reserve_owned(&self) -> Result<OwnedPermit, ReserveError> {
        match self.try_reserve()? {
            Permit::Owned {
                producer,
                admission,
            } => {
                drop(producer);
                Ok(OwnedPermit(admission))
            }
            Permit::Legacy(_) => unreachable!("native DART uses owned data lanes"),
        }
    }

    pub(crate) fn try_reserve(&self) -> Result<Permit<'_>, ReserveError> {
        match self {
            Self::Legacy(sender) => sender.try_reserve().map(Permit::Legacy),
            Self::Template(_) => panic!("bind data producer to socket clone before sending"),
            Self::Lane(lane) => {
                let mut producer = lane.producer.lock().expect("data producer poisoned");
                if !lane.ready(&mut producer)? {
                    return Err(ReserveError::Full(()));
                }

                // Linearize admission against graceful close. Reservations
                // count as accepted work until committed or dropped.
                #[allow(deprecated)] // fetch_update is supported by MSRV 1.92.
                let accepted = lane.template.shared.admitted.fetch_update(
                    Ordering::AcqRel,
                    Ordering::Acquire,
                    |n| (n & CLOSED == 0).then_some(n + 1),
                );

                if accepted.is_err() {
                    return Err(ReserveError::Closed(()));
                }

                lane.queued.fetch_add(1, Ordering::AcqRel);
                Ok(Permit::Owned {
                    producer,
                    admission: Admission {
                        lane: lane.clone(),
                        count: 1,
                    },
                })
            }
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::Legacy(sender) => sender.is_closed(),
            Self::Template(template) => template.shared.is_closed(),
            Self::Lane(lane) => lane.template.shared.is_closed(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Legacy(sender) => sender.capacity() == sender.max_capacity(),
            Self::Template(template) => template.shared.is_idle(),
            Self::Lane(lane) => lane.template.shared.is_idle(),
        }
    }

    pub(crate) fn send_ready(&self) -> bool {
        match self {
            Self::Legacy(sender) => sender.is_closed() || sender.capacity() > 0,
            Self::Template(_) => self.is_closed(),
            Self::Lane(lane) => {
                lane.ready(&mut lane.producer.lock().expect("data producer poisoned"))
                    .is_ok_and(|ready| ready)
                    || self.is_closed()
            }
        }
    }

    /// Signals freed capacity and a close; `None` for a legacy channel.
    pub(crate) fn space(&self) -> Option<Arc<StateSignal>> {
        self.template()
            .map(|template| template.shared.space.clone())
    }

    pub(crate) async fn wait_capacity(&self) {
        if let Self::Legacy(sender) = self {
            drop(sender.reserve().await);
            return;
        }

        let space = self.space().expect("owned data signal");
        loop {
            let seen = space.generation();
            if self.send_ready() {
                return;
            }

            space.changed_after(seen).await;
        }
    }

    pub(crate) fn try_send(
        &self,
        data: PeerDriverData,
    ) -> Result<(), legacy::error::TrySendError<PeerDriverData>> {
        match self.try_reserve() {
            Ok(permit) => {
                permit.send(data);
                Ok(())
            }
            Err(ReserveError::Full(())) => Err(legacy::error::TrySendError::Full(data)),
            Err(ReserveError::Closed(())) => Err(legacy::error::TrySendError::Closed(data)),
        }
    }

    #[cfg(test)]
    pub(crate) async fn send(
        &self,
        mut data: PeerDriverData,
    ) -> Result<(), legacy::error::SendError<PeerDriverData>> {
        loop {
            match self.try_send(data) {
                Ok(()) => return Ok(()),
                Err(legacy::error::TrySendError::Full(returned)) => data = returned,
                Err(legacy::error::TrySendError::Closed(returned)) => {
                    return Err(legacy::error::SendError(returned));
                }
            }

            self.wait_capacity().await;
        }
    }
}

impl Receiver {
    #[cfg(feature = "dart")]
    pub(crate) fn dart_forward_to(&self, signal: Arc<super::signal::DataSignal>) {
        if let Self::Owned { template, .. } = self {
            let _ = template.shared.endpoint.set(signal);
        }
    }

    #[cfg(feature = "dart")]
    pub(crate) fn dart_try_recv(&mut self) -> Option<(PeerDriverData, Option<Admission>)> {
        self.try_recv_admitted().ok()
    }

    pub(crate) fn close(&mut self) {
        match self {
            Self::Legacy(receiver) => receiver.close(),
            Self::Owned { template, .. } => {
                template.shared.admitted.fetch_or(CLOSED, Ordering::AcqRel);
                // Dropped after the lock is released.
                let overflow = template
                    .overflow
                    .lock()
                    .expect("data overflow poisoned")
                    .take();
                drop(overflow);
                template.shared.space.notify_changed();
                #[cfg(feature = "dart")]
                template.shared.notify_native_progress();
                template.shared.drained.wake();
            }
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Legacy(receiver) => receiver.is_empty(),
            Self::Owned { template, .. } => template.shared.is_idle(),
        }
    }

    pub(crate) fn try_recv(&mut self) -> Result<PeerDriverData, legacy::error::TryRecvError> {
        self.try_recv_admitted().map(|(data, _)| data)
    }

    fn try_recv_admitted(
        &mut self,
    ) -> Result<(PeerDriverData, Option<Admission>), legacy::error::TryRecvError> {
        match self {
            Self::Legacy(receiver) => receiver.try_recv().map(|data| (data, None)),
            Self::Owned { receiver, template } => receiver
                .try_recv()
                .map(|queued| (queued.data, Some(queued.admission)))
                .map_err(|_| {
                    if template.shared.is_drained() {
                        legacy::error::TryRecvError::Disconnected
                    } else {
                        legacy::error::TryRecvError::Empty
                    }
                }),
        }
    }

    pub(crate) fn batch(&mut self) -> Batch<'_> {
        Batch {
            receiver: self,
            admission: None,
            freed_full: false,
        }
    }

    pub(crate) async fn recv(&mut self) -> Option<PeerDriverData> {
        futures::future::poll_fn(|cx| match self {
            Self::Legacy(receiver) => receiver.poll_recv(cx),
            Self::Owned { receiver, template } => {
                template.shared.drained.register(cx.waker());
                if template.shared.is_drained() {
                    return Poll::Ready(None);
                }

                receiver
                    .poll_recv(cx)
                    .map(|result| result.ok().map(|queued| queued.data))
            }
        })
        .await
    }

    pub(crate) fn release_consumed(&mut self) {
        if let Self::Owned { receiver, .. } = self {
            receiver.release_consumed();
        }
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.close();
        let Self::Owned { template, .. } = self else {
            return;
        };

        let lanes = std::mem::take(&mut *template.lanes.lock().expect("data lanes poisoned"));
        for lane in lanes.iter().filter_map(Weak::upgrade) {
            // Never wait for a send. One that is under way keeps its queue until
            // the clone binds again.
            let producer = lane.producer.try_lock().ok();
            drop(producer.and_then(|mut producer| producer.take()));
        }
    }
}

impl From<legacy::Sender<PeerDriverData>> for Sender {
    fn from(sender: legacy::Sender<PeerDriverData>) -> Self {
        Self::Legacy(sender)
    }
}

#[cfg(test)]
mod tests;
