//! The shared receive pipe and the receive-side conflate slots.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use omq_proto::error::{Error, Result};
use omq_proto::message::Message;

use super::BlockingRecvWaker;
use super::latest::{Lane, LatestMessage, Waiting};
use crate::engine::Refused;
use crate::engine::drop_later::discard;
use crate::engine::signal::{DataSignal, StateSignal};

/// How long a closed socket keeps what it has received while no other handle
/// receives, or while nobody can and the peer takes no output.
pub(crate) const ABANDONED_AFTER: Duration = Duration::from_secs(10);

/// Receive-side conflate storage. Each peer overwrites its own message; the
/// socket recv path observes only the latest unread one of each.
pub(crate) struct ConflateRecvSlot {
    waiting: Mutex<Waiting>,
    notify: Arc<DataSignal>,
    closed: AtomicBool,
    blocking_waker: Arc<BlockingRecvWaker>,
    /// Wakes a binding that takes the messages itself.
    external: OnceLock<Arc<dyn Fn() + Send + Sync>>,
}

impl std::fmt::Debug for ConflateRecvSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConflateRecvSlot")
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ConflateRecvSlot {
    pub(crate) fn new(
        notify: Arc<DataSignal>,
        blocking_waker: Arc<BlockingRecvWaker>,
    ) -> Arc<Self> {
        Arc::new(Self {
            waiting: Mutex::default(),
            notify,
            closed: AtomicBool::new(false),
            blocking_waker,
            external: OnceLock::new(),
        })
    }

    pub(crate) fn send_latest(&self, lane: Lane, latest: LatestMessage) -> bool {
        if self.closed.load(Ordering::Acquire) {
            discard(latest.message);
            return false;
        }

        let replaced = self.waiting.lock().unwrap().put(lane, latest);
        self.notify.mark();
        self.blocking_waker.wake_after_fence();
        match (replaced, self.external.get()) {
            // An inproc sender still holds its locks here.
            (Some(replaced), _) => discard(replaced.message),
            (None, Some(signal)) => signal(),
            (None, None) => {}
        }

        true
    }

    /// Call `signal` once a message waits where none of its peer did.
    pub(super) fn signal_external(&self, signal: Arc<dyn Fn() + Send + Sync>) {
        let _ = self.external.set(signal);
    }

    pub(super) fn take(&self) -> Option<LatestMessage> {
        self.waiting.lock().unwrap().take()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.lock().unwrap().is_empty()
    }

    /// See [`Waiting::departed`].
    pub(crate) fn departed(&self, is_connected: impl Fn(u64) -> bool) -> usize {
        self.waiting.lock().unwrap().departed(is_connected)
    }

    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let unread = std::mem::take(&mut *self.waiting.lock().unwrap());
        drop(unread);
        self.notify.wake_all();
        self.blocking_waker.wake();
    }
}

/// Shared recv pipe. Replaces `async_channel` for the socket recv path.
///
/// Producers (actor, connection drivers) hold `Arc<SharedRecvPipe>` and
/// call [`send`](Self::send). The single consumer
/// ([`SpscAwareRecv`]) owns the `yring::Consumer` and drains it.
///
/// Zero heap allocations on both sides. The yring is pre-allocated at
/// construction. Data and space wakeups go through stateful signals.
pub(crate) struct SharedRecvPipe {
    producer: Mutex<yring::Producer<Message>>,
    notify: Arc<DataSignal>,
    space: Arc<StateSignal>,
    notes: Arc<ReceiveNotes>,
    closed: AtomicBool,
    abandoned: AtomicBool,
    lingers_forever: AtomicBool,
    blocking_waker: Arc<BlockingRecvWaker>,
}

impl std::fmt::Debug for SharedRecvPipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedRecvPipe")
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl SharedRecvPipe {
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Wait until the pipe closes.
    pub(crate) async fn closed(&self) {
        while !self.is_closed() {
            self.space.wait_until(|| self.is_closed()).await;
        }
    }

    /// The socket drops what it has received, and takes no more. This comes
    /// before the close, or when a connection of a closed socket finds that it
    /// has to.
    pub(crate) fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.space.notify_changed();
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Acquire)
    }

    /// The socket closes without a linger deadline. This comes before the
    /// close, too.
    pub(crate) fn linger_forever(&self) {
        self.lingers_forever.store(true, Ordering::Release);
    }

    pub(crate) fn lingers_forever(&self) -> bool {
        self.lingers_forever.load(Ordering::Acquire)
    }

    /// Wait until the socket has to drop its queues.
    pub(crate) async fn abandoned(&self) {
        while !self.is_abandoned() {
            self.space.wait_until(|| self.is_abandoned()).await;
        }
    }

    /// For the receiving end.
    pub(crate) fn notes(&self) -> Arc<ReceiveNotes> {
        self.notes.clone()
    }

    /// Whether the application has certainly never tried to receive.
    pub(crate) fn never_received(&self) -> bool {
        self.notes.0.load(Ordering::Acquire) == ReceiveNotes::FIRST
    }

    /// Changes with the first receive, if the receiving end notes that, with
    /// each one on a closed socket, when no handle is left to receive, and
    /// when the socket abandons its queues.
    pub(crate) fn uses(&self) -> u64 {
        self.space.generation()
    }

    /// Wait until [`Self::uses`] differs from `seen`.
    pub(crate) async fn used_after(&self, seen: u64) {
        self.space.changed_after(seen).await;
    }

    /// Try one prepared delivery without parking the socket actor.
    pub(crate) fn try_send(&self, msg: Message) -> core::result::Result<(), Refused> {
        let mut producer = self.producer.lock().unwrap();
        if self.is_closed() || producer.is_consumer_dropped() {
            return Err(Refused::Closed(Some(msg)));
        }

        producer.push(msg).map_err(Refused::Full)?;
        producer.flush();
        drop(producer);
        self.notify.mark();
        self.blocking_waker.wake_after_fence();

        Ok(())
    }

    /// Signal notified when the consumer releases slots or the pipe closes.
    pub(crate) fn space_signal(&self) -> Arc<StateSignal> {
        self.space.clone()
    }

    /// Whether a push can make progress now. A closed pipe reports `true`
    /// so a waiting producer retries and observes the closure.
    pub(crate) fn has_space(&self) -> bool {
        let mut producer = self.producer.lock().unwrap();
        self.is_closed() || producer.is_consumer_dropped() || !producer.is_full()
    }

    pub(crate) async fn space_ready(&self) {
        self.space
            .wait_until(|| {
                let mut producer = self.producer.lock().unwrap();
                self.is_closed() || producer.is_consumer_dropped() || !producer.is_full()
            })
            .await;
    }

    /// Blocking send. Waits for space if the ring is full.
    pub(crate) async fn send(&self, msg: Message) -> Result<()> {
        let mut item = msg;
        loop {
            let seen = self.space.generation();
            let space_changed = self.space.changed_after(seen);
            tokio::pin!(space_changed);

            {
                let mut prod = self.producer.lock().unwrap();
                if self.closed.load(Ordering::Acquire) || prod.is_consumer_dropped() {
                    return Err(Error::Closed);
                }

                match prod.push(item) {
                    Ok(()) => {
                        prod.flush();
                        drop(prod);
                        self.notify.mark();
                        self.blocking_waker.wake_after_fence();

                        return Ok(());
                    }
                    Err(returned) => {
                        item = returned;
                    }
                }
            }

            space_changed.await;
        }
    }

    /// Close the pipe. New sends return `Error::Closed`. Existing
    /// messages in the ring can still be drained by the consumer.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notes.0.store(ReceiveNotes::EACH, Ordering::Release);
        if let Ok(mut prod) = self.producer.lock() {
            prod.close();
        }

        self.notify.wake_all();
        self.space.notify_changed();
        self.blocking_waker.wake();
    }
}

impl Drop for SharedRecvPipe {
    fn drop(&mut self) {
        if !*self.closed.get_mut() {
            self.producer.get_mut().unwrap().close();
        }

        self.notify.wake_all();
        self.space.notify_changed();
        self.blocking_waker.wake();
    }
}

/// Which receives of the application the connections hear of, besides those
/// that free slots.
#[derive(Debug, Default)]
pub(crate) struct ReceiveNotes(AtomicU8);

impl ReceiveNotes {
    /// None: there was one, or the receiving end does not note them.
    const NONE: u8 = 0;
    const FIRST: u8 = 1;
    /// The socket is closed, and another handle may go on receiving.
    const EACH: u8 = 2;

    /// The receiving end calls [`Self::note`] for each receive from now on.
    pub(crate) fn start(&self) {
        self.0.store(Self::FIRST, Ordering::Release);
    }

    #[inline]
    pub(crate) fn note(&self, space: &StateSignal) {
        if self.0.load(Ordering::Relaxed) != Self::NONE {
            self.tell(space);
        }
    }

    #[cold]
    fn tell(&self, space: &StateSignal) {
        let order = Ordering::AcqRel;
        let _ = self
            .0
            .compare_exchange(Self::FIRST, Self::NONE, order, Ordering::Relaxed);
        space.notify_changed();
    }
}

/// Counts a socket handle that may receive.
#[derive(Clone, Debug)]
pub(crate) struct ReceiveHandle {
    counted: Option<Arc<()>>,
    /// Shared with the socket's receive pipe.
    space: Arc<StateSignal>,
}

impl ReceiveHandle {
    pub(crate) fn new(space: Arc<StateSignal>) -> Self {
        Self {
            counted: Some(Arc::new(())),
            space,
        }
    }

    /// Has a strong count for each handle that may receive.
    pub(crate) fn downgrade(&self) -> Weak<()> {
        self.counted
            .as_ref()
            .map(Arc::downgrade)
            .unwrap_or_default()
    }

    /// Receive no more. Drivers of a closed socket want to know when nobody
    /// is left. A handle that goes says nothing about the others.
    pub(crate) fn retire(&mut self) {
        if self.counted.take().and_then(Arc::into_inner).is_some() {
            self.space.notify_changed();
        }
    }
}

impl Drop for ReceiveHandle {
    fn drop(&mut self) {
        self.retire();
    }
}

/// Receiver-side ends of a [`recv_pipe`].
pub(crate) struct RecvPipeEnds {
    pub(crate) consumer: yring::Consumer<Message>,
    pub(crate) notify: Arc<DataSignal>,
    pub(crate) space: Arc<StateSignal>,
    /// From [`SharedRecvPipe::notes`].
    pub(crate) notes: Arc<ReceiveNotes>,
}

/// Create a recv pipe pair.
///
/// Returns `(producer_pipe, consumer, data_notify, space_notify)`.
/// The `data_notify` is fired by producers on push; the consumer
/// awaits it. `space_notify` is fired by the consumer on release;
/// blocked producers await it.
pub(crate) fn recv_pipe(
    capacity: usize,
    blocking_waker: Arc<BlockingRecvWaker>,
) -> (
    Arc<SharedRecvPipe>,
    yring::Consumer<Message>,
    Arc<DataSignal>,
    Arc<StateSignal>,
) {
    let (prod, cons) = crate::engine::queue_ring(capacity);
    let notify = Arc::new(DataSignal::new());
    let space = Arc::new(StateSignal::new());
    let pipe = Arc::new(SharedRecvPipe {
        producer: Mutex::new(prod),
        notify: notify.clone(),
        space: space.clone(),
        notes: Arc::default(),
        closed: AtomicBool::new(false),
        abandoned: AtomicBool::new(false),
        lingers_forever: AtomicBool::new(false),
        blocking_waker,
    });

    (pipe, cons, notify, space)
}
