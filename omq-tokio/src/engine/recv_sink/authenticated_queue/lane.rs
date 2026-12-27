//! Metadata ring with cancel-safe admission and batched capacity returns.

use std::collections::VecDeque;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, mpsc};

use super::AuthenticatedRecvItem;
use crate::engine::{RingDrain, StateSignal};

type Signal = Arc<dyn Fn() + Send + Sync>;

struct Producer {
    ring: Mutex<yring::Producer<AuthenticatedRecvItem>>,
    credit: Arc<Semaphore>,
    signal: Signal,
    space: Arc<StateSignal>,
    waiting: Arc<AtomicBool>,
    /// After `ring`, so that the receiver sees the end once this runs.
    _ended: Option<SignalOnDrop>,
}

/// Messages of the next connection to a dialed endpoint can wait for this end.
struct SignalOnDrop(Signal);

impl Drop for SignalOnDrop {
    fn drop(&mut self) {
        (self.0)();
    }
}

#[derive(Clone)]
pub(crate) struct Sender(Arc<Producer>);

pub(crate) struct Permit<'a> {
    sender: &'a Sender,
    credit: Option<SemaphorePermit<'a>>,
}

impl Permit<'_> {
    pub(crate) fn send(self, item: AuthenticatedRecvItem) {
        // Nobody can take it any more.
        drop(self.publish(item));
    }

    /// Returns the item if the receiver is gone.
    fn publish(mut self, item: AuthenticatedRecvItem) -> Result<(), AuthenticatedRecvItem> {
        let mut producer = self.sender.0.ring.lock();
        if producer.is_consumer_dropped() {
            drop(producer);
            return Err(item);
        }
        // A permit accounts for one published, reserved or unreleased slot.
        // Only the consumer releases slots, before returning their permits.
        assert!(producer.push(item).is_ok(), "reserved metadata ring slot");
        self.credit.take().expect("reserved credit").forget();
        if let yring::FlushResult::Flushed {
            was_empty: true, ..
        } = producer.flush_and_check()
        {
            (self.sender.0.signal)();
        }

        Ok(())
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if let Some(credit) = self.credit.take() {
            drop(credit);
            let producer = &self.sender.0;
            signal_waiter(&producer.waiting, &producer.space);
        }
    }
}

fn signal_waiter(waiting: &AtomicBool, space: &StateSignal) {
    if waiting.swap(false, Ordering::AcqRel) {
        space.notify_changed();
    }
}

impl Sender {
    pub(crate) fn is_closed(&self) -> bool {
        self.0.credit.is_closed()
    }

    pub(crate) fn capacity(&self) -> usize {
        let available = self.0.credit.available_permits();
        if available == 0 {
            // Register before rechecking so a concurrent capacity return cannot
            // leave a direct producer asleep with space available.
            // Both sides use RMWs on the same flag. If release won the race,
            // acquire its credit update. Otherwise release observes our waiter.
            self.0.waiting.swap(true, Ordering::AcqRel);
            return self.0.credit.available_permits();
        }
        available
    }

    pub(crate) fn space(&self) -> Arc<StateSignal> {
        self.0.space.clone()
    }

    pub(crate) async fn reserve(&self) -> Result<Permit<'_>, mpsc::error::SendError<()>> {
        let credit = self
            .0
            .credit
            .acquire()
            .await
            .map_err(|_| mpsc::error::SendError(()))?;
        Ok(Permit {
            sender: self,
            credit: Some(credit),
        })
    }

    pub(crate) fn try_send(
        &self,
        item: AuthenticatedRecvItem,
    ) -> Result<(), mpsc::error::TrySendError<AuthenticatedRecvItem>> {
        let credit = match self.0.credit.try_acquire() {
            Ok(credit) => credit,
            Err(TryAcquireError::Closed) => return Err(mpsc::error::TrySendError::Closed(item)),
            Err(TryAcquireError::NoPermits) => return Err(mpsc::error::TrySendError::Full(item)),
        };
        Permit {
            sender: self,
            credit: Some(credit),
        }
        .publish(item)
        .map_err(mpsc::error::TrySendError::Closed)
    }
}

#[derive(Debug)]
pub(super) struct Receiver {
    peer_id: Option<u64>,
    dialed: Option<u64>,
    /// Lanes of later connections to the same dialed endpoint. They are read
    /// after this one, so that a reconnect does not change the order.
    later: VecDeque<Receiver>,
    ring: yring::Consumer<AuthenticatedRecvItem>,
    producer: Weak<Producer>,
    watermark: usize,
    drain: RingDrain,
    credit: Arc<Semaphore>,
    space: Arc<StateSignal>,
    waiting: Arc<AtomicBool>,
}

impl Receiver {
    pub(super) fn belongs_to(&self, peer_id: u64) -> bool {
        self.peer_id == Some(peer_id)
    }

    pub(super) fn is_dialed_to(&self, dialed: u64) -> bool {
        self.dialed == Some(dialed)
    }

    /// Queue the lane of the next connection to the same endpoint.
    pub(super) fn add_later(&mut self, lane: Self) {
        self.later.push_back(lane);
    }

    /// How many connections have ended and left messages.
    pub(super) fn departed(&self) -> usize {
        let lanes = std::iter::once(self).chain(&self.later);
        lanes
            .filter(|lane| lane.producer.strong_count() == 0 && !lane.ring.is_empty())
            .count()
    }

    /// Whether there is nothing to receive now.
    pub(super) fn is_empty(&self) -> bool {
        for lane in std::iter::once(self).chain(&self.later) {
            if !lane.ring.is_empty() {
                return false;
            }
            if !lane.ring.is_disconnected() {
                return true;
            }
        }
        true
    }

    /// Go on to the next lane once this one's sender is gone and everything that
    /// it sent was received. False if there is none. An empty lane without a
    /// sender proves less: the last message may have come in between two looks.
    pub(super) fn advance(&mut self) -> bool {
        while self.ring.is_disconnected() {
            let Some(mut next) = self.later.pop_front() else {
                return false;
            };
            next.later = std::mem::take(&mut self.later);
            *self = next;
        }
        true
    }

    pub(super) fn try_recv(&mut self) -> Result<AuthenticatedRecvItem, mpsc::error::TryRecvError> {
        loop {
            if let Some(item) = self.pop() {
                return Ok(item);
            }
            if !self.ring.is_disconnected() {
                return Err(mpsc::error::TryRecvError::Empty);
            }
            if !self.advance() {
                return Err(mpsc::error::TryRecvError::Disconnected);
            }
        }
    }

    fn pop(&mut self) -> Option<AuthenticatedRecvItem> {
        let before = self.drain.popped;
        let (item, _) = self
            .drain
            .pop_with_watermark(&mut self.ring, self.watermark);
        let released = before + usize::from(item.is_some()) - self.drain.popped;
        if released > 0 {
            self.credit.add_permits(released);
            signal_waiter(&self.waiting, &self.space);
        }
        item
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.credit.close();
        self.space.notify_changed();
    }
}

pub(super) fn channel(
    peer_id: Option<u64>,
    dialed: Option<u64>,
    capacity: usize,
    signal: Signal,
) -> (Sender, Receiver) {
    let (producer, consumer) = crate::engine::queue_ring(capacity);
    let credit = Arc::new(Semaphore::new(capacity));
    let space = Arc::new(StateSignal::new());
    let waiting = Arc::new(AtomicBool::new(false));
    let producer = Arc::new(Producer {
        ring: Mutex::new(producer),
        credit: credit.clone(),
        _ended: dialed.map(|_| SignalOnDrop(signal.clone())),
        signal,
        space: space.clone(),
        waiting: waiting.clone(),
    });
    let receiver = Receiver {
        peer_id,
        dialed,
        later: VecDeque::new(),
        ring: consumer,
        producer: Arc::downgrade(&producer),
        watermark: RingDrain::lwm(capacity),
        drain: RingDrain::default(),
        credit,
        space,
        waiting,
    };
    (Sender(producer), receiver)
}
