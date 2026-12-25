//! Metadata ring with cancel-safe admission and batched capacity returns.

use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, mpsc};

use super::AuthenticatedRecvItem;
use crate::engine::{RingDrain, StateSignal};

struct Producer {
    ring: Mutex<yring::Producer<AuthenticatedRecvItem>>,
    credit: Arc<Semaphore>,
    signal: Arc<dyn Fn() + Send + Sync>,
    space: Arc<StateSignal>,
    waiting: Arc<AtomicBool>,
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

    pub(super) fn is_closed(&self) -> bool {
        self.producer.strong_count() == 0
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    /// The sender is gone and everything that it sent was received. An empty
    /// lane whose sender [`is_closed`](Self::is_closed) proves less: the last
    /// message may have come in between the two looks.
    pub(super) fn is_finished(&self) -> bool {
        self.ring.is_disconnected()
    }

    pub(super) fn try_recv(&mut self) -> Result<AuthenticatedRecvItem, mpsc::error::TryRecvError> {
        let before = self.drain.popped;
        let (item, _) = self
            .drain
            .pop_with_watermark(&mut self.ring, self.watermark);
        let released = before + usize::from(item.is_some()) - self.drain.popped;
        if released > 0 {
            self.credit.add_permits(released);
            signal_waiter(&self.waiting, &self.space);
        }
        item.ok_or_else(|| {
            if self.is_finished() {
                mpsc::error::TryRecvError::Disconnected
            } else {
                mpsc::error::TryRecvError::Empty
            }
        })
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
    capacity: usize,
    signal: Arc<dyn Fn() + Send + Sync>,
) -> (Sender, Receiver) {
    let (producer, consumer) = crate::engine::queue_ring(capacity);
    let credit = Arc::new(Semaphore::new(capacity));
    let space = Arc::new(StateSignal::new());
    let waiting = Arc::new(AtomicBool::new(false));
    let producer = Arc::new(Producer {
        ring: Mutex::new(producer),
        credit: credit.clone(),
        signal,
        space: space.clone(),
        waiting: waiting.clone(),
    });
    let receiver = Receiver {
        peer_id,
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
