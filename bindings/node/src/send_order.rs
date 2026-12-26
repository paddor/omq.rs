//! The order of sends that wait for room in a full socket.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use omq_tokio::{Message, SocketType};
use tokio::sync::oneshot;

/// Messages with the same destination keep their order. One peer that is full
/// must not hold up the messages for the others.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
enum Destination {
    Any,
    RoutingId(u32),
    Identity(Bytes),
}

impl Destination {
    fn of(socket_type: SocketType, message: &Message) -> Self {
        if let Some(id) = message.routing_id() {
            return Self::RoutingId(id);
        }

        match (socket_type, message.part_bytes(0)) {
            (SocketType::Router | SocketType::Stream, Some(identity)) => Self::Identity(identity),
            _ => Self::Any,
        }
    }
}

/// The last waiting send for each destination.
#[derive(Debug, Default)]
pub(crate) struct WaitingSends {
    last: Mutex<HashMap<Destination, Waiting>>,
    count: AtomicUsize,
    next_id: AtomicU64,
}

#[derive(Debug)]
struct Waiting {
    id: u64,
    done: oneshot::Receiver<()>,
}

impl WaitingSends {
    /// Whether an earlier message for the same destination still waits.
    #[inline]
    pub(crate) fn precede(&self, socket_type: SocketType, message: &Message) -> bool {
        self.count.load(Ordering::Acquire) != 0
            && self
                .last()
                .contains_key(&Destination::of(socket_type, message))
    }

    /// Queue up behind the waiting sends for the same destination.
    pub(crate) fn turn(self: &Arc<Self>, socket_type: SocketType, message: &Message) -> SendTurn {
        let destination = Destination::of(socket_type, message);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (guard, done) = oneshot::channel();
        self.count.fetch_add(1, Ordering::AcqRel);
        let before = self
            .last()
            .insert(destination.clone(), Waiting { id, done })
            .map(|waiting| waiting.done);

        SendTurn {
            before,
            _ended: Ended {
                sends: self.clone(),
                destination,
                id,
                _guard: guard,
            },
        }
    }

    fn last(&self) -> std::sync::MutexGuard<'_, HashMap<Destination, Waiting>> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The turn of one send. Dropping it lets the next one go.
#[derive(Debug)]
pub(crate) struct SendTurn {
    before: Option<oneshot::Receiver<()>>,
    _ended: Ended,
}

impl SendTurn {
    pub(crate) async fn wait(&mut self) {
        if let Some(before) = self.before.take() {
            let _ = before.await;
        }
    }

    pub(crate) fn wait_blocking(&mut self) {
        if let Some(before) = self.before.take() {
            let _ = before.blocking_recv();
        }
    }
}

#[derive(Debug)]
struct Ended {
    sends: Arc<WaitingSends>,
    destination: Destination,
    id: u64,
    _guard: oneshot::Sender<()>,
}

impl Drop for Ended {
    fn drop(&mut self) {
        let mut last = self.sends.last();
        if last
            .get(&self.destination)
            .is_some_and(|waiting| waiting.id == self.id)
        {
            last.remove(&self.destination);
        }
        drop(last);
        self.sends.count.fetch_sub(1, Ordering::AcqRel);
    }
}
