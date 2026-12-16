//! Per-peer bounded metadata queues, rotated by the single application receiver.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};

#[cfg(test)]
use crate::engine::StateSignal;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{AuthenticatedRecvItem, AuthenticatedRecvSink, RecvSink};

mod lane;
pub(crate) use lane::{Permit, Sender};

type Lanes = Mutex<VecDeque<lane::Receiver>>;

#[cfg(test)]
mod tests;

#[derive(Clone)]
pub(super) struct Registration {
    lanes: Weak<Lanes>,
    capacity: usize,
    signal: Arc<dyn Fn() + Send + Sync>,
}

impl Registration {
    pub(super) fn departed_lanes(&self) -> usize {
        self.lanes.upgrade().map_or(0, |lanes| {
            lanes
                .lock()
                .iter()
                .filter(|lane| lane.is_closed() && !lane.is_empty())
                .count()
        })
    }

    pub(super) fn register(&self) -> Sender {
        let (sender, receiver) = lane::channel(self.capacity, self.signal.clone());
        if let Some(lanes) = self.lanes.upgrade() {
            let mut lanes = lanes.lock();
            // Churn without application receives must not retain empty dead lanes.
            lanes.retain(|lane| !lane.is_closed() || !lane.is_empty());
            lanes.push_back(receiver);
        }
        // If the application receiver is gone, receiver drops here and the new
        // sender is closed, just like every existing peer's sender.
        sender
    }
}

/// Single-consumer receive queues retaining each peer's authenticated metadata.
/// Ready peers are served round-robin; each peer has its own bounded capacity.
#[derive(Debug)]
pub struct AuthenticatedRecvReceiver {
    lanes: Arc<Lanes>,
    #[cfg(test)]
    available: Arc<StateSignal>,
}

impl AuthenticatedRecvReceiver {
    /// Receive one complete message, rotating past empty and disconnected peers.
    ///
    /// # Errors
    /// Returns `Empty` when no inspected lane is ready and `Disconnected` when
    /// all senders have closed and their queued messages have been consumed.
    pub fn try_recv(&mut self) -> Result<AuthenticatedRecvItem, mpsc::error::TryRecvError> {
        let mut lanes = self.lanes.lock();
        // Inspect each currently registered lane at most once and return at
        // most one message. Never report Empty while an uninspected peer is ready.
        for _ in 0..lanes.len() {
            let Some(mut lane) = lanes.pop_front() else {
                break;
            };
            match lane.try_recv() {
                Ok(item) => {
                    lanes.push_back(lane);
                    return Ok(item);
                }
                Err(mpsc::error::TryRecvError::Empty) => lanes.push_back(lane),
                Err(mpsc::error::TryRecvError::Disconnected) => {}
            }
        }
        if lanes.is_empty() {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else {
            Err(mpsc::error::TryRecvError::Empty)
        }
    }

    /// Whether all peer queues currently contain no messages.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lanes.lock().iter().all(lane::Receiver::is_empty)
    }

    #[cfg(test)]
    pub(super) async fn recv(&mut self) -> Option<AuthenticatedRecvItem> {
        loop {
            let seen = self.available.generation();
            match self.try_recv() {
                Ok(item) => return Some(item),
                Err(mpsc::error::TryRecvError::Disconnected) => return None,
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if self.is_empty() {
                self.available.changed_after(seen).await;
            } else {
                tokio::task::yield_now().await;
            }
        }
    }
}

pub(super) fn channel(
    capacity: usize,
    signal: Arc<dyn Fn() + Send + Sync>,
) -> (RecvSink, AuthenticatedRecvReceiver) {
    let lanes = Arc::new(Mutex::new(VecDeque::new()));
    #[cfg(test)]
    let available = Arc::new(StateSignal::new());
    #[cfg(test)]
    let signal: Arc<dyn Fn() + Send + Sync> = {
        let notify = available.clone();
        Arc::new(move || {
            notify.notify_changed();
            signal();
        })
    };
    let registration = Registration {
        lanes: Arc::downgrade(&lanes),
        capacity,
        signal,
    };
    let sender = registration.register();
    (
        RecvSink::Authenticated(AuthenticatedRecvSink {
            registration,
            sender,
            space: None,
            peer_properties: None,
        }),
        AuthenticatedRecvReceiver {
            lanes,
            #[cfg(test)]
            available,
        },
    )
}
