//! Per-peer bounded metadata queues, drained by the single application receiver.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};

#[cfg(test)]
use crate::engine::StateSignal;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{AuthenticatedRecvItem, AuthenticatedRecvSink, RecvSink};

mod lane;
pub(crate) use lane::{Permit, Sender};

type Lanes = Mutex<LaneQueue>;

#[derive(Debug, Default)]
struct LaneQueue {
    lanes: VecDeque<lane::Receiver>,
    /// PAIR and CHANNEL: empty the lanes of earlier peers first instead of
    /// taking a message from each lane in turn.
    one_peer: bool,
}

impl LaneQueue {
    fn try_recv(&mut self) -> Result<AuthenticatedRecvItem, mpsc::error::TryRecvError> {
        let received = if self.one_peer {
            self.recv_oldest_first()
        } else {
            self.recv_in_turn()
        };

        received.ok_or(if self.lanes.is_empty() {
            mpsc::error::TryRecvError::Disconnected
        } else {
            mpsc::error::TryRecvError::Empty
        })
    }

    /// Inspect each currently registered lane at most once and return at
    /// most one message. Never miss a ready peer behind an uninspected lane.
    fn recv_in_turn(&mut self) -> Option<AuthenticatedRecvItem> {
        for _ in 0..self.lanes.len() {
            let mut lane = self.lanes.pop_front()?;
            match lane.try_recv() {
                Ok(item) => {
                    self.lanes.push_back(lane);
                    return Some(item);
                }
                Err(mpsc::error::TryRecvError::Empty) => self.lanes.push_back(lane),
                Err(mpsc::error::TryRecvError::Disconnected) => {}
            }
        }

        None
    }

    /// A peer gets ready only after the one before it ended, and `peer_ready`
    /// takes the lock that the caller holds. So once this finds a message,
    /// nothing more can arrive in the lanes ahead of it.
    fn recv_oldest_first(&mut self) -> Option<AuthenticatedRecvItem> {
        let mut index = 0;
        while let Some(lane) = self.lanes.get_mut(index) {
            match lane.try_recv() {
                Ok(item) => return Some(item),
                Err(mpsc::error::TryRecvError::Empty) => index += 1,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.lanes.remove(index);
                }
            }
        }

        None
    }
}

#[cfg(test)]
mod tests;

#[derive(Clone)]
pub(super) struct Registration {
    lanes: Weak<Lanes>,
    signal: Arc<dyn Fn() + Send + Sync>,
}

impl Registration {
    pub(super) fn departed_lanes(&self) -> usize {
        self.lanes.upgrade().map_or(0, |lanes| {
            let lanes = &lanes.lock().lanes;
            lanes.iter().map(lane::Receiver::departed).sum()
        })
    }

    /// Whether a connection to this endpoint may have left messages.
    pub(super) fn is_unread(&self, dialed: u64) -> bool {
        self.lanes.upgrade().is_some_and(|lanes| {
            let lanes = &mut lanes.lock().lanes;
            let mut lanes = lanes.iter_mut().filter(|lane| lane.is_dialed_to(dialed));
            lanes.any(lane::Receiver::advance)
        })
    }

    pub(super) fn serve_one_peer(&self) {
        if let Some(lanes) = self.lanes.upgrade() {
            lanes.lock().one_peer = true;
        }
    }

    /// Move the lane of a peer that is ready now behind those of earlier ones.
    /// It exists since the peer's handshake began.
    pub(super) fn peer_ready(&self, peer_id: u64) {
        let Some(queue) = self.lanes.upgrade() else {
            return;
        };

        let lanes = &mut queue.lock().lanes;
        let index = lanes.iter().position(|lane| lane.belongs_to(peer_id));
        if let Some(lane) = index.and_then(|index| lanes.remove(index)) {
            lanes.push_back(lane);
        }
    }

    /// Add a lane for one more connection, to the endpoint `dialed` if the
    /// socket dialed it.
    pub(super) fn register(
        &self,
        peer_id: Option<u64>,
        dialed: Option<u64>,
        capacity: usize,
    ) -> Sender {
        let (sender, receiver) = lane::channel(peer_id, dialed, capacity, self.signal.clone());
        if let Some(queue) = self.lanes.upgrade() {
            let queue = &mut *queue.lock();
            // Churn without application receives must not retain empty dead lanes.
            queue.lanes.retain_mut(lane::Receiver::advance);
            // The lanes of a PAIR or CHANNEL are in the order of the peers anyway.
            let dialed = dialed.filter(|_| !queue.one_peer);
            let earlier = dialed.and_then(|dialed| {
                let mut lanes = queue.lanes.iter_mut();
                lanes.find(|lane| lane.is_dialed_to(dialed))
            });
            match earlier {
                Some(earlier) => earlier.add_later(receiver),
                None => queue.lanes.push_back(receiver),
            }
        }
        // If the application receiver is gone, receiver drops here and the new
        // sender is closed, just like every existing peer's sender.
        sender
    }
}

/// Single-consumer receive queues retaining each peer's authenticated metadata.
/// Ready peers are served round-robin; each peer has its own bounded capacity.
/// The connections to an endpoint that the socket dialed count as one peer.
/// A PAIR or CHANNEL socket empties the queues of earlier peers first.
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
        self.lanes.lock().try_recv()
    }

    /// Whether all peer queues currently contain no messages.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        let queue = self.lanes.lock();
        queue.lanes.iter().all(lane::Receiver::is_empty)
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
    let lanes = Arc::new(Mutex::new(LaneQueue::default()));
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
        signal,
    };
    let sender = registration.register(None, None, capacity);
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
