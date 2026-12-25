//! Lanes of ended connections.
//!
//! fanring retires such a lane once a receive finds it empty. A socket that
//! is not receiving finds its empty lanes here instead.

use std::sync::Weak;

use omq_proto::{Error, Result};

use super::{Fanin, Message, Ordering, mpsc, source::ReceiveState};
use crate::socket::ReceiveReceipt;

/// Lists a producer's lane as departed. A producer drops it last, so nothing
/// more enters a listed lane.
#[derive(Debug)]
pub(super) struct Departure {
    pub(super) owner: Weak<Fanin>,
    pub(super) lane: mpsc::LaneId,
}

impl Drop for Departure {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            owner.departed.lock().unwrap().push(self.lane);
        }
    }
}

impl Fanin {
    /// Retire the departed lanes that hold no message.
    ///
    /// Only taking a lane's next message tells whether it has one. The
    /// receiver keeps those messages as heads and delivers them before
    /// anything else, so every lane stays in order.
    pub(crate) fn retire_empty_lanes(&self) {
        let mut guard = self.receiver.lock();
        let Some(state) = guard.as_mut() else {
            return;
        };

        // A message that was given back comes before the rest of its lane.
        state.process_changes(self);
        let heads = state.heads.len();
        for lane in std::mem::take(&mut *self.departed.lock().unwrap()) {
            // An error means that the lane is retired, now or by a receive.
            if let Ok(message) = state.receiver.try_recv_from(&lane) {
                state.heads.push_back((lane, message));
            }
        }

        if state.heads.len() != heads {
            // Set under the receiver lock: no receive may pass the heads.
            self.source_changed();
        }
    }

    /// Forget the departed lanes that receives have retired since.
    pub(super) fn forget_retired_lanes(&self, state: &mut ReceiveState) {
        self.departed
            .lock()
            .unwrap()
            .retain(|lane| state.receiver.resume(lane).is_ok());
    }
}

impl ReceiveState {
    /// Apply source changes, then take the next head. An ordinary receive
    /// without either pays only the check for changes.
    #[inline]
    pub(super) fn next_head(&mut self, owner: &Fanin) -> Option<Message> {
        if owner.source_pending.load(Ordering::Acquire) {
            self.head_after_changes(owner)
        } else {
            None
        }
    }

    #[cold]
    fn head_after_changes(&mut self, owner: &Fanin) -> Option<Message> {
        self.process_changes(owner);
        self.take_head(owner).map(|(_, head)| head)
    }

    /// Take the next head and claim its lane.
    #[cold]
    pub(super) fn claim_head(&mut self, owner: &Fanin) -> Result<(ReceiveReceipt, Message)> {
        let (lane, head) = self.take_head(owner).ok_or(Error::WouldBlock)?;
        let source = self.sources.get(&lane).expect("registered source").clone();

        Ok(self.claim(owner, source, head))
    }

    /// Take the next head and its lane. The rest of that lane may be empty.
    fn take_head(&mut self, owner: &Fanin) -> Option<(mpsc::LaneId, Message)> {
        let head = self.heads.pop_front()?;
        owner.departed.lock().unwrap().push(head.0);
        self.observed_empty = false;

        Some(head)
    }
}

#[cfg(test)]
mod tests;
