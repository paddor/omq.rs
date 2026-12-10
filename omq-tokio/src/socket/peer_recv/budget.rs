//! Per-source receive memory bounds. Ownership returns capacity on cancellation
//! or queue destruction. Socket-wide message counts are observation only.

use super::{Arc, Message, Ordering, StateSignal};
use crate::engine::charges::{self, Charges};
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
pub(super) struct Budget {
    charges: Charges,
    /// At most [`charges::MAX_MESSAGES`].
    max_messages: usize,
    /// At most [`charges::max_bytes`].
    max_bytes: usize,
    socket_messages: Arc<AtomicUsize>,
    pub(super) space: StateSignal,
}

/// One claimed message's charge, held by its receipt or a returned message.
#[derive(Debug)]
pub(super) struct Permit {
    budget: Arc<Budget>,
    bytes: usize,
}

#[derive(Debug)]
pub(super) struct QueuedMessage {
    message: Message,
    permit: Permit,
}

impl QueuedMessage {
    pub(super) fn into_parts(self) -> (Message, Permit) {
        (self.message, self.permit)
    }

    pub(super) fn with_permit(message: Message, permit: Permit) -> Self {
        Self { message, permit }
    }
}

impl Permit {
    pub(super) fn new(budget: &Arc<Budget>, bytes: usize) -> Self {
        Self {
            budget: budget.clone(),
            bytes,
        }
    }

    pub(super) fn fits(&self, message: &Message) -> bool {
        Budget::charge(message) <= self.bytes
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.budget.release(1, self.bytes);
    }
}

impl Budget {
    pub(super) fn charge(message: &Message) -> usize {
        message.retained_size().unwrap_or(usize::MAX)
    }

    pub(super) fn new(
        max_messages: usize,
        max_bytes: usize,
        socket_messages: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            charges: Charges::default(),
            // Limits past the packed fields cannot bind: rings bound the
            // count, and no queue reaches a terabyte.
            max_messages: max_messages.min(charges::MAX_MESSAGES),
            max_bytes: max_bytes.min(charges::max_bytes()),
            socket_messages,
            space: StateSignal::new(),
        }
    }

    pub(super) fn oversize(&self, message: &Message) -> bool {
        Self::charge(message) > self.max_bytes
    }

    /// No queued or claimed message holds a charge.
    pub(super) fn is_empty(&self) -> bool {
        self.charges.load().0 == 0
    }

    pub(super) fn room(&self, bytes: usize) -> bool {
        let (messages, charged) = self.charges.load();
        bytes <= self.max_bytes
            && messages < self.max_messages
            && charged <= self.max_bytes.saturating_sub(bytes)
    }

    /// Delivered charges a receiver may hold back before returning them:
    /// a quarter of either limit, so a full source refills without waiting
    /// for its queue to run empty.
    pub(super) fn deferred_limit(&self) -> (usize, usize) {
        ((self.max_messages / 4).clamp(1, 64), self.max_bytes / 4)
    }

    /// Admit one message. Returns its charge, which the caller must
    /// [`cancel`](Self::cancel) if the message never enters the queue.
    /// The socket count is the sender's to add once the message is queued.
    pub(super) fn reserve(&self, message: &Message) -> Option<usize> {
        let bytes = Self::charge(message);
        // One update admits both limits, so a full budget writes nothing and
        // wakes no one.
        self.charges
            .try_charge(bytes, |messages, _, total| {
                messages < self.max_messages && total <= self.max_bytes
            })
            .then_some(bytes)
    }

    /// Return the charge of a reserved message that never entered the queue.
    pub(super) fn cancel(&self, bytes: usize) {
        self.charges.release(1, bytes);
        self.space.notify_changed();
    }

    /// Return the charges of `messages` messages totaling `bytes`.
    pub(super) fn release(&self, messages: usize, bytes: usize) {
        if messages == 0 {
            return;
        }

        self.charges.release(messages, bytes);
        // Relaxed: observation only. The queue publication orders the
        // sender's add before this release.
        self.socket_messages.fetch_sub(messages, Ordering::Relaxed);
        self.space.notify_changed();
    }
}
