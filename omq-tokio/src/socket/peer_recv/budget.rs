//! Per-source receive memory bounds. Ownership returns capacity on cancellation
//! or queue destruction. Socket-wide message counts are observation only.

use super::{Arc, Message, Ordering, StateSignal};
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
pub(super) struct Budget {
    messages: AtomicUsize,
    bytes: AtomicUsize,
    max_messages: usize,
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
            messages: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            max_messages,
            max_bytes,
            socket_messages,
            space: StateSignal::new(),
        }
    }

    pub(super) fn oversize(&self, message: &Message) -> bool {
        Self::charge(message) > self.max_bytes
    }

    /// No queued or claimed message holds a charge.
    pub(super) fn is_empty(&self) -> bool {
        self.messages.load(Ordering::Acquire) == 0
    }

    pub(super) fn room(&self, bytes: usize) -> bool {
        bytes <= self.max_bytes
            && self.messages.load(Ordering::Acquire) < self.max_messages
            && self.bytes.load(Ordering::Acquire) <= self.max_bytes.saturating_sub(bytes)
    }

    /// Delivered charges a receiver may hold back before returning them:
    /// a quarter of either limit, so a full source refills without waiting
    /// for its queue to run empty.
    pub(super) fn deferred_limit(&self) -> (usize, usize) {
        ((self.max_messages / 4).clamp(1, 64), self.max_bytes / 4)
    }

    /// Admit one message. Returns its charge, which the caller must
    /// [`release`](Self::release) once the message leaves the queue.
    // Atomic::try_update is unstable on MSRV 1.93.
    #[allow(deprecated)]
    pub(super) fn reserve(&self, message: &Message) -> Option<usize> {
        let bytes = Self::charge(message);
        // Avoid provisional reservations/rollback notifications while no room
        // exists: blocked producers must not continually wake each other.
        if !self.room(bytes) {
            return None;
        }

        self.messages
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(1)
                    .filter(|next| *next <= self.max_messages)
            })
            .ok()?;

        if self
            .bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.max_bytes)
            })
            .is_err()
        {
            self.messages.fetch_sub(1, Ordering::AcqRel);
            self.space.notify_changed();
            return None;
        }

        self.socket_messages.fetch_add(1, Ordering::AcqRel);
        Some(bytes)
    }

    /// Return the charges of `messages` messages totaling `bytes`.
    pub(super) fn release(&self, messages: usize, bytes: usize) {
        if messages == 0 {
            return;
        }

        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.messages.fetch_sub(messages, Ordering::AcqRel);
        self.socket_messages.fetch_sub(messages, Ordering::AcqRel);
        self.space.notify_changed();
    }
}
