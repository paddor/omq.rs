//! Saves signals that nobody needs.

use std::sync::atomic::{AtomicBool, Ordering};

/// What is known about one descriptor or event. A signal is a system call, so
/// one that is signaled already gets no second one before its reset.
#[derive(Debug, Default)]
pub(super) struct SignalState {
    signaled: AtomicBool,
    /// The application has the descriptor. It can wait for each new signal
    /// (edge-triggered), so it gets all of them.
    watched: AtomicBool,
}

impl SignalState {
    /// Whether the caller has to signal the descriptor. It made its change
    /// visible before.
    #[inline]
    pub(super) fn claim(&self) -> bool {
        // Relaxed: a caller that misses the flag swaps, and `watch` is
        // followed by a reset and a new check, see below.
        //
        // AcqRel: pairs with `reset`. Either this sees the reset and signals,
        // or the one who resets sees the change in its next check.
        self.watched.load(Ordering::Relaxed) || !self.signaled.swap(true, Ordering::AcqRel)
    }

    /// The descriptor was just reset. The caller has to check for changes
    /// after this. Not to be called before the descriptor is reset: that could
    /// take back the signal of a caller that claimed in between.
    #[inline]
    pub(super) fn reset(&self) {
        self.signaled.swap(false, Ordering::AcqRel);
    }

    /// Signal always from now on. True the first time.
    pub(super) fn watch(&self) -> bool {
        !self.watched.swap(true, Ordering::Relaxed)
    }

    pub(super) fn is_watched(&self) -> bool {
        self.watched.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests;
