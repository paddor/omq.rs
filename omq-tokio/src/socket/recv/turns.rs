//! Turns between the fan-in queue and the other receive queues of a socket.

use super::RECV_BATCH_MESSAGES;
use std::sync::atomic::{AtomicIsize, Ordering};

/// A call may take one message or many, so counting calls would not be fair.
/// Concurrent receives may overwrite each other's count: that costs a turn.
#[derive(Debug, Default)]
pub(super) struct Turns {
    /// Messages that the fan-in queue is ahead of the others.
    fanin_ahead: AtomicIsize,
}

impl Turns {
    pub(super) fn queues_first(&self) -> bool {
        self.fanin_ahead.load(Ordering::Relaxed) > 0
    }

    /// Count what a receive took, unless only the fan-in queue had messages. A
    /// queue that was tried first and was empty has lost its claim, and the
    /// other one is tried first next time.
    pub(super) fn took(&self, queues_first: bool, from_fanin: usize, from_queues: usize) {
        const LIMIT: isize = RECV_BATCH_MESSAGES.cast_signed();
        let ahead = if queues_first && from_queues == 0 {
            0
        } else if !queues_first && from_fanin == 0 {
            1
        } else {
            self.fanin_ahead
                .load(Ordering::Relaxed)
                .saturating_add_unsigned(from_fanin)
                .saturating_sub_unsigned(from_queues)
                .clamp(-LIMIT, LIMIT)
        };

        self.fanin_ahead.store(ahead, Ordering::Relaxed);
    }
}
