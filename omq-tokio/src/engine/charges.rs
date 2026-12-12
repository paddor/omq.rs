//! A message count and a byte total in one atomic word, so a charge and a
//! release are one atomic update each.

use std::sync::atomic::{AtomicU64, Ordering};

/// Messages take the bits above this shift, bytes the bits below it.
const COUNT_SHIFT: u32 = 40;
const BYTES_MASK: u64 = (1 << COUNT_SHIFT) - 1;
/// Largest message count the word holds.
pub(crate) const MAX_MESSAGES: usize = (1 << (64 - COUNT_SHIFT)) - 1;

/// Largest byte total the word holds. No queue reaches a terabyte.
pub(crate) fn max_bytes() -> usize {
    usize::try_from(BYTES_MASK).unwrap_or(usize::MAX)
}

/// Pack a count and a byte total that fit their fields.
const fn pack(messages: usize, bytes: usize) -> u64 {
    ((messages as u64) << COUNT_SHIFT) | bytes as u64
}

/// Split a packed word into its message count and byte total.
fn unpack(word: u64) -> (usize, usize) {
    // Both fields hold values that fit `usize`: charges never exceed
    // `MAX_MESSAGES` and `max_bytes()`.
    let messages = usize::try_from(word >> COUNT_SHIFT).unwrap_or(usize::MAX);
    let bytes = usize::try_from(word & BYTES_MASK).unwrap_or(usize::MAX);
    (messages, bytes)
}

/// Charged messages and bytes.
#[derive(Debug, Default)]
pub(crate) struct Charges(AtomicU64);

impl Charges {
    /// Charged messages and bytes.
    pub(crate) fn load(&self) -> (usize, usize) {
        unpack(self.0.load(Ordering::Acquire))
    }

    /// Charge one message of `bytes` if `admit` accepts the charged message
    /// count, the charged bytes, and the byte total with this message.
    // Atomic::try_update is unstable on MSRV 1.92.
    #[allow(deprecated)]
    pub(crate) fn try_charge(
        &self,
        bytes: usize,
        admit: impl Fn(usize, usize, usize) -> bool,
    ) -> bool {
        self.0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |word| {
                let (messages, charged) = unpack(word);
                let total = charged
                    .checked_add(bytes)
                    .filter(|total| *total <= max_bytes())?;
                (messages < MAX_MESSAGES && admit(messages, charged, total))
                    .then(|| pack(messages + 1, total))
            })
            .is_ok()
    }

    /// Return the charges of `messages` messages totaling `bytes`. Callers
    /// return only what they charged, so neither field underflows into the
    /// other.
    pub(crate) fn release(&self, messages: usize, bytes: usize) {
        self.0.fetch_sub(pack(messages, bytes), Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests;
