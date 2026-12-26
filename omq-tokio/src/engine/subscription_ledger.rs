//! Per-peer ledger of held subscriptions and groups, to bound them.

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};

/// Prefix bytes the ledger allows per permitted subscription, on average.
const BYTES_PER_SUBSCRIPTION: usize = 64;

/// What one peer subscribed to or joined. Each prefix is tracked by a
/// seeded hash, so the ledger keeps no peer bytes. The connection driver
/// adds SUBSCRIBE and JOIN commands here before they reach the socket;
/// the socket actor adds subscriptions that arrive as messages.
#[derive(Debug)]
pub(crate) struct SubscriptionLedger {
    limit: usize,
    hasher: RandomState,
    held: Mutex<Held>,
}

#[derive(Debug, Default)]
struct Held {
    /// Length of each held prefix, by hash.
    prefixes: HashMap<u64, usize>,
    bytes: usize,
}

impl SubscriptionLedger {
    /// A ledger that admits `limit` distinct prefixes of 64 bytes each on
    /// average. `None` for no limit: such a peer needs no ledger.
    pub(crate) fn new(limit: Option<usize>) -> Option<Arc<Self>> {
        limit.map(|limit| {
            Arc::new(Self {
                limit,
                hasher: RandomState::new(),
                held: Mutex::default(),
            })
        })
    }

    /// Add a prefix or group. It counts once, however often the peer sends it.
    /// False if it is new and the peer is at its limit.
    pub(crate) fn add(&self, prefix: &[u8]) -> bool {
        let key = self.hasher.hash_one(prefix);
        let mut held = self.held.lock().expect("subscription ledger poisoned");
        if held.prefixes.contains_key(&key) {
            return true;
        }
        let bytes = held.bytes.saturating_add(prefix.len());
        if held.prefixes.len() >= self.limit
            || bytes > self.limit.saturating_mul(BYTES_PER_SUBSCRIPTION)
        {
            return false;
        }
        held.prefixes.insert(key, prefix.len());
        held.bytes = bytes;
        true
    }

    /// Forget a prefix or group. An unknown one is ignored.
    pub(crate) fn remove(&self, prefix: &[u8]) {
        let key = self.hasher.hash_one(prefix);
        let mut held = self.held.lock().expect("subscription ledger poisoned");
        if let Some(length) = held.prefixes.remove(&key) {
            held.bytes -= length;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_limit_needs_no_ledger() {
        assert!(SubscriptionLedger::new(None).is_none());
    }

    #[test]
    fn distinct_prefixes_stop_at_the_limit_and_cancel_frees_a_place() {
        let ledger = SubscriptionLedger::new(Some(2)).unwrap();
        assert!(ledger.add(b"a"));
        assert!(ledger.add(b""));
        assert!(!ledger.add(b"b"));
        // A held prefix is admitted again, and one CANCEL ends it.
        assert!(ledger.add(b"a"));
        ledger.remove(b"a");
        assert!(ledger.add(b"b"));
        // A cancel of an unknown or rejected prefix frees nothing.
        ledger.remove(b"unknown");
        ledger.remove(b"unknown");
        assert!(!ledger.add(b"c"));
    }

    #[test]
    fn prefix_bytes_are_bounded_at_64_per_permitted_subscription() {
        let ledger = SubscriptionLedger::new(Some(4)).unwrap();
        assert!(ledger.add(&[1; 200]));
        assert!(!ledger.add(&[2; 57]));
        assert!(ledger.add(&[3; 56]));
        ledger.remove(&[1; 200]);
        assert!(ledger.add(&[2; 57]));
    }

    #[test]
    fn zero_limit_rejects_every_prefix() {
        let ledger = SubscriptionLedger::new(Some(0)).unwrap();
        assert!(!ledger.add(b""));
        assert!(!ledger.add(b"a"));
    }
}
