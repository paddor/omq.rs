//! Which XPUB subscription notifications reach the application.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use omq_proto::proto::command::PeerProperties;

/// What XPUB reported to the application: how often each peer holds a
/// prefix, and how many peers hold it. Like libzmq, only a prefix's first
/// subscribe and last cancel among the peers are reported, unless
/// `xpub_verbose` (every subscribe) or `xpub_verboser` (every subscribe and
/// cancel) is set.
///
/// The actor consults it when it stages a notification, so the reports
/// keep the order the application sees them in, across peers.
#[derive(Debug, Default)]
pub(super) struct XpubReports {
    verbose: bool,
    verboser: bool,
    /// Peers holding each prefix.
    holders: HashMap<Bytes, usize>,
    peers: HashMap<u64, HeldPrefixes>,
    departed: VecDeque<DepartedPeer>,
}

/// A peer that this socket dropped itself, with prefixes left to report.
#[derive(Clone, Debug)]
pub(super) struct DepartedPeer {
    pub(super) peer_id: u64,
    pub(super) properties: Option<Arc<PeerProperties>>,
}

/// One peer's prefixes.
#[derive(Debug, Default)]
struct HeldPrefixes {
    /// Subscriptions to each prefix; a peer that subscribed twice needs two
    /// cancels, as in the send filter.
    counts: HashMap<Bytes, u64>,
    /// Prefixes of a lost peer still to release, last one first.
    lost: Vec<Bytes>,
}

impl XpubReports {
    pub(super) fn new(options: &omq_proto::Options) -> Self {
        Self {
            verbose: options.xpub_verbose,
            verboser: options.xpub_verboser,
            ..Self::default()
        }
    }

    /// Whether to report a notification XPUB built for a SUBSCRIBE or
    /// CANCEL from `peer_id`: `0x01` or `0x00`, then the prefix.
    pub(super) fn report(&mut self, peer_id: u64, notification: &[u8]) -> bool {
        match notification.split_first() {
            Some((0x01, prefix)) => self.subscribe(peer_id, prefix),
            Some((0x00, prefix)) => self.cancel(peer_id, prefix),
            _ => true,
        }
    }

    /// Counts a subscribe. True if it is to be reported: the first peer
    /// holds `prefix` now, or `xpub_verbose`.
    pub(super) fn subscribe(&mut self, peer_id: u64, prefix: &[u8]) -> bool {
        let verbose = self.verbose || self.verboser;
        let held = self.peers.entry(peer_id).or_default();
        if let Some(count) = held.counts.get_mut(prefix) {
            *count = count.saturating_add(1);
            return verbose;
        }

        // A copy, so a held prefix never pins the buffer it arrived in.
        let prefix = Bytes::copy_from_slice(prefix);
        held.counts.insert(prefix.clone(), 1);
        let holders = self.holders.entry(prefix).or_default();
        *holders += 1;

        *holders == 1 || verbose
    }

    /// Counts a cancel. True if it is to be reported: no peer holds
    /// `prefix` any more, or `xpub_verboser`.
    pub(super) fn cancel(&mut self, peer_id: u64, prefix: &[u8]) -> bool {
        self.release(peer_id, prefix) || self.verboser
    }

    /// Releases one prefix `peer_id` held when it went away. Returns it,
    /// and whether to report its cancel: no peer holds it any more, or
    /// `xpub_verboser`. None once the peer holds nothing.
    pub(super) fn next_lost(&mut self, peer_id: u64) -> Option<(Bytes, bool)> {
        let held = self.peers.get_mut(&peer_id)?;
        if held.lost.is_empty() {
            held.lost = held.counts.drain().map(|(prefix, _)| prefix).collect();
            held.lost.sort_unstable_by(|a, b| b.cmp(a));
        }

        let Some(prefix) = held.lost.pop() else {
            self.peers.remove(&peer_id);
            return None;
        };

        let last = self.forget_holder(&prefix);
        Some((prefix, last || self.verboser))
    }

    /// Keeps a removed peer until its prefixes are reported, if it still
    /// holds any.
    pub(super) fn depart(&mut self, peer: DepartedPeer) {
        if self.peers.contains_key(&peer.peer_id) {
            self.departed.push_back(peer);
        }
    }

    /// The first departed peer with prefixes left to report.
    pub(super) fn next_departed(&self) -> Option<&DepartedPeer> {
        self.departed.front()
    }

    /// Everything the first departed peer held is reported.
    pub(super) fn finish_departed(&mut self) {
        self.departed.pop_front();
    }

    /// Drops the departed peers with what they still held, unreported.
    pub(super) fn forget_departed(&mut self) {
        for peer in std::mem::take(&mut self.departed) {
            while self.next_lost(peer.peer_id).is_some() {}
        }
    }

    /// True if this was the peer's last subscription to `prefix` and no
    /// other peer holds it.
    fn release(&mut self, peer_id: u64, prefix: &[u8]) -> bool {
        let Some(held) = self.peers.get_mut(&peer_id) else {
            return false;
        };
        let Some(count) = held.counts.get_mut(prefix) else {
            return false;
        };

        *count -= 1;
        if *count > 0 {
            return false;
        }

        held.counts.remove(prefix);
        if held.counts.is_empty() && held.lost.is_empty() {
            self.peers.remove(&peer_id);
        }

        self.forget_holder(prefix)
    }

    /// One peer fewer holds `prefix`. True if it was the last.
    fn forget_holder(&mut self, prefix: &[u8]) -> bool {
        let Some(holders) = self.holders.get_mut(prefix) else {
            return false;
        };

        *holders -= 1;
        if *holders > 0 {
            return false;
        }

        self.holders.remove(prefix);
        true
    }
}

#[cfg(test)]
mod tests;
