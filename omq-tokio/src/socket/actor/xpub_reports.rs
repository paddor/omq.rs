//! Which XPUB subscription notifications reach the application.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use omq_proto::proto::command::PeerProperties;

use crate::socket::late_options::LateOptions;

/// What XPUB reported to the application: which prefixes each peer holds, and
/// how many peers hold each. Like libzmq, only a prefix's first
/// subscribe and last cancel among the peers are reported, unless
/// `xpub_verbose` (every subscribe) or `xpub_verboser` (every subscribe and
/// cancel) is set. In the manual mode of the C library, the application gets
/// every one of them, and in other modes also a cancel for what its peer had not
/// subscribed to.
///
/// The actor consults it when it stages a notification, so the reports
/// keep the order the application sees them in, across peers.
#[derive(Debug, Default)]
#[expect(clippy::struct_excessive_bools, reason = "one per option")]
pub(super) struct XpubReports {
    verbose: bool,
    verboser: bool,
    manual: bool,
    unknown_cancels: bool,
    late: Arc<LateOptions>,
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
    /// One cancel ends a prefix, however often the peer subscribed to it.
    prefixes: HashSet<Bytes>,
    /// Prefixes of a lost peer still to release, last one first.
    lost: Vec<Bytes>,
}

impl XpubReports {
    pub(super) fn new(options: &omq_proto::Options, late: Arc<LateOptions>) -> Self {
        Self {
            verbose: options.xpub_verbose,
            verboser: options.xpub_verboser,
            manual: options.libzmq.xpub_manual,
            unknown_cancels: options.libzmq.xpub_unknown_cancels,
            late,
            ..Self::default()
        }
    }

    pub(super) fn set_manual(&mut self, manual: bool) {
        self.manual = manual;
    }

    fn reports_every_subscribe(&self) -> bool {
        let verbose = self.late.xpub_verbose.get().unwrap_or(self.verbose);
        verbose || self.reports_every_cancel()
    }

    fn reports_every_cancel(&self) -> bool {
        let verboser = self.late.xpub_verboser.get().unwrap_or(self.verboser);
        verboser || self.manual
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

    /// Notes a subscribe. True if it is to be reported: the first peer
    /// holds `prefix` now, or `xpub_verbose`.
    pub(super) fn subscribe(&mut self, peer_id: u64, prefix: &[u8]) -> bool {
        let verbose = self.reports_every_subscribe();
        let held = self.peers.entry(peer_id).or_default();
        if held.prefixes.contains(prefix) {
            return verbose;
        }

        // A copy, so a held prefix never pins the buffer it arrived in.
        let prefix = Bytes::copy_from_slice(prefix);
        held.prefixes.insert(prefix.clone());
        let holders = self.holders.entry(prefix).or_default();
        *holders += 1;

        *holders == 1 || verbose
    }

    /// Notes a cancel. True if it is to be reported: no peer holds
    /// `prefix` any more, or `xpub_verboser`.
    pub(super) fn cancel(&mut self, peer_id: u64, prefix: &[u8]) -> bool {
        let released = self.release(peer_id, prefix);
        released.unwrap_or(self.unknown_cancels) || self.reports_every_cancel()
    }

    /// Releases one prefix `peer_id` held when it went away. Returns it,
    /// and whether to report its cancel: no peer holds it any more, or
    /// `xpub_verboser`. None once the peer holds nothing.
    pub(super) fn next_lost(&mut self, peer_id: u64) -> Option<(Bytes, bool)> {
        let held = self.peers.get_mut(&peer_id)?;
        if held.lost.is_empty() {
            held.lost = held.prefixes.drain().collect();
            held.lost.sort_unstable_by(|a, b| b.cmp(a));
        }

        let Some(prefix) = held.lost.pop() else {
            self.peers.remove(&peer_id);
            return None;
        };

        let last = self.forget_holder(&prefix);
        Some((prefix, last || self.reports_every_cancel()))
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

    /// The peer no longer holds `prefix`. True if no other peer does either,
    /// and None if it did not hold it.
    fn release(&mut self, peer_id: u64, prefix: &[u8]) -> Option<bool> {
        let held = self.peers.get_mut(&peer_id)?;
        if !held.prefixes.remove(prefix) {
            return None;
        }

        if held.prefixes.is_empty() && held.lost.is_empty() {
            self.peers.remove(&peer_id);
        }

        Some(self.forget_holder(prefix))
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
