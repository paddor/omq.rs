//! Peers that a lane does not serve yet.
//!
//! Commands overtake the queue of a lane. So a new peer can join while the lane
//! still has publications from before, and it starts behind them. An earlier
//! connection of the same subscriber may have got them already.

use super::{LanePeer, LaneWorker, PeerFilterState};

#[derive(Debug)]
pub(super) struct JoiningPeer {
    pub(super) peer_id: u64,
    pub(super) peer: LanePeer,
    /// The lane's first `after` publications are not for this peer.
    pub(super) after: u64,
}

impl LaneWorker {
    /// Serve the joining peers that are `due`.
    pub(super) fn admit_peers(&mut self, due: impl Fn(&JoiningPeer) -> bool) {
        for JoiningPeer { peer_id, peer, .. } in self.joining.extract_if(.., |peer| due(peer)) {
            self.subscribe_all_count += usize::from(peer.filter.is_subscribe_all());
            self.peers.insert(peer_id, peer);
        }
    }

    /// Change what a peer gets of the publications that are left to dispatch.
    pub(super) fn update_filter(
        &mut self,
        peer_id: u64,
        update: impl FnOnce(&mut PeerFilterState),
    ) {
        if let Some(peer) = self.peers.get_mut(&peer_id) {
            let was_all = peer.filter.is_subscribe_all();
            update(&mut peer.filter);
            self.subscribe_all_count -= usize::from(was_all);
            self.subscribe_all_count += usize::from(peer.filter.is_subscribe_all());
        } else if let Some(joining) = self.joining.iter_mut().find(|peer| peer.peer_id == peer_id) {
            update(&mut joining.peer.filter);
        }
    }

    /// Before publication `next` of a batch of `len`, serve the peers that
    /// start there. Returns how far the batch goes with the same peers.
    #[inline]
    pub(super) fn turn_over_within(&mut self, next: usize, len: usize) -> usize {
        if self.joining.is_empty() {
            return len;
        }

        let dispatched = self.received - (len - next) as u64;
        self.turn_over(dispatched);
        self.joining
            .iter()
            .map(|peer| peer.after)
            .filter(|after| *after > dispatched)
            .fold(len, |end, after| {
                let left = usize::try_from(after - dispatched).unwrap_or(usize::MAX);
                end.min(next.saturating_add(left))
            })
    }

    /// The same between two batches: the lane dispatched `dispatched`
    /// publications so far.
    pub(super) fn turn_over(&mut self, dispatched: u64) {
        self.admit_peers(|peer| peer.after <= dispatched);
    }
}
