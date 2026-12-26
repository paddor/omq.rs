//! Changes behind publications that the lane still has.
//!
//! Commands overtake the queue of a lane. So a new peer can join while the lane
//! still has publications from before, and it starts behind them. An earlier
//! connection of the same subscriber may have got them already. A changed mode
//! starts behind them too.

use super::{FanOutMode, LanePeer, LaneWorker, PeerFilterState};

#[derive(Debug)]
pub(super) struct Upcoming {
    /// The lane's first `after` publications come before the change.
    pub(super) after: u64,
    pub(super) change: Change,
}

#[derive(Debug)]
pub(super) enum Change {
    Peer(u64, Box<LanePeer>),
    Mode(FanOutMode),
}

impl Upcoming {
    pub(super) fn peer(&self) -> Option<&LanePeer> {
        if let Change::Peer(_, peer) = &self.change {
            Some(peer)
        } else {
            None
        }
    }

    /// Whether this is the start of the peer.
    pub(super) fn joining(&self, peer_id: u64) -> bool {
        matches!(self.change, Change::Peer(joining, _) if joining == peer_id)
    }
}

impl LaneWorker {
    /// Serve the peers and take the mode that are `due`.
    pub(super) fn apply_changes(&mut self, due: impl Fn(&Upcoming) -> bool) {
        for upcoming in self.upcoming.extract_if(.., |upcoming| due(upcoming)) {
            match upcoming.change {
                Change::Peer(peer_id, peer) => {
                    self.subscribe_all_count += usize::from(peer.filter.is_subscribe_all());
                    self.peers.insert(peer_id, *peer);
                }
                Change::Mode(mode) => self.mode = mode,
            }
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
            return;
        }

        for upcoming in &mut self.upcoming {
            if let Change::Peer(joining, peer) = &mut upcoming.change
                && *joining == peer_id
            {
                update(&mut peer.filter);
                return;
            }
        }
    }

    /// Before publication `next` of a batch of `len`, apply the changes that
    /// start there. Returns how far the batch goes without another one.
    #[inline]
    pub(super) fn turn_over_within(&mut self, next: usize, len: usize) -> usize {
        if self.upcoming.is_empty() {
            return len;
        }

        let dispatched = self.received - (len - next) as u64;
        self.turn_over(dispatched);
        self.upcoming
            .iter()
            .map(|upcoming| upcoming.after)
            .filter(|after| *after > dispatched)
            .fold(len, |end, after| {
                let left = usize::try_from(after - dispatched).unwrap_or(usize::MAX);
                end.min(next.saturating_add(left))
            })
    }

    /// The same between two batches: the lane dispatched `dispatched`
    /// publications so far.
    pub(super) fn turn_over(&mut self, dispatched: u64) {
        self.apply_changes(|upcoming| upcoming.after <= dispatched);
    }
}
