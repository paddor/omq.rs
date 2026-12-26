//! Changes behind publications that the lane still has.
//!
//! Commands overtake the queue of a lane. So a new peer can join while the lane
//! still has publications from before, and it starts behind them. An earlier
//! connection of the same subscriber may have got them already. A changed mode
//! starts behind them too, as does a subscription that the publisher changed.

use super::{FanOutMode, LanePeer, LaneWorker, PeerFilterState, SubscriptionChange};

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
    Subscription(SubscriptionChange),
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

impl SubscriptionChange {
    fn apply(&self, filter: &mut PeerFilterState) {
        if self.subscribe {
            filter.subscribe(&self.prefix);
        } else {
            filter.cancel(&self.prefix);
        }
    }
}

impl LaneWorker {
    /// Keep the changes in the order in which they start. Those that start
    /// together stay in the order of the commands.
    pub(super) fn add_change(&mut self, after: u64, change: Change) {
        let sooner = |upcoming: &Upcoming| upcoming.after <= after;
        let place = self.upcoming.iter().rposition(sooner);
        let place = place.map_or(0, |last| last + 1);
        self.upcoming.insert(place, Upcoming { after, change });
    }

    fn make_change(&mut self, change: Change) {
        match change {
            Change::Peer(peer_id, peer) => {
                self.subscribe_all_count += usize::from(peer.filter.is_subscribe_all());
                self.peers.insert(peer_id, *peer);
            }
            Change::Mode(mode) => self.mode = mode,
            // A peer without an entry is gone.
            Change::Subscription(change) => {
                self.update_present(change.peer_id, |filter| change.apply(filter));
            }
        }
    }

    /// Serve a peer now that waits for its start.
    pub(super) fn admit_early(&mut self, peer_id: u64) {
        let place = self.upcoming.iter().position(|next| next.joining(peer_id));
        if let Some(next) = place.and_then(|place| self.upcoming.remove(place)) {
            self.make_change(next.change);
        }
    }

    /// Returns the update if the lane does not serve the peer.
    fn update_present<F: FnOnce(&mut PeerFilterState)>(
        &mut self,
        peer_id: u64,
        update: F,
    ) -> Option<F> {
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return Some(update);
        };

        let was_all = peer.filter.is_subscribe_all();
        update(&mut peer.filter);
        self.subscribe_all_count -= usize::from(was_all);
        self.subscribe_all_count += usize::from(peer.filter.is_subscribe_all());
        None
    }

    /// Change what a peer gets of the publications that are left to dispatch.
    pub(super) fn update_filter(
        &mut self,
        peer_id: u64,
        update: impl FnOnce(&mut PeerFilterState),
    ) {
        let Some(update) = self.update_present(peer_id, update) else {
            return;
        };

        for upcoming in &mut self.upcoming {
            if let Change::Peer(joining, peer) = &mut upcoming.change
                && *joining == peer_id
            {
                update(&mut peer.filter);
                return;
            }
        }
    }

    /// Before publication `next` of a batch of `len`, make the changes that
    /// start there. Returns how far the batch goes without another one.
    #[inline]
    pub(super) fn turn_over_within(&mut self, next: usize, len: usize) -> usize {
        if self.upcoming.is_empty() {
            return len;
        }

        let dispatched = self.received - (len - next) as u64;
        self.turn_over(dispatched);
        self.upcoming.front().map_or(len, |upcoming| {
            let left = usize::try_from(upcoming.after - dispatched).unwrap_or(usize::MAX);
            len.min(next.saturating_add(left))
        })
    }

    /// The same between two batches: the lane dispatched `dispatched`
    /// publications so far.
    pub(super) fn turn_over(&mut self, dispatched: u64) {
        let due = |upcoming: &Upcoming| upcoming.after <= dispatched;
        while self.upcoming.front().is_some_and(due) {
            if let Some(upcoming) = self.upcoming.pop_front() {
                self.make_change(upcoming.change);
            }
        }
    }
}
