//! The manual mode of an XPUB, which only the C library offers.
//!
//! A subscription reaches only the application, which then subscribes the peer
//! itself, to other prefixes if it likes. This happens on the sending thread
//! and in order with its publications: one from before a change does not see it.

use std::sync::atomic::Ordering;

use bytes::Bytes;

use super::{FanOutInner, FanOutShared, Submitter, filter::FanOutMode};
use omq_proto::options::LibzmqOptions;

/// What the application changes and publishes to.
#[derive(Debug, Default)]
pub(super) struct Manual {
    /// The next publication behind a notification is for its peer only.
    last_value: bool,
    /// The peer of the notification that the application received last.
    peer: Option<u64>,
}

impl Manual {
    pub(super) fn new(options: &LibzmqOptions) -> Self {
        Self {
            last_value: options.xpub_manual && options.xpub_last_value,
            peer: None,
        }
    }

    pub(super) fn set(&mut self, options: &LibzmqOptions) {
        self.last_value = options.xpub_manual && options.xpub_last_value;
    }

    pub(super) fn peer(&self) -> Option<u64> {
        self.peer
    }

    pub(super) fn note_peer(&mut self, peer: Option<u64>) {
        self.peer = peer;
    }

    pub(super) fn forget(&mut self, peer_id: u64) {
        self.peer.take_if(|peer| *peer == peer_id);
    }

    /// How to select the peers of the next publication, if it is for one only.
    #[inline]
    pub(super) fn next_mode(&self, mode: FanOutMode) -> Option<FanOutMode> {
        if !self.last_value {
            return None;
        }

        self.peer.map(|peer_id| mode.only(peer_id))
    }

    /// The publication for one peer is out.
    pub(super) fn published(&mut self) {
        self.peer = None;
    }
}

impl FanOutShared {
    /// Publications to lanes alone do not look at `inner`. One for a single
    /// peer has to, so it counts as a peer without a lane while it is due.
    pub(super) fn update_manual(&self, inner: &mut FanOutInner, update: impl FnOnce(&mut Manual)) {
        let was_due = inner.manual.next_mode(inner.mode).is_some();
        update(&mut inner.manual);
        let due = inner.manual.next_mode(inner.mode).is_some();

        if due && !was_due {
            self.fallback_peer_count.fetch_add(1, Ordering::Release);
        } else if was_due && !due {
            self.fallback_peer_count.fetch_sub(1, Ordering::Release);
        }
    }
}

impl Submitter {
    /// The application received a notification of `peer`, or of one that is
    /// gone.
    pub(crate) fn note_subscriber(&self, peer: Option<u64>) {
        let mut inner = self.shared.inner.lock().expect("fanout inner poisoned");
        let peer = peer.filter(|peer_id| inner.peers.contains_key(peer_id));
        let update = |manual: &mut Manual| manual.note_peer(peer);
        self.shared.update_manual(&mut inner, update);
    }

    /// Subscribe the peer of the last notification to `prefix`, or cancel that,
    /// for what is published from now on.
    pub(crate) fn change_subscriber(&self, prefix: &[u8], subscribe: bool) {
        let peer = {
            let inner = self.shared.inner.lock().expect("fanout inner poisoned");
            inner.manual.peer()
        };
        let Some(peer_id) = peer else {
            return;
        };

        let lane = self.shared.change_subscription(peer_id, prefix, subscribe);
        if let Some(lane) = lane {
            let prefix = Bytes::copy_from_slice(prefix);
            self.lanes
                .change_subscription(lane, peer_id, prefix, subscribe);
        }
    }
}
