use bytes::Bytes;
use rustc_hash::FxHashSet;

use omq_proto::error::Error;
use omq_proto::message::Message;

use crate::routing::subscription::SubscriptionSet;

/// Filter mode for a fan-out send strategy.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FanOutMode {
    /// PUB / XPUB: prefix-match against peer subscriptions.
    SubscriptionPrefix,
    /// RADIO: exact-match against peer joined groups.
    Group,
}

pub(super) fn prepare(
    mode: FanOutMode,
    msg: &Message,
) -> core::result::Result<Option<&[u8]>, Error> {
    match mode {
        FanOutMode::SubscriptionPrefix => Ok(None),
        FanOutMode::Group => validate_group(msg),
    }
}

fn validate_group(msg: &Message) -> core::result::Result<Option<&[u8]>, Error> {
    if msg.len() != 2 {
        return Err(Error::Protocol(
            "RADIO send requires [group, body] (2 parts)".into(),
        ));
    }

    let group_bytes = msg.part_slice(0).unwrap_or_default();
    if group_bytes.len() > u8::MAX as usize {
        return Err(Error::Protocol(
            "RADIO group name too long (max 255 bytes)".into(),
        ));
    }

    Ok(Some(group_bytes))
}

pub(super) fn first_frame_slice(msg: &Message) -> &[u8] {
    msg.part_slice(0).unwrap_or_default()
}

/// Subscription and group state that selects a peer's publications.
#[derive(Debug)]
pub(super) struct PeerFilterState {
    subscriptions: SubscriptionSet,
    groups: FxHashSet<Bytes>,
    any_groups: bool,
}

impl PeerFilterState {
    pub(super) fn new(any_groups: bool) -> Self {
        Self {
            subscriptions: SubscriptionSet::new(),
            groups: FxHashSet::default(),
            any_groups,
        }
    }

    /// The subscribed prefixes, sorted, one entry per subscription.
    pub(super) fn prefixes(&self) -> Vec<Bytes> {
        let mut prefixes = Vec::new();
        for (prefix, count) in self.subscriptions.iter() {
            let prefix = Bytes::from(prefix);
            for _ in 0..count {
                prefixes.push(prefix.clone());
            }
        }

        prefixes
    }

    #[cfg(feature = "dart")]
    pub(super) fn any_groups(&self) -> bool {
        self.any_groups
    }

    pub(super) fn is_subscribe_all(&self) -> bool {
        self.subscriptions.is_subscribe_all()
    }

    /// Returns whether the peer became subscribe-all.
    pub(super) fn subscribe(&mut self, prefix: &[u8]) -> bool {
        add_subscription(&mut self.subscriptions, prefix)
    }

    /// Returns whether the peer stopped being subscribe-all.
    pub(super) fn cancel(&mut self, prefix: &[u8]) -> bool {
        remove_subscription(&mut self.subscriptions, prefix)
    }

    pub(super) fn join(&mut self, group: Bytes) {
        self.groups.insert(group);
    }

    pub(super) fn leave(&mut self, group: &[u8]) {
        self.groups.remove(group);
    }
}

#[inline]
pub(super) fn peer_matches(
    mode: FanOutMode,
    peer: &PeerFilterState,
    topic: &[u8],
    group: Option<&[u8]>,
) -> bool {
    match (mode, group) {
        (FanOutMode::Group, Some(grp)) => peer.any_groups || peer.groups.contains(grp),
        (FanOutMode::SubscriptionPrefix, _) => peer.subscriptions.matches(topic),
        (FanOutMode::Group, None) => false,
    }
}

fn add_subscription(subscriptions: &mut SubscriptionSet, prefix: &[u8]) -> bool {
    let was_all = subscriptions.is_subscribe_all();
    subscriptions.add(prefix);
    !was_all && subscriptions.is_subscribe_all()
}

fn remove_subscription(subscriptions: &mut SubscriptionSet, prefix: &[u8]) -> bool {
    let was_all = subscriptions.is_subscribe_all();
    subscriptions.remove(prefix);
    was_all && !subscriptions.is_subscribe_all()
}

pub(super) fn all_peers_subscribe_all(
    mode: FanOutMode,
    subscribe_all_count: usize,
    peer_count: usize,
) -> bool {
    matches!(mode, FanOutMode::SubscriptionPrefix)
        && peer_count != 0
        && subscribe_all_count == peer_count
}

#[cfg(test)]
mod tests;
