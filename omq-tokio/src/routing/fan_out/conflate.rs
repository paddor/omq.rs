//! Fan-out that keeps only the latest matching message per subscriber.
//!
//! Every peer has a conflating send pipe, which holds one message whatever
//! its topic. The sending thread matches a publication and replaces what the
//! pipe holds. The peer's task takes it once the connection can send again.
//! The pipe of a peer that filters the groups itself holds one per group.
//! Nothing here is ever full, so no send waits and none is refused.

use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;

use omq_proto::TrySendError;
use omq_proto::error::{Error, Result};
use omq_proto::message::Message;
use omq_proto::options::LibzmqOptions;

use super::filter::{self, FanOutMode, PeerFilterState};
use super::manual::Manual;
use super::submit::yield_interval;
use crate::engine::drop_later::{DropLater, discard};
use crate::engine::send_pipe::SendPreparation;
use crate::engine::signal::StateSignal;
use crate::engine::{ActorPeerDriverHandle, SendPipeProducer};

/// Send strategy and submitter in one: clones share the peer table.
#[derive(Clone, Debug)]
pub(crate) struct ConflatingFanOut {
    /// Held for a whole publication. Every peer then sees the publications
    /// of all clones in one order, and ends on the last one it matched.
    peers: Arc<Mutex<Peers>>,
}

#[derive(Debug)]
struct Peers {
    mode: FanOutMode,
    manual: Manual,
    table: FxHashMap<u64, Peer>,
    closed: bool,
    /// Publications so far, to pace the sending task.
    published: u32,
}

#[derive(Debug)]
struct Peer {
    filter: PeerFilterState,
    pipe: SendPipeProducer,
}

impl Peer {
    #[inline]
    fn replace(&self, message: Message) {
        // A pipe whose peer is gone takes nothing any more.
        if let Ok(Some(old)) = self.pipe.replace(message, SendPreparation::Plain) {
            discard(old);
        }
    }
}

impl Peers {
    /// Replace the message of every matching peer. Returns whether the
    /// sending task should let others run.
    fn publish(&mut self, msg: &Message) -> Result<bool> {
        if self.closed {
            return Err(Error::Closed);
        }

        let for_one = self.manual.next_mode(self.mode);
        let mode = for_one.unwrap_or(self.mode);
        let group = filter::prepare(mode, msg)?;
        let topic = filter::first_frame_slice(msg);

        // Refuse before any peer gets the message.
        #[cfg(feature = "dart")]
        for (peer_id, peer) in &self.table {
            if filter::peer_matches(mode, (*peer_id, &peer.filter), topic, group) {
                peer.pipe.validate_dart(msg)?;
            }
        }

        for (peer_id, peer) in &self.table {
            if filter::peer_matches(mode, (*peer_id, &peer.filter), topic, group) {
                peer.replace(msg.clone());
            }
        }

        if for_one.is_some() {
            self.manual.published();
        }

        self.published = self.published.wrapping_add(1);
        let interval = yield_interval(self.table.len(), msg.byte_len());
        Ok(self.published.is_multiple_of(interval))
    }
}

impl ConflatingFanOut {
    pub(crate) fn new(mode: FanOutMode, options: &LibzmqOptions) -> Self {
        Self {
            peers: Arc::new(Mutex::new(Peers {
                mode,
                manual: Manual::new(options),
                table: FxHashMap::default(),
                closed: false,
                published: 0,
            })),
        }
    }

    /// Publish what follows to the peers without a matching subscription.
    pub(crate) fn set_inverted(&self, inverted: bool) {
        self.peers.lock().mode = FanOutMode::by_subscription(inverted);
    }

    /// Take the options for the manual mode of an XPUB.
    pub(crate) fn set_manual(&self, options: &LibzmqOptions) {
        self.peers.lock().manual.set(options);
    }

    /// The application received a notification of `peer`, or of one that is
    /// gone.
    pub(crate) fn note_subscriber(&self, peer: Option<u64>) {
        let mut peers = self.peers.lock();
        let peer = peer.filter(|peer_id| peers.table.contains_key(peer_id));
        peers.manual.note_peer(peer);
    }

    /// Subscribe the peer of the last notification to `prefix`, or cancel that.
    pub(crate) fn change_subscriber(&self, prefix: &[u8], subscribe: bool) {
        let peer = self.peers.lock().manual.peer();
        match peer {
            Some(peer_id) if subscribe => self.peer_subscribe(peer_id, prefix),
            Some(peer_id) => self.peer_cancel(peer_id, prefix),
            None => {}
        }
    }

    fn publish(&self, msg: &Message) -> Result<bool> {
        // The owner of a replaced payload may send again when it is dropped.
        let _later = DropLater::begin();
        self.peers.lock().publish(msg)
    }

    pub(crate) async fn send(&self, msg: Message) -> Result<()> {
        if self.publish(&msg)? {
            tokio::task::yield_now().await;
        }

        Ok(())
    }

    #[expect(clippy::needless_pass_by_value)]
    pub(crate) fn try_send(&self, msg: Message) -> core::result::Result<(), TrySendError> {
        match self.publish(&msg) {
            Ok(_) => Ok(()),
            Err(Error::Closed) => Err(TrySendError::Closed),
            Err(error) => Err(TrySendError::Error(error)),
        }
    }

    /// A send replaces instead of waiting for space.
    #[expect(clippy::unused_self)]
    pub(crate) const fn send_ready(&self) -> bool {
        true
    }

    #[expect(clippy::unused_self)]
    pub(crate) fn wait_send_ready(&self) -> impl Future<Output = ()> + use<> {
        std::future::ready(())
    }

    /// Register a peer. `any_groups` if it takes the messages of every group,
    /// because it filters them itself.
    pub(crate) fn connection_added(
        &self,
        peer_id: u64,
        handle: &ActorPeerDriverHandle,
        any_groups: bool,
    ) {
        let pipe = handle
            .routes
            .send_pipe
            .as_ref()
            .and_then(|pipe| pipe.lock().expect("fanout send pipe").take());
        let Some(pipe) = pipe else {
            debug_assert!(false, "a conflating peer has a send pipe");
            return;
        };

        let peer = Peer {
            filter: PeerFilterState::new(any_groups),
            pipe,
        };
        let earlier = self.peers.lock().table.insert(peer_id, peer);
        drop(earlier);
    }

    pub(crate) fn connection_removed(&self, peer_id: u64) {
        let removed = {
            let mut peers = self.peers.lock();
            peers.manual.forget(peer_id);
            peers.table.remove(&peer_id)
        };
        drop(removed);
    }

    fn update_filter(&self, peer_id: u64, update: impl FnOnce(&mut PeerFilterState)) {
        if let Some(peer) = self.peers.lock().table.get_mut(&peer_id) {
            update(&mut peer.filter);
        }
    }

    pub(crate) fn peer_subscribe(&self, peer_id: u64, prefix: &[u8]) {
        self.update_filter(peer_id, |filter| {
            filter.subscribe(prefix);
        });
    }

    pub(crate) fn peer_cancel(&self, peer_id: u64, prefix: &[u8]) {
        self.update_filter(peer_id, |filter| {
            filter.cancel(prefix);
        });
    }

    pub(crate) fn peer_join(&self, peer_id: u64, group: &[u8]) {
        self.update_filter(peer_id, |filter| filter.join(Bytes::copy_from_slice(group)));
    }

    pub(crate) fn peer_leave(&self, peer_id: u64, group: &[u8]) {
        self.update_filter(peer_id, |filter| filter.leave(group));
    }

    pub(crate) fn send_to_peer(&self, peer_id: u64, message: Message) {
        let _later = DropLater::begin();
        if let Some(peer) = self.peers.lock().table.get(&peer_id) {
            peer.replace(message);
        }
    }

    /// The peer's registered prefixes, sorted.
    pub(crate) fn peer_subscriptions(&self, peer_id: u64) -> Vec<Bytes> {
        let peers = self.peers.lock();
        peers
            .table
            .get(&peer_id)
            .map_or_else(Vec::new, |peer| peer.filter.prefixes())
    }

    /// Reject new sends. The pipes keep their messages.
    pub(crate) fn stop_admission(&self) {
        self.peers.lock().closed = true;
    }

    pub(crate) fn shutdown(&self) {
        let table = {
            let mut peers = self.peers.lock();
            peers.closed = true;
            std::mem::take(&mut peers.table)
        };
        drop(table);
    }

    pub(crate) fn is_drained(&self) -> bool {
        let peers = self.peers.lock();
        peers
            .table
            .values()
            .all(|peer| !peer.pipe.is_alive() || peer.pipe.is_empty())
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        for peer in self.peers.lock().table.values() {
            peer.pipe.watch_close(progress);
        }
    }
}

#[cfg(test)]
mod tests;
