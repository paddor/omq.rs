//! Fan-out send: raw message distribution into IO-lane workers.
//!
//! PUB and XPUB filter by SUBSCRIBE-driven prefix set; RADIO filters
//! by joined groups. The caller pushes raw `Message` values into each
//! active lane's yring. Each lane worker encodes (and optionally
//! compresses) locally, then pushes into its peers' `PeerTransmitSlot`
//! rings. Peers without a lane (inproc, WS) are fallback peers: the
//! caller matches and pushes to each of them in turn.
//!
//! With `Options::conflate`, [`ConflatingFanOut`] replaces all of this.

mod codec_group;
#[cfg(any(feature = "lz4", feature = "zstd"))]
mod compression;
mod conflate;
mod fallback;
mod filter;
mod lane;
mod manual;
#[cfg(feature = "dart")]
mod native;
#[cfg(all(test, feature = "lz4", feature = "zstd"))]
mod probe;
mod registration;
mod submit;

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rustc_hash::FxHashMap;
use tokio::sync::oneshot;

use omq_proto::fan_out_frame::FanOutCost;
use omq_proto::message::Message;
use omq_proto::options::{OnMute, Options};
use omq_proto::proto::SocketType;

use super::peer_outbound::PeerOutbound;
use crate::engine::data_inbox::SenderLanes;
use crate::engine::send_pipe::SendPreparation;
pub(crate) use conflate::ConflatingFanOut;
pub(crate) use filter::FanOutMode;
pub(crate) use lane::LaneStart;
use lane::{FanOutLanes, LaneAdmission};
pub(crate) use submit::Submitter;

/// Total bytes copied into per-peer wire queues before switching to
/// shared `Bytes` chunks. This is fan-out specific. Do not change
/// `FrameBuffer::ARENA_THRESHOLD` for this: PUSH/SCATTER use it too.
const FAN_OUT_TOTAL_COPY_BUDGET: usize = 16 * 1024;

/// Copy cost of one publication framed once for `targets` peers.
const fn fan_out_cost(targets: usize) -> FanOutCost {
    FanOutCost {
        targets,
        copy_budget: FAN_OUT_TOTAL_COPY_BUDGET,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FanOutMutePolicy {
    Block,
    DropNewest,
    DropOldest,
}

impl FanOutMutePolicy {
    pub(super) const fn is_lossy(self) -> bool {
        !matches!(self, Self::Block)
    }

    /// Lane queue admission under this policy: lossy policies drop.
    fn lane_admission(self) -> LaneAdmission {
        if self.is_lossy() {
            LaneAdmission::Drop
        } else {
            LaneAdmission::Backpressure
        }
    }
}

/// The mute policy of a socket. A C socket may turn it into a blocking one,
/// and back, while it runs.
#[derive(Debug)]
struct MutePolicy {
    nodrop: AtomicBool,
    /// Without `nodrop`.
    lossy: FanOutMutePolicy,
}

impl MutePolicy {
    fn new(nodrop: bool, lossy: FanOutMutePolicy) -> Self {
        Self {
            nodrop: AtomicBool::new(nodrop),
            lossy,
        }
    }

    #[inline]
    fn get(&self) -> FanOutMutePolicy {
        if self.nodrop.load(Ordering::Relaxed) {
            FanOutMutePolicy::Block
        } else {
            self.lossy
        }
    }
}

/// Peer table and counters shared by `FanOutSend` and every `Submitter`.
#[derive(Debug)]
struct FanOutShared {
    lane_peer_count: AtomicUsize,
    fallback_peer_count: AtomicUsize,
    inner: Mutex<FanOutInner>,
    /// Held while a blocking-policy publication checks and fills inproc
    /// rings, so that senders on other threads cannot take the space in
    /// between.
    publish: Mutex<()>,
    generation: AtomicU64,
    changed: Arc<crate::engine::signal::StateSignal>,
    #[cfg(feature = "dart")]
    native_progress: Arc<crate::engine::signal::StateSignal>,
}

impl FanOutShared {
    fn bump_generation(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.changed.notify_changed();
    }

    /// Change a peer's filter and publish the change. `update` also gets the
    /// count of peers subscribed to everything. Returns the peer's lane, whose
    /// own filter must follow.
    fn update_filter(
        &self,
        peer_id: u64,
        update: impl FnOnce(&mut filter::PeerFilterState, &mut usize),
    ) -> Option<usize> {
        let mut guard = self.inner.lock().expect("fanout inner poisoned");
        let inner = &mut *guard;
        let peer = inner.peers.get_mut(&peer_id)?;

        update(&mut peer.filter, &mut inner.subscribe_all_count);
        let lane = peer.lane;
        self.bump_generation();

        lane
    }

    fn change_subscription(&self, peer_id: u64, prefix: &[u8], subscribe: bool) -> Option<usize> {
        self.update_filter(peer_id, |filter, subscribe_all| {
            if subscribe {
                *subscribe_all += usize::from(filter.subscribe(prefix));
            } else {
                *subscribe_all = subscribe_all.saturating_sub(usize::from(filter.cancel(prefix)));
            }
        })
    }

    fn deactivate_target(&self, target: &PeerOutbound, policy: &MutePolicy) {
        let PeerOutbound::Wire { slot, .. } = target else {
            return;
        };

        {
            // The reactivation callback takes `inner` too. With both flags
            // cleared under it, a drain cannot reactivate the slot while
            // the peer still counts as active. That would leave the peer
            // muted with nothing left to unmute it.
            let mut g = self.inner.lock().expect("fanout inner poisoned");
            // Changes under it, too, and a blocking policy skips nobody.
            if !policy.get().is_lossy() {
                return;
            }

            slot.clear_fanout_active();
            if g.deactivate_fanout_peer(slot.peer_id) {
                self.generation.fetch_add(1, Ordering::Release);
            }
        }
        // Outside `inner`, because this can run the reactivation callback.
        slot.reactivate_fanout_if_drained();
    }
}

/// Fan-out settings fixed when the socket is built.
#[derive(Clone, Copy, Debug)]
struct FanOutConfig {
    mode: FanOutMode,
    compatibility: super::Compatibility,
    #[cfg(feature = "dart")]
    native_pending_limit: usize,
    #[cfg(feature = "dart")]
    native_peer_limit: usize,
}

fn fan_out_mute_policy(socket_type: SocketType, options: &Options) -> MutePolicy {
    let lossy = match (socket_type, options.on_mute) {
        (SocketType::Pub | SocketType::XPub | SocketType::Radio, OnMute::DropOldest) => {
            FanOutMutePolicy::DropOldest
        }
        _ => FanOutMutePolicy::DropNewest,
    };

    MutePolicy::new(options.xpub_nodrop, lossy)
}

/// Fan-out send strategy.
#[derive(Debug)]
pub(crate) struct FanOutSend {
    lanes: Arc<FanOutLanes>,
    shared: Arc<FanOutShared>,
    config: FanOutConfig,
}

struct FanOutInner {
    /// [`FanOutConfig::mode`], unless the application inverted it.
    mode: FanOutMode,
    manual: manual::Manual,
    peers: FxHashMap<u64, FanOutPeer>,
    subscribe_all_count: usize,
}

impl std::fmt::Debug for FanOutInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FanOutInner")
            .field("peers", &self.peers.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct FanOutPeer {
    filter: filter::PeerFilterState,
    target: PeerOutbound,
    lane: Option<usize>,
    fanout_active: bool,
}

impl FanOutPeer {
    /// An active peer without a lane: the caller publishes to it directly.
    fn is_active_fallback(&self) -> bool {
        self.lane.is_none() && self.fanout_active
    }
}

impl FanOutInner {
    fn deactivate_fanout_peer(&mut self, peer_id: u64) -> bool {
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return false;
        };

        if !peer.fanout_active {
            return false;
        }

        peer.fanout_active = false;
        true
    }

    fn reactivate_fanout_peer(&mut self, peer_id: u64) -> bool {
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return false;
        };

        if peer.fanout_active {
            return false;
        }

        peer.fanout_active = true;
        true
    }
}

impl FanOutSend {
    /// Whether a peer with a full queue loses new messages rather than
    /// holding the publisher back.
    pub(crate) fn drops_when_full(&self) -> bool {
        self.lanes.mute_policy.get().is_lossy()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn shm_send_pool(&self) -> omq_shm::SendPool {
        self.lanes.shm_pool.clone()
    }

    pub(crate) fn new(
        socket_type: SocketType,
        options: &Options,
        mode: FanOutMode,
        io_pool: &crate::context::IoPoolHandle,
    ) -> Self {
        let mute_policy = fan_out_mute_policy(socket_type, options);
        let lanes = FanOutLanes::spawn(options, mode, mute_policy, io_pool);

        let shared = Arc::new(FanOutShared {
            lane_peer_count: AtomicUsize::new(0),
            fallback_peer_count: AtomicUsize::new(0),
            inner: Mutex::new(FanOutInner {
                mode,
                manual: manual::Manual::new(&options.libzmq),
                peers: FxHashMap::default(),
                subscribe_all_count: 0,
            }),
            publish: Mutex::new(()),
            generation: AtomicU64::new(0),
            changed: Arc::new(crate::engine::signal::StateSignal::new()),
            #[cfg(feature = "dart")]
            native_progress: Arc::new(crate::engine::signal::StateSignal::new()),
        });

        Self {
            lanes,
            shared,
            config: FanOutConfig {
                mode,
                compatibility: super::Compatibility::Native,
                #[cfg(feature = "dart")]
                native_pending_limit: options.send_queue_capacity(),
                #[cfg(feature = "dart")]
                native_peer_limit: options.dart.max_ready_peers,
            },
        }
    }

    /// Publish what follows to the peers without a matching subscription.
    pub(super) fn set_inverted(&self, inverted: bool) {
        let mode = FanOutMode::by_subscription(inverted);
        self.shared
            .inner
            .lock()
            .expect("fanout inner poisoned")
            .mode = mode;
        self.lanes.set_mode(mode);
    }

    /// Take the options for the manual mode of an XPUB.
    pub(super) fn set_manual(&self, options: &omq_proto::options::LibzmqOptions) {
        let mut inner = self.shared.inner.lock().expect("fanout inner poisoned");
        self.shared
            .update_manual(&mut inner, |manual| manual.set(options));
    }

    pub(super) fn set_compatibility(&mut self, compatibility: super::Compatibility) {
        self.config.compatibility = compatibility;
    }

    fn bump_generation(&self) {
        self.shared.bump_generation();
    }

    pub(crate) fn submitter(&self) -> Submitter {
        Submitter {
            data_lanes: crate::engine::data_inbox::SenderLanes::default(),
            lanes: self.lanes.clone(),
            shared: self.shared.clone(),
            config: self.config,
            send_count: Arc::new(AtomicU32::new(0)),
            #[cfg(feature = "dart")]
            native: Arc::new(Mutex::new(native::Cache::default())),
        }
    }

    pub(crate) fn connection_removed(&mut self, peer_id: u64) {
        let mut g = self.shared.inner.lock().expect("fanout inner poisoned");
        self.shared
            .update_manual(&mut g, |manual| manual.forget(peer_id));
        if let Some(peer) = g.peers.remove(&peer_id) {
            if peer.filter.is_subscribe_all() {
                g.subscribe_all_count = g.subscribe_all_count.saturating_sub(1);
            }

            if peer.lane.is_some() {
                self.shared.lane_peer_count.fetch_sub(1, Ordering::Release);
            } else {
                self.shared
                    .fallback_peer_count
                    .fetch_sub(1, Ordering::Release);
            }

            self.bump_generation();
            drop(g);

            if let Some(lane) = peer.lane {
                self.lanes.remove_peer(lane, peer_id);
            }
        }
    }

    pub(crate) fn peer_subscribe(
        &self,
        peer_id: u64,
        prefix: Bytes,
    ) -> Option<oneshot::Receiver<()>> {
        let lane = self.shared.change_subscription(peer_id, &prefix, true)?;

        self.lanes.send_subscribe(lane, peer_id, prefix)
    }

    pub(crate) fn send_to_peer(&self, lanes: &SenderLanes, peer_id: u64, message: Message) {
        let target = {
            let inner = self.shared.inner.lock().expect("fanout inner poisoned");
            inner.peers.get(&peer_id).map(|peer| peer.target.clone())
        };

        if let Some(target) = target {
            let _ = target.try_send_in(lanes, message, SendPreparation::Plain);
        }
    }

    /// The peer's registered prefixes, sorted, one entry per subscription.
    pub(crate) fn peer_subscriptions(&self, peer_id: u64) -> Vec<Bytes> {
        let g = self.shared.inner.lock().expect("fanout inner poisoned");
        g.peers
            .get(&peer_id)
            .map_or_else(Vec::new, |peer| peer.filter.prefixes())
    }

    pub(crate) fn peer_cancel(&self, peer_id: u64, prefix: &[u8]) {
        if let Some(lane) = self.shared.change_subscription(peer_id, prefix, false) {
            self.lanes
                .send_cancel(lane, peer_id, Bytes::copy_from_slice(prefix));
        }
    }

    pub(crate) fn peer_join(&self, peer_id: u64, group: &[u8]) {
        let group = Bytes::copy_from_slice(group);
        let join = |filter: &mut filter::PeerFilterState, _: &mut usize| filter.join(group.clone());
        let lane = self.shared.update_filter(peer_id, join);

        if let Some(lane) = lane {
            self.lanes.send_join(lane, peer_id, group);
        }
    }

    pub(crate) fn peer_leave(&self, peer_id: u64, group: &[u8]) {
        let leave = |filter: &mut filter::PeerFilterState, _: &mut usize| filter.leave(group);
        let lane = self.shared.update_filter(peer_id, leave);

        if let Some(lane) = lane {
            self.lanes
                .send_leave(lane, peer_id, Bytes::copy_from_slice(group));
        }
    }

    pub(crate) fn shutdown(&self) {
        self.lanes.shutdown();

        let mut g = self.shared.inner.lock().expect("fanout inner poisoned");
        let peers = std::mem::take(&mut g.peers);
        g.manual = manual::Manual::default();
        g.subscribe_all_count = 0;
        self.bump_generation();
        drop(g);
        drop(peers);

        self.shared.lane_peer_count.store(0, Ordering::Release);
        self.shared.fallback_peer_count.store(0, Ordering::Release);
    }

    /// A no-drop publication looks for the close under the publish lock, so it
    /// is either complete by now, or refused.
    pub(crate) fn stop_admission(&self) {
        let _publishing = self.shared.publish.lock().expect("fanout publish poisoned");
        self.lanes.stop_admission();
    }

    pub(crate) fn is_drained(&self) -> bool {
        let lanes_empty = self.lanes.is_empty();
        let g = self.shared.inner.lock().expect("fanout inner poisoned");
        lanes_empty && g.peers.values().all(|p| p.target.is_empty())
    }

    pub(crate) fn watch_close(&self, progress: &Arc<crate::engine::signal::StateSignal>) {
        self.lanes.watch_close(progress);
        let guard = self.shared.inner.lock().expect("fanout inner poisoned");

        for peer in guard.peers.values() {
            peer.target.watch_close(progress);
        }
    }
}

#[cfg(test)]
mod tests;
