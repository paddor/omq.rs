//! Publication from the calling thread: lanes for wire peers, direct queues
//! for the rest.

use std::sync::Arc;
#[cfg(feature = "dart")]
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

use smallvec::SmallVec;

use omq_proto::error::Result;
use omq_proto::message::Message;

use super::lane::{FanOutLanes, LaneAdmission};
#[cfg(feature = "dart")]
use super::native;
use super::{FanOutConfig, FanOutMode, FanOutMutePolicy, FanOutShared, fallback, filter};
use crate::engine::drop_later::DropLater;
use crate::routing::Compatibility;
use crate::routing::peer_outbound::PeerOutbound;

/// Yield every N sends to keep latency bounded. Scales down with peer
/// count and message size: fewer sends per yield when one send queues
/// more total work. isqrt gives sub-linear peer scaling; floor of 16
/// prevents over-yielding.
#[inline]
pub(super) fn yield_interval(peer_count: usize, msg_bytes: usize) -> u32 {
    if peer_count == 0 {
        return 1;
    }

    let n = (peer_count as u32).max(1);
    let peer_interval = (512 / n.isqrt()).max(16);
    let byte_interval = (256 * 1024 / msg_bytes.max(1)).clamp(16, 512) as u32;

    peer_interval.min(byte_interval)
}

#[derive(Debug)]
pub(crate) struct Submitter {
    pub(super) data_lanes: crate::engine::data_inbox::SenderLanes,
    pub(super) lanes: Arc<FanOutLanes>,
    pub(super) shared: Arc<FanOutShared>,
    pub(super) config: FanOutConfig,
    pub(super) send_count: Arc<AtomicU32>,
    #[cfg(feature = "dart")]
    pub(super) native: Arc<Mutex<native::Cache>>,
}

// Keep the existing small fallback list on the stack.
#[cfg_attr(feature = "dart", expect(clippy::large_enum_variant))]
enum FallbackTargets {
    Inline(SmallVec<[PeerOutbound; 8]>),
    #[cfg(feature = "dart")]
    Native(Arc<native::Snapshot>),
}

impl FallbackTargets {
    fn as_slice(&self) -> &[PeerOutbound] {
        match self {
            Self::Inline(targets) => targets,
            #[cfg(feature = "dart")]
            Self::Native(snapshot) => &snapshot.targets,
        }
    }
}

/// Where a publication goes.
struct Targets {
    /// The matching peers without a lane.
    fallback: FallbackTargets,
    has_lane_peers: bool,
    /// The one for all of them.
    policy: FanOutMutePolicy,
    /// Set if it is for one peer. The lanes have to select that one too.
    for_one: Option<ModeChange>,
}

struct ModeChange {
    during: FanOutMode,
    after: FanOutMode,
}

impl Clone for Submitter {
    fn clone(&self) -> Self {
        self.copy_with_lanes(self.data_lanes.clone())
    }
}

impl Submitter {
    #[inline]
    pub(super) fn mute_policy(&self) -> FanOutMutePolicy {
        self.lanes.mute_policy.get()
    }

    /// Let a subscriber with a full queue hold back the publisher from now on,
    /// or lose messages again.
    pub(crate) fn set_nodrop(&self, nodrop: bool) {
        {
            let mut inner = self.shared.inner.lock().expect("fanout inner poisoned");
            let policy = &self.lanes.mute_policy;
            if policy.nodrop.swap(nodrop, Ordering::Relaxed) == nodrop {
                return;
            }

            // Only a lossy policy skips a muted peer. A lane does the same
            // for its own peers.
            for peer in inner.peers.values_mut().filter(|peer| peer.lane.is_none()) {
                peer.fanout_active = true;
                if let PeerOutbound::Wire { slot, .. } = &peer.target {
                    slot.reset_fanout_active();
                }
            }

            self.shared.bump_generation();
        }

        self.lanes.apply_mute_policy();
    }

    fn try_admission(&self) -> LaneAdmission {
        if self.config.compatibility == Compatibility::Libzmq && self.mute_policy().is_lossy() {
            LaneAdmission::Drop
        } else {
            LaneAdmission::Backpressure
        }
    }

    pub(crate) fn clone_shared(&self) -> Self {
        #[allow(unused_mut)] // The native cache exists only with DART.
        let mut shared = self.copy_with_lanes(self.data_lanes.clone_shared());

        #[cfg(feature = "dart")]
        {
            shared.native = self.native.clone();
        }

        shared
    }

    pub(crate) fn shutdown(&self) {
        self.lanes.shutdown();
    }

    fn copy_with_lanes(&self, data_lanes: crate::engine::data_inbox::SenderLanes) -> Self {
        Self {
            data_lanes,
            lanes: self.lanes.clone(),
            shared: self.shared.clone(),
            config: self.config,
            send_count: self.send_count.clone(),
            #[cfg(feature = "dart")]
            native: Arc::new(Mutex::new(native::Cache::default())),
        }
    }

    fn deactivate_target(&self, target: &PeerOutbound) {
        self.shared
            .deactivate_target(target, &self.lanes.mute_policy);
    }

    fn select_targets(&self, topic: &[u8], group: Option<&[u8]>) -> Targets {
        let g = self.shared.inner.lock().expect("fanout inner poisoned");
        let policy = self.mute_policy();
        #[cfg(feature = "dart")]
        if let Some((targets, has_lane_peers)) = self.native_targets(&g) {
            return Targets {
                fallback: FallbackTargets::Native(targets),
                has_lane_peers,
                policy,
                for_one: None,
            };
        }

        let for_one = g.manual.next_mode(g.mode);
        let mode = for_one.unwrap_or(g.mode);
        let all_subscribe_all =
            filter::all_peers_subscribe_all(mode, g.subscribe_all_count, g.peers.len());

        let mut targets = SmallVec::new();
        for (peer_id, peer) in &g.peers {
            if peer.is_active_fallback()
                && (all_subscribe_all
                    || filter::peer_matches(mode, (*peer_id, &peer.filter), topic, group))
            {
                targets.push(peer.target.bind(&self.data_lanes));
            }
        }

        Targets {
            fallback: FallbackTargets::Inline(targets),
            has_lane_peers: g.peers.values().any(|peer| peer.lane.is_some()),
            policy,
            for_one: for_one.map(|only| ModeChange {
                during: only,
                after: g.mode,
            }),
        }
    }

    fn try_dispatch_raw(
        &self,
        msg: &Message,
        group: Option<&[u8]>,
        admission: LaneAdmission,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        let topic = filter::first_frame_slice(msg);
        let targets = self.select_targets(topic, group);
        match &targets.for_one {
            Some(mode) => self.try_dispatch_to_one(msg, &targets, mode, admission),
            None => self.try_dispatch_to(msg, &targets, admission),
        }
    }

    #[cold]
    fn try_dispatch_to_one(
        &self,
        msg: &Message,
        targets: &Targets,
        mode: &ModeChange,
        admission: LaneAdmission,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        self.lanes.set_mode(mode.during);
        let result = self.try_dispatch_to(msg, targets, admission);
        self.lanes.set_mode(mode.after);

        if result.is_ok() {
            let mut inner = self.shared.inner.lock().expect("fanout inner poisoned");
            self.shared
                .update_manual(&mut inner, super::manual::Manual::published);
        }

        result
    }

    fn try_dispatch_to(
        &self,
        msg: &Message,
        targets: &Targets,
        admission: LaneAdmission,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        let has_lane_peers = targets.has_lane_peers;
        let fallback_targets = targets.fallback.as_slice();

        #[cfg(feature = "dart")]
        for target in fallback_targets {
            target
                .validate_dart(msg, false)
                .map_err(omq_proto::TrySendError::Error)?;
        }

        if targets.policy == FanOutMutePolicy::Block {
            return self.try_dispatch_blocking(msg, &targets.fallback, has_lane_peers, admission);
        }

        // A failed lane admission must leave fallback peers untouched so the
        // caller can retry the complete publication without duplicates.
        if has_lane_peers {
            self.lanes.try_dispatch(msg.clone(), admission)?;
        }

        if !fallback_targets.is_empty() {
            self.publish_fallback_lossy(fallback_targets, msg, targets.policy);
        }

        Ok(())
    }

    /// No-drop publication: reserve every fallback peer under the publish
    /// lock before any queue changes, or report `Full`.
    fn try_dispatch_blocking(
        &self,
        msg: &Message,
        targets: &FallbackTargets,
        has_lane_peers: bool,
        admission: LaneAdmission,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        let fallback_targets = targets.as_slice();
        let _later = DropLater::begin();
        let _publishing = self.shared.publish.lock().expect("fanout publish poisoned");
        if self.lanes.admission_closed() {
            return Err(omq_proto::error::TrySendError::Closed);
        }

        #[cfg(feature = "dart")]
        if matches!(targets, FallbackTargets::Native(_)) {
            let published = self
                .native
                .lock()
                .expect("native fanout cache poisoned")
                .publish(fallback_targets, msg, || {
                    if has_lane_peers {
                        self.lanes.try_dispatch(msg.clone(), admission)?;
                    }

                    Ok(())
                })?;

            return if published {
                Ok(())
            } else {
                Err(omq_proto::TrySendError::Full(msg.clone()))
            };
        }

        let Some(permits) = fallback::try_reserve_targets(fallback_targets) else {
            return Err(omq_proto::error::TrySendError::Full(msg.clone()));
        };

        if has_lane_peers {
            self.lanes.try_dispatch(msg.clone(), admission)?;
        }

        for permit in permits {
            permit.send(msg.clone());
        }

        Ok(())
    }

    /// `Closed` means that a peer did not get the message because the socket
    /// closed first.
    async fn dispatch_raw(
        &self,
        lanes: &FanOutLanes,
        msg: &Message,
        group: Option<&[u8]>,
    ) -> Result<()> {
        // Fast path: no fallback peers, push raw message directly to lanes.
        if self.shared.fallback_peer_count.load(Ordering::Relaxed) == 0 {
            let lane_count = self.shared.lane_peer_count.load(Ordering::Acquire);
            let accepted = lane_count == 0 || lanes.dispatch(msg.clone()).await;
            return accepted.then_some(()).ok_or(omq_proto::Error::Closed);
        }

        let topic = filter::first_frame_slice(msg);
        let Targets {
            fallback: targets,
            has_lane_peers,
            policy,
            for_one,
        } = self.select_targets(topic, group);
        if for_one.is_some() {
            return self.dispatch_to_one(msg).await;
        }

        let fallback_targets = targets.as_slice();

        #[cfg(feature = "dart")]
        for target in fallback_targets {
            target.validate_dart(msg, false)?;
        }

        if policy == FanOutMutePolicy::Block {
            let accepted = self
                .dispatch_raw_blocking(lanes, msg, &targets, has_lane_peers)
                .await;
            return accepted.then_some(()).ok_or(omq_proto::Error::Closed);
        }

        if !fallback_targets.is_empty() {
            self.publish_fallback_lossy(fallback_targets, msg, policy);
        }

        let accepted = !has_lane_peers || lanes.dispatch(msg.clone()).await;
        accepted.then_some(()).ok_or(omq_proto::Error::Closed)
    }

    /// Wait for space as often as it takes to publish to one peer at once.
    #[cold]
    async fn dispatch_to_one(&self, msg: &Message) -> Result<()> {
        while crate::routing::unsent(self.try_send_for_send(msg.clone()))?.is_some() {
            self.wait_send_ready().await;
        }

        Ok(())
    }

    /// Every fallback peer usually has space. Publish to them at once and
    /// only set up per-peer waits when one is full. Lane peers proceed
    /// concurrently with those waits. `false` if admission stopped first.
    ///
    /// Known limit: fallback peers get `msg` before the lanes have space. When
    /// a subscriber moves from one of them to a lane during that wait, it gets
    /// `msg` twice, but nothing else. To reserve lane space first would make a
    /// stuck lane hold up the fallback peers.
    async fn dispatch_raw_blocking(
        &self,
        lanes: &FanOutLanes,
        msg: &Message,
        targets: &FallbackTargets,
        has_lane_peers: bool,
    ) -> bool {
        let fallback_targets = targets.as_slice();
        let published = {
            let _later = DropLater::begin();
            let _publishing = self.shared.publish.lock().expect("fanout publish poisoned");
            if self.lanes.admission_closed() {
                return false;
            }

            #[cfg(feature = "dart")]
            if matches!(targets, FallbackTargets::Native(_)) {
                self.native
                    .lock()
                    .expect("native fanout cache poisoned")
                    .publish(fallback_targets, msg, || Ok(()))
                    .expect("no lane reservation during fallback publication")
            } else {
                Self::publish_fallback(fallback_targets, msg)
            }

            #[cfg(not(feature = "dart"))]
            Self::publish_fallback(fallback_targets, msg)
        };

        let native = async { !has_lane_peers || lanes.dispatch(msg.clone()).await };
        if published {
            return native.await;
        }

        let fallback = async {
            #[cfg(feature = "dart")]
            if let FallbackTargets::Native(snapshot) = targets {
                return self.dispatch_native_blocking(snapshot, msg).await;
            }

            fallback::dispatch_blocking(fallback_targets, msg, lanes, &self.shared.publish).await
        };

        let (fallback, native) = tokio::join!(fallback, native);
        fallback && native
    }

    /// Publish to fallback peers under a lossy policy; full peers drop.
    fn publish_fallback_lossy(
        &self,
        targets: &[PeerOutbound],
        msg: &Message,
        policy: FanOutMutePolicy,
    ) {
        let publication = fallback::FallbackPublication {
            targets,
            msg,
            policy,
        };
        publication.dispatch(&mut |target| self.deactivate_target(target));
    }

    fn publish_fallback(targets: &[PeerOutbound], msg: &Message) -> bool {
        if let Some(reserved) = fallback::try_reserve_targets(targets) {
            for peer in reserved {
                peer.send(msg.clone());
            }

            true
        } else {
            false
        }
    }

    async fn maybe_yield(&self, target_count: usize, msg_bytes: usize) {
        let interval = yield_interval(target_count, msg_bytes);
        if self.send_count.fetch_add(1, Ordering::Relaxed) % interval == interval - 1 {
            tokio::task::yield_now().await;
        }
    }

    fn blocked_fallback(&self) -> Option<PeerOutbound> {
        if self.mute_policy().is_lossy()
            || self.shared.fallback_peer_count.load(Ordering::Acquire) == 0
        {
            return None;
        }

        let peers = self.shared.inner.lock().expect("fanout inner poisoned");
        peers
            .peers
            .values()
            .filter(|peer| peer.is_active_fallback())
            .map(|peer| peer.target.bind(&self.data_lanes))
            .find(|target| !target.send_ready())
    }

    /// Native admission requires every active lane to have space. No-drop
    /// additionally requires fallback capacity, before topic matching.
    pub(crate) fn send_ready(&self) -> bool {
        self.try_admission() == LaneAdmission::Drop
            || self.lanes.admission_closed()
            || ((self.shared.lane_peer_count.load(Ordering::Acquire) == 0
                || self.lanes.dispatch_space().0)
                && self.blocked_fallback().is_none())
    }

    pub(crate) async fn wait_send_ready(&self) {
        loop {
            if self.try_admission() == LaneAdmission::Drop {
                return;
            }

            let (_, space) = self.lanes.dispatch_space();
            // Observe membership and lane releases before choosing a peer.
            // Removal must wake us even if its retained queue stays full.
            let changed = crate::engine::signal::any_changed([self.shared.changed.clone(), space]);
            let blocked = self.blocked_fallback();

            if self.lanes.admission_closed()
                || (blocked.is_none()
                    && (self.shared.lane_peer_count.load(Ordering::Acquire) == 0
                        || self.lanes.dispatch_space().0))
            {
                return;
            }

            tokio::select! {
                () = changed.wait() => {},
                () = async { blocked.as_ref().unwrap().wait_capacity().await },
                    if blocked.is_some() => {},
            }
        }
    }

    pub(crate) fn try_send(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        self.try_send_with_admission(msg, self.try_admission())
    }

    pub(crate) fn try_send_for_send(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        self.try_send_with_admission(msg, self.mute_policy().lane_admission())
    }

    fn try_send_with_admission(
        &self,
        msg: Message,
        admission: LaneAdmission,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        if self.lanes.admission_closed() {
            return Err(omq_proto::error::TrySendError::Closed);
        }

        let group = filter::prepare(self.config.mode, &msg)
            .map_err(omq_proto::error::TrySendError::Error)?;

        // Fast path: no fallback peers, the lanes take the message itself.
        if self.shared.fallback_peer_count.load(Ordering::Relaxed) == 0 {
            if self.shared.lane_peer_count.load(Ordering::Acquire) == 0 {
                return Ok(());
            }

            return self.lanes.try_dispatch(msg, admission);
        }

        match self.try_dispatch_raw(&msg, group, admission) {
            Err(omq_proto::TrySendError::Full(_)) => Err(omq_proto::TrySendError::Full(msg)),
            result => result,
        }
    }

    /// Publish at once if every peer has space and no yield is due. Returns
    /// the message when the caller must await [`send`](Self::send).
    ///
    /// Not inlined: other socket types share the caller, and it slowed down
    /// ROUTER sends over inproc.
    #[inline(never)]
    pub(crate) fn send_now(&self, msg: Message) -> Result<Option<Message>> {
        let interval = yield_interval(self.peer_count(), msg.byte_len());
        if self.send_count.load(Ordering::Relaxed) % interval == interval - 1 {
            return Ok(Some(msg));
        }

        let unsent = crate::routing::unsent(self.try_send_for_send(msg))?;
        if unsent.is_none() {
            self.send_count.fetch_add(1, Ordering::Relaxed);
        }

        Ok(unsent)
    }

    fn peer_count(&self) -> usize {
        self.shared.lane_peer_count.load(Ordering::Relaxed)
            + self.shared.fallback_peer_count.load(Ordering::Relaxed)
    }

    pub(crate) async fn send(&self, msg: Message) -> Result<()> {
        if self.lanes.admission_closed() {
            return Err(omq_proto::Error::Closed);
        }

        let group = filter::prepare(self.config.mode, &msg)?;
        let msg_bytes = msg.byte_len();

        self.dispatch_raw(&self.lanes, &msg, group).await?;
        self.maybe_yield(self.peer_count(), msg_bytes).await;

        Ok(())
    }
}
