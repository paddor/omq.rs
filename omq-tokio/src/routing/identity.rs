//! Identity-based routing for ROUTER, REP, PEER, STREAM, plus SERVER's
//! opaque numeric routing IDs.
//!
//! Each peer is keyed by `(identity, connection_id)`; the identity-to-peer
//! map holds the LATEST `peer_id` for a given identity, so a reconnect
//! replaces the stale entry without leaking the old peer state.
//!
//! Identity send: the first user frame identifies a peer. SERVER instead
//! looks up the peer directly from `Message::routing_id`. If no match:
//! - STREAM or `router_mandatory = true` -> `Error::Unroutable`.
//! - otherwise silently drop (libzmq default).
//!
//! Identity recv prepends the peer identity. SERVER bypasses this path and
//! attaches routing metadata in the connection driver.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use rustc_hash::FxHashMap;

use bytes::Bytes;

use crate::engine::drop_later::DropLater;
use crate::engine::send_pipe::SendPreparation;
use crate::engine::signal::StateSignal;
use crate::engine::{ActorPeerDriverHandle, SendPipeError, SendPipeProducer};
use crate::routing::peer_outbound::PeerOutbound;
use crate::routing::{RepEnvelope, rep_reply_with_envelope};
use omq_proto::error::{Error, Result, TrySendError};
use omq_proto::message::{MAX_INLINE_PAYLOAD, Message};
use omq_proto::options::Options;
use omq_proto::proto::SocketType;

mod peer;
mod target;
mod wait;

use target::PeerTarget;

enum SendRetry {
    Full(Message, Option<Arc<StateSignal>>),
}

/// Send form handed to `Submitter::deliver`.
#[derive(Clone, Copy)]
enum RoutedSend {
    /// `try_send`: the identity is still the first frame. Its callers never
    /// wait, so a full peer reports no space signal.
    Envelope,
    /// `try_send_to`: the body after its identity. A full peer reports its
    /// space signal for blocking retries.
    Body,
}

#[derive(Debug, Clone)]
pub(crate) struct Submitter {
    data_lanes: crate::engine::data_inbox::SenderLanes,
    inner: Arc<Mutex<IdentityInner>>,
    changed: Arc<StateSignal>,
    /// Shared with [`IdentitySend`]. A C socket changes it while it runs.
    router_mandatory: Arc<AtomicBool>,
    socket_type: SocketType,
    peer: Option<Arc<peer::PeerRoutes>>,
    lanes: peer::SenderLanes,
}

impl Submitter {
    pub(crate) fn set_router_mandatory(&self, mandatory: bool) {
        self.router_mandatory.store(mandatory, Ordering::Relaxed);
        // A sender that waits for space may drop its message now.
        self.changed.notify_changed();
    }

    fn rejects_unroutable(&self) -> bool {
        self.router_mandatory.load(Ordering::Relaxed) || self.socket_type == SocketType::Stream
    }

    /// Whether a message to `identity` can be sent now. Always, when the socket
    /// drops what it cannot send.
    pub(crate) fn check_route(&self, identity: &[u8]) -> Result<()> {
        if !self.rejects_unroutable() {
            return Ok(());
        }

        let mut state = self.lock_open()?;
        let peer_id = state.route_id(identity).ok_or(Error::Unroutable)?;
        let peer = state.peers.get_mut(&peer_id).ok_or(Error::Unroutable)?;

        if peer.target.can_accept(&self.data_lanes) {
            Ok(())
        } else if peer.target.is_alive() {
            Err(Error::WouldBlock)
        } else {
            Err(Error::Unroutable)
        }
    }

    pub(crate) fn clone_shared(&self) -> Self {
        Self {
            data_lanes: self.data_lanes.clone_shared(),
            inner: self.inner.clone(),
            changed: self.changed.clone(),
            router_mandatory: self.router_mandatory.clone(),
            socket_type: self.socket_type,
            peer: self.peer.clone(),
            lanes: self.lanes.clone_shared(),
        }
    }

    pub(crate) fn shutdown(&self) {
        if let Some(peer) = &self.peer {
            peer.shutdown();
            return;
        }

        drop(self.inner.lock().expect("identity inner poisoned").close());
    }

    pub(crate) fn try_send(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        let identity = msg.part_slice(0);
        // The send drops the identity frame under a lock. Bytes that can belong
        // to the application last longer.
        let _owned = identity
            .filter(|identity| identity.len() > MAX_INLINE_PAYLOAD)
            .and_then(|_| msg.part_bytes(0));

        if let Some(peer) = &self.peer {
            return peer.try_send(msg, &self.router_mandatory, &self.lanes);
        }

        let Some(identity) = identity else {
            return Err(TrySendError::Error(Error::Unroutable));
        };

        let Ok(g) = self.lock_open() else {
            return Err(TrySendError::Closed);
        };

        let routed = match g.route_id(identity) {
            Some(id) => self.deliver(g, id, msg, RoutedSend::Envelope),
            None => self.unroutable(),
        };

        into_try_send(routed)
    }

    pub(crate) async fn send(&self, mut msg: Message) -> Result<()> {
        if msg.is_empty() {
            return Err(Error::Unroutable);
        }

        let identity = msg.pop_front_payload().expect("nonempty message");
        self.send_to(identity.as_slice(), msg).await
    }

    pub(crate) async fn send_to(&self, identity: &[u8], msg: Message) -> Result<()> {
        let mut retry = self.try_send_to(identity, msg)?;
        loop {
            match retry {
                Ok(()) => return Ok(()),
                Err(SendRetry::Full(returned, space)) => {
                    retry = self.retry_full(identity, returned, space).await?;
                }
            }
        }
    }

    pub(crate) fn try_send_to_message(
        &self,
        identity: &[u8],
        msg: Message,
    ) -> core::result::Result<(), TrySendError> {
        into_try_send(self.try_send_to(identity, msg))
    }

    async fn retry_full(
        &self,
        identity: &[u8],
        msg: Message,
        space: Option<Arc<StateSignal>>,
    ) -> Result<core::result::Result<(), SendRetry>> {
        retry_full(|msg| self.try_send_to(identity, msg), msg, space).await
    }

    async fn retry_server_full(
        &self,
        peer_id: u64,
        msg: Message,
        space: Option<Arc<StateSignal>>,
    ) -> Result<core::result::Result<(), SendRetry>> {
        retry_full(|msg| self.try_send_server_to(peer_id, msg), msg, space).await
    }

    pub(crate) async fn send_server(&self, mut msg: Message) -> Result<()> {
        let routing_id = take_server_routing_id(&mut msg)?;
        let peer_id = u64::from(routing_id - 1);
        let mut retry = self.try_send_server_to(peer_id, msg)?;

        while let Err(SendRetry::Full(returned, space)) = retry {
            retry = self.retry_server_full(peer_id, returned, space).await?;
        }

        Ok(())
    }

    pub(crate) fn try_send_server(
        &self,
        mut msg: Message,
    ) -> core::result::Result<(), TrySendError> {
        let retry = msg.clone();
        let routing_id = take_server_routing_id(&mut msg).map_err(TrySendError::Error)?;
        let peer_id = u64::from(routing_id - 1);

        match self
            .try_send_server_to(peer_id, msg)
            .map_err(TrySendError::Error)?
        {
            Ok(()) => Ok(()),
            Err(SendRetry::Full(_, _)) => Err(TrySendError::Full(retry)),
        }
    }

    /// Send a reply to `peer_id`. As in libzmq, it is lost when the peer has
    /// left or its queue is full, so a client that does not read its replies
    /// never stops the others.
    pub(crate) fn send_rep(
        &self,
        peer_id: u64,
        envelope: &RepEnvelope,
        body: Message,
    ) -> core::result::Result<(), TrySendError> {
        let reply = rep_reply_with_envelope(envelope, body);
        let _later;
        let mut g = self.inner.lock().expect("identity inner poisoned");
        let closed = g.closed;
        if g.discards {
            _later = DropLater::begin();
        }

        let sent = match g.peers.get_mut(&peer_id) {
            Some(peer) => peer.target.try_send(reply, &self.data_lanes),
            None => Err(SendPipeError::Closed(reply)),
        };

        // Payload owners may reenter routing when a lost reply is dropped.
        drop(g);

        match sent {
            #[cfg(feature = "dart")]
            Err(SendPipeError::Invalid(error)) => Err(TrySendError::Error(error)),
            Err(SendPipeError::Closed(_)) if closed => Err(TrySendError::Closed),
            Ok(()) | Err(SendPipeError::Full(_) | SendPipeError::Closed(_)) => Ok(()),
        }
    }

    fn try_send_to(
        &self,
        identity: &[u8],
        msg: Message,
    ) -> Result<core::result::Result<(), SendRetry>> {
        if let Some(peer) = &self.peer {
            return peer.try_send_to(identity, msg, &self.router_mandatory, &self.lanes);
        }

        let g = self.lock_open()?;
        match g.route_id(identity) {
            Some(id) => self.deliver(g, id, msg, RoutedSend::Body),
            None => self.unroutable(),
        }
    }

    /// Offer `msg` to peer `id`. A full peer drops it when the socket drops on
    /// full; a closed peer leaves the table.
    #[inline]
    fn deliver(
        &self,
        g: MutexGuard<'_, IdentityInner>,
        id: u64,
        msg: Message,
        form: RoutedSend,
    ) -> Result<core::result::Result<(), SendRetry>> {
        let _later = g.discards.then(DropLater::begin);
        // Behind that, so that the lock ends first.
        let mut g = g;
        let Some(peer) = g.peers.get_mut(&id) else {
            return self.unroutable();
        };

        let preparation = match form {
            RoutedSend::Envelope => SendPreparation::StripIdentity,
            RoutedSend::Body => SendPreparation::Plain,
        };

        match peer
            .target
            .try_send_prepared(msg, preparation, &self.data_lanes)
        {
            Ok(()) => Ok(Ok(())),
            Err(SendPipeError::Full(returned))
                if drops_when_full(self.socket_type, &self.router_mandatory) =>
            {
                // Payload owners may reenter routing when dropped.
                drop(g);
                drop(returned);

                Ok(Ok(()))
            }
            Err(SendPipeError::Closed(returned)) => {
                let peer = g.remove_peer(id);
                drop(g);
                drop((peer, returned));

                self.unroutable()
            }
            #[cfg(feature = "dart")]
            Err(SendPipeError::Invalid(error)) => Err(error),
            Err(SendPipeError::Full(returned)) => {
                let space = match form {
                    RoutedSend::Envelope => None,
                    RoutedSend::Body => peer.target.space_available(),
                };

                Ok(Err(SendRetry::Full(returned, space)))
            }
        }
    }

    /// An unknown route fails only when unroutable sends are rejected.
    #[inline]
    fn unroutable(&self) -> Result<core::result::Result<(), SendRetry>> {
        if self.rejects_unroutable() {
            Err(Error::Unroutable)
        } else {
            Ok(Ok(()))
        }
    }

    /// The routing table, or `Error::Closed` once the socket closed.
    #[inline]
    fn lock_open(&self) -> Result<MutexGuard<'_, IdentityInner>> {
        let g = self.inner.lock().expect("identity inner poisoned");
        if g.closed {
            return Err(Error::Closed);
        }

        Ok(g)
    }

    fn try_send_server_to(
        &self,
        peer_id: u64,
        msg: Message,
    ) -> Result<core::result::Result<(), SendRetry>> {
        let _later;
        let mut g = self.lock_open()?;
        if g.discards {
            _later = DropLater::begin();
        }

        let Some(peer) = g.peers.get_mut(&peer_id) else {
            return Err(Error::Unroutable);
        };

        match peer.target.try_send(msg, &self.data_lanes) {
            Ok(()) => Ok(Ok(())),
            Err(SendPipeError::Closed(returned)) => {
                drop(g);
                drop(returned);

                Err(Error::Unroutable)
            }
            #[cfg(feature = "dart")]
            Err(SendPipeError::Invalid(error)) => Err(error),
            Err(SendPipeError::Full(returned)) => {
                let space = peer.target.space_available();
                Ok(Err(SendRetry::Full(returned, space)))
            }
        }
    }
}

/// Whether a message to a peer with a full queue is lost.
fn drops_when_full(socket_type: SocketType, router_mandatory: &AtomicBool) -> bool {
    match socket_type {
        SocketType::Router => !router_mandatory.load(Ordering::Relaxed),
        SocketType::Rep => true,
        _ => false,
    }
}

/// Maps a routed send result to the `try_send` error shape.
#[inline]
fn into_try_send(
    routed: Result<core::result::Result<(), SendRetry>>,
) -> core::result::Result<(), TrySendError> {
    match routed {
        Ok(Ok(())) => Ok(()),
        Ok(Err(SendRetry::Full(msg, _))) => Err(TrySendError::Full(msg)),
        Err(Error::Closed) => Err(TrySendError::Closed),
        Err(error) => Err(TrySendError::Error(error)),
    }
}

/// Waits for `space` to change after a full send, then retries once.
async fn retry_full(
    try_send: impl Fn(Message) -> Result<core::result::Result<(), SendRetry>>,
    msg: Message,
    space: Option<Arc<StateSignal>>,
) -> Result<core::result::Result<(), SendRetry>> {
    let Some(space) = space else {
        tokio::task::yield_now().await;
        return try_send(msg);
    };

    let seen = space.generation();
    let changed = space.changed_after(seen);
    tokio::pin!(changed);

    let Err(SendRetry::Full(returned, next_space)) = try_send(msg)? else {
        return Ok(Ok(()));
    };

    if !next_space
        .as_ref()
        .is_some_and(|next| Arc::ptr_eq(&space, next))
    {
        // Handover may have notified the old queue before we captured its
        // generation. Never wait there after retrying a replacement queue.
        tokio::task::yield_now().await;

        return Ok(Err(SendRetry::Full(returned, next_space)));
    }

    changed.await;
    try_send(returned)
}

fn take_server_routing_id(msg: &mut Message) -> Result<u32> {
    if msg.len() != 1 {
        return Err(Error::Protocol(format!(
            "SERVER socket requires a single-part message (got {})",
            msg.len()
        )));
    }

    msg.take_routing_id()
        .filter(|routing_id| *routing_id != 0)
        .ok_or_else(|| Error::Protocol("SERVER socket requires a routing ID".into()))
}

#[derive(Debug)]
pub(crate) struct IdentitySend {
    inner: Arc<Mutex<IdentityInner>>,
    /// Peer table changes, for send readiness waits.
    changed: Arc<StateSignal>,
    router_mandatory: Arc<AtomicBool>,
    socket_type: SocketType,
    latency_profile: bool,
    rep_latency: bool,
    peer: Option<Arc<peer::PeerRoutes>>,
}

#[derive(Debug)]
struct IdentityInner {
    peers: FxHashMap<u64, IdentityPeer>,
    identity_to_peer: FxHashMap<Bytes, u64>,
    closed: bool,
    /// Whether a peer [`discards`](PeerTarget::discards).
    discards: bool,
}

impl IdentityInner {
    /// The latest peer for `identity`.
    fn route_id(&self, identity: &[u8]) -> Option<u64> {
        self.identity_to_peer.get(identity).copied()
    }

    /// The connect route that has `identity`, if it waits for a connection. A
    /// ROUTER keys only those by their route.
    fn take_waiting_route(
        &mut self,
        identity: &[u8],
        socket_type: SocketType,
    ) -> Option<IdentityPeer> {
        let id = self.route_id(identity)?;
        let waits = socket_type == SocketType::Stream || self.peers.get(&id)?.route == Some(id);
        waits.then(|| self.peers.remove(&id)).flatten()
    }

    /// Returns the peer, to be dropped without the lock. Its messages end with
    /// it, which can run code of the application.
    #[must_use]
    fn remove_peer(&mut self, peer_id: u64) -> Option<IdentityPeer> {
        let peer = self.peers.remove(&peer_id)?;
        if self.identity_to_peer.get(&peer.identity) == Some(&peer_id) {
            self.identity_to_peer.remove(&peer.identity);
        }

        Some(peer)
    }

    /// Take no more messages. Returns the peers, as [`Self::remove_peer`].
    #[must_use]
    fn close(&mut self) -> FxHashMap<u64, IdentityPeer> {
        self.closed = true;
        self.identity_to_peer.clear();
        std::mem::take(&mut self.peers)
    }
}

#[derive(Debug)]
struct IdentityPeer {
    identity: Bytes,
    target: PeerTarget,
    /// The connect route of a ROUTER that has its identity from the
    /// application. Its queue outlives the connection.
    route: Option<u64>,
}

impl IdentityPeer {
    fn into_route_pipe(self) -> Option<SendPipeProducer> {
        self.route?;
        self.target.into_pipe()
    }
}

impl IdentitySend {
    /// Route sends to `identity` into the pipe of a connect route, before it
    /// has a connection.
    pub(crate) fn insert_connect_pipe(
        &mut self,
        route_id: u64,
        identity: Bytes,
        tx: SendPipeProducer,
    ) {
        let peer = IdentityPeer {
            identity: identity.clone(),
            target: PeerTarget::Pipe(tx),
            route: (self.socket_type == SocketType::Router).then_some(route_id),
        };
        let mut state = self.inner.lock().expect("identity inner poisoned");
        state.identity_to_peer.insert(identity, route_id);
        let replaced = state.peers.insert(route_id, peer);
        drop(state);
        self.changed.notify_changed();
        drop(replaced);
    }

    /// Stop routing into the pipe of a connect route, with or without a
    /// connection, and hand back its producer. A peer of a STREAM keeps it.
    pub(crate) fn take_connect_pipe(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        if self.socket_type != SocketType::Router {
            return None;
        }

        let mut g = self.inner.lock().expect("identity inner poisoned");
        let (&id, _) = g.peers.iter().find(|(_, p)| p.route == Some(route_id))?;
        let removed = g.remove_peer(id);
        drop(g);
        self.changed.notify_changed();
        removed.and_then(IdentityPeer::into_route_pipe)
    }

    pub(crate) fn new(socket_type: SocketType, options: &Options) -> Self {
        // REP matches the socket's latency gate; CURVE peers use send pipes.
        let latency_profile = if socket_type == SocketType::Rep {
            crate::socket::latency_profile(socket_type, options)
        } else {
            crate::socket::effective_workload(socket_type, options)
                == omq_proto::WorkloadProfile::Latency
        };

        Self {
            inner: Arc::new(Mutex::new(IdentityInner {
                peers: FxHashMap::default(),
                identity_to_peer: FxHashMap::default(),
                closed: false,
                discards: false,
            })),
            changed: Arc::new(StateSignal::new()),
            router_mandatory: Arc::new(AtomicBool::new(options.router_mandatory)),
            socket_type,
            latency_profile,
            rep_latency: socket_type == SocketType::Rep && latency_profile,
            peer: (socket_type == SocketType::Peer).then(|| Arc::new(peer::PeerRoutes::new())),
        }
    }

    pub(crate) fn submitter(&self) -> Submitter {
        Submitter {
            data_lanes: crate::engine::data_inbox::SenderLanes::default(),
            inner: self.inner.clone(),
            changed: self.changed.clone(),
            router_mandatory: self.router_mandatory.clone(),
            socket_type: self.socket_type,
            peer: self.peer.clone(),
            lanes: peer::SenderLanes::default(),
        }
    }

    pub(crate) fn needs_peer_send_pipe(&self) -> bool {
        self.peer.is_some() || !self.latency_profile
    }

    pub(crate) fn needs_transmit_slot(&self) -> bool {
        self.latency_profile
    }

    /// Whether a message to a peer with a full queue is lost.
    pub(crate) fn drops_when_full(&self) -> bool {
        drops_when_full(self.socket_type, &self.router_mandatory)
    }

    pub(crate) fn supports_inproc_direct(&self) -> bool {
        self.peer.is_none()
    }

    #[expect(clippy::needless_pass_by_value)]
    pub(crate) fn connection_added(
        &mut self,
        peer_id: u64,
        handle: ActorPeerDriverHandle,
        identity: Bytes,
        is_inproc: bool,
    ) -> Option<SendPipeProducer> {
        let direct = handle.routes.inproc.is_some();
        let mut target = if self.latency_profile && self.peer.is_none() {
            PeerTarget::Direct(PeerOutbound::from_handle(&handle))
        } else if let Some(ref pipe_handle) = handle.routes.send_pipe {
            if let Some(pipe) = pipe_handle.lock().expect("identity send pipe").take() {
                if self.rep_latency && is_inproc {
                    PeerTarget::RepInproc(pipe)
                } else {
                    PeerTarget::Pipe(pipe)
                }
            } else {
                PeerTarget::Inbox(handle.data_inbox.clone())
            }
        } else {
            PeerTarget::Inbox(handle.data_inbox.clone())
        };

        if let Some(peer) = &self.peer {
            peer.insert(peer_id, identity, target);
            return None;
        }

        let mut g = self.inner.lock().expect("identity inner poisoned");
        // A connect route that has a pipe already owns its producer. Its queued
        // prefix and capacity must survive attachment to the driver. A direct
        // inproc connection has taken over what the pipe holds.
        let pending = g.take_waiting_route(&identity, self.socket_type);
        let route = pending.as_ref().and_then(|pending| pending.route);
        let mut replaced = pending.map(|pending| pending.target);
        if !direct && let Some(pending) = replaced.take() {
            target = pending;
        }

        g.discards |= target.discards();
        g.peers.insert(
            peer_id,
            IdentityPeer {
                identity: identity.clone(),
                target,
                route,
            },
        );

        if let Some(previous) = g.identity_to_peer.insert(identity, peer_id)
            && previous != peer_id
            && let Some(signal) = g
                .peers
                .get(&previous)
                .and_then(|peer| peer.target.space_available())
        {
            signal.notify_changed();
        }

        drop(g);
        self.changed.notify_changed();
        replaced.and_then(PeerTarget::into_pipe)
    }

    /// Returns the producer of a route whose queue outlives the connection.
    pub(crate) fn connection_removed(&mut self, peer_id: u64) -> Option<SendPipeProducer> {
        if let Some(peer) = &self.peer {
            peer.remove(peer_id);
            return None;
        }

        let mut g = self.inner.lock().expect("identity inner poisoned");
        let removed = g.remove_peer(peer_id);
        drop(g);
        self.changed.notify_changed();
        removed.and_then(IdentityPeer::into_route_pipe)
    }

    pub(crate) fn peer_for_identity(&self, identity: &Bytes) -> Option<u64> {
        if let Some(peer) = &self.peer {
            return peer.peer_for_identity(identity);
        }

        let g = self.inner.lock().expect("identity inner poisoned");
        g.route_id(identity)
    }

    pub(crate) fn shutdown(&self) {
        if let Some(peer) = &self.peer {
            peer.shutdown();
            return;
        }

        let peers = self.inner.lock().expect("identity inner poisoned").close();
        self.changed.notify_changed();
        drop(peers);
    }

    pub(crate) fn stop_admission(&self) {
        if let Some(peer) = &self.peer {
            peer.stop_admission();
            return;
        }

        let mut state = self.inner.lock().expect("identity inner poisoned");
        state.closed = true;

        for peer in state.peers.values() {
            if let Some(space) = peer.target.space_available() {
                space.notify_changed();
            }
        }

        drop(state);
        self.changed.notify_changed();
    }

    pub(crate) fn is_drained(&self) -> bool {
        if let Some(peer) = &self.peer {
            return peer.is_drained();
        }

        let g = self.inner.lock().expect("identity inner poisoned");
        g.peers.values().all(|p| p.target.is_empty())
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        if let Some(peer) = &self.peer {
            peer.watch_close(progress);
            return;
        }

        let guard = self.inner.lock().expect("identity inner poisoned");
        for peer in guard.peers.values() {
            peer.target.watch_close(progress);
        }
    }
}

/// Actor-owned receive identities; no shared table or lock on delivery.
#[derive(Debug)]
pub(crate) struct IdentityRecv {
    peers: FxHashMap<u64, ReceiveIdentity>,
}

#[derive(Debug)]
enum ReceiveIdentity {
    Raw(Bytes),
    Admitted(omq_proto::Identity),
}

impl IdentityRecv {
    pub(crate) fn new() -> Self {
        Self {
            peers: FxHashMap::default(),
        }
    }

    pub(crate) fn connection_added(&mut self, peer_id: u64, identity: Bytes) {
        self.peers.insert(peer_id, ReceiveIdentity::Raw(identity));
    }

    pub(crate) fn admitted(&mut self, peer_id: u64, identity: omq_proto::Identity) {
        self.peers
            .insert(peer_id, ReceiveIdentity::Admitted(identity));
    }

    pub(crate) fn connection_removed(&mut self, peer_id: u64) {
        self.peers.remove(&peer_id);
    }

    pub(crate) fn wrap(&self, peer_id: u64, msg: Message) -> Message {
        match self.peers.get(&peer_id) {
            Some(ReceiveIdentity::Admitted(identity)) => {
                Message::with_identity(identity.clone(), msg)
            }
            Some(ReceiveIdentity::Raw(identity)) => Message::with_prefix(identity.clone(), msg),
            None => Message::with_prefix(Bytes::new(), msg),
        }
    }
}

#[cfg(test)]
mod tests;
