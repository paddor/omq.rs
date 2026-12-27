//! Handshake completion: admission checks, ready marking, and data-plane
//! activation.

use super::held::HeldHandshake;
use super::{
    MonitorEvent, PeerHandshake, PeerIdent, PeerInfo, PeerOrigin, SocketDriver, SocketType,
    generated_identity,
};
use crate::routing::AddedPeer;
use omq_proto::PeerAuthentication;
#[cfg(any(feature = "ws", feature = "quic"))]
use omq_proto::endpoint::Endpoint;
use omq_proto::proto::command::PeerProperties;
use std::sync::Arc;

/// A peer just marked ready, with what its activation still needs.
struct ReadiedPeer {
    handle: super::PeerDriverHandle,
    route_id: u64,
    /// Subscriptions to replay once the data plane is active.
    subs_replay: Vec<bytes::Bytes>,
    peer_ident: PeerIdent,
    io_thread: usize,
    became_ready: bool,
    event: MonitorEvent,
}

/// Who is at the other end of a connection.
#[derive(Clone, Copy)]
struct Principal<'a> {
    authentication: &'a PeerAuthentication,
    origin: &'a PeerOrigin,
}

impl Principal<'_> {
    /// The same principal has the same mechanism, CURVE key, PLAIN username,
    /// and authenticator user ID.
    fn is(self, other: Self) -> bool {
        let (ours, theirs) = (self.authentication, other.authentication);
        ours.mechanism == theirs.mechanism
            && ours.public_key == theirs.public_key
            && ours.username == theirs.username
            && (ours.user_id == theirs.user_id
                || self.named_by_server_key()
                || other.named_by_server_key())
    }

    /// Whether this socket dialed a CURVE server by its key. No authenticator
    /// runs for it, so it never has a user ID. It proved that it owns the key
    /// that the application asked for, so the key alone names it.
    fn named_by_server_key(self) -> bool {
        match &self.origin.options.mechanism {
            #[cfg(feature = "curve")]
            omq_proto::MechanismSetup::CurveClient { server_public, .. } => {
                let dialed = omq_proto::PeerPublicKey::Curve(server_public.0);
                self.origin.side.is_connect()
                    && self.authentication.user_id.is_none()
                    && self.authentication.public_key == Some(dialed)
            }
            _ => false,
        }
    }
}

impl SocketDriver {
    /// The live peer that a new connection with `identity` takes over from.
    pub(super) fn identity_holder(&self, peer_id: u64, identity: &bytes::Bytes) -> Option<u64> {
        if !self.routes_by_identity() {
            return None;
        }
        // A holder whose connection ended is no rival. It leaves on its own
        // once the application took its events; evicting it drops them.
        self.routing
            .send_strategy
            .peer_for_identity(identity)
            .filter(|&old_id| old_id != peer_id)
            .filter(|old_id| {
                self.peers
                    .get(old_id)
                    .is_some_and(|peer| !peer.progress.ended())
            })
    }

    /// The routing identity for a peer or connect route that declares none.
    ///
    /// The numbers start at random, as in libzmq. A message can still name a
    /// client of an earlier socket, say of a broker that has started again.
    /// It must not reach another client here.
    pub(super) fn generated_identity(&self, id: u64) -> bytes::Bytes {
        generated_identity(id.wrapping_add(self.first_identity.into()))
    }

    /// The identity that the application chose for a peer that a ROUTER dialed.
    /// It counts instead of the one that the peer declares.
    fn chosen_identity(&self, peer_id: u64) -> Option<bytes::Bytes> {
        let origin = &self.peers.get(&peer_id)?.origin;
        let chosen = origin.options.libzmq.connect_routing_id.as_ref();
        chosen
            .filter(|_| self.socket_type == SocketType::Router && origin.side.is_connect())
            .cloned()
    }

    /// Whether the application chose `identity` for another connect route, or
    /// it was generated for one. That route keeps it, also without a connection.
    fn identity_chosen_for_other(&self, peer_id: u64, identity: &bytes::Bytes) -> bool {
        let routes = &self.routing.send_strategy;
        let Some(holder) = routes.peer_for_identity(identity) else {
            return false;
        };

        let chosen = match self.endpoints.dialer(holder) {
            Some(route) => {
                route.options.libzmq.connect_routing_id.is_some()
                    || omq_proto::is_generated_identity(identity)
            }
            None => self.chosen_identity(holder).is_some(),
        };
        let own_route = self
            .peers
            .get(&peer_id)
            .is_some_and(|peer| peer.origin.route_id == holder);
        chosen && !own_route && self.chosen_identity(peer_id).is_none()
    }

    /// A generated identity that no peer has. Another one can have declared it,
    /// and the numbers repeat after 2^32 connections. A peer that this socket
    /// dialed keeps its identity when it reconnects.
    fn unused_identity(&self, peer_id: u64) -> bytes::Bytes {
        /// Leads through all numbers, and away from those of the next peers.
        const STEP: u64 = 0x9e37_79b1;

        let mut id = self.first_route(peer_id).unwrap_or(peer_id);
        let mut identity = self.generated_identity(id);
        while self.identity_holder(peer_id, &identity).is_some() {
            id = id.wrapping_add(STEP);
            identity = self.generated_identity(id);
        }

        identity
    }

    /// The ID that the connect route of a peer had at `connect()`.
    fn first_route(&self, peer_id: u64) -> Option<u64> {
        let route_id = self.peers.get(&peer_id)?.origin.route_id;
        self.endpoints
            .dialer(route_id)
            .map(|dialer| dialer.first_route)
    }

    /// Whether a peer that declared `identity` finds it generated for another
    /// one. That one keeps it, whatever the handover policy.
    fn identity_generated_for_other(&self, peer_id: u64, identity: &bytes::Bytes) -> bool {
        omq_proto::is_generated_identity(identity)
            && self
                .identity_holder(peer_id, identity)
                .and_then(|holder| self.peers.get(&holder)?.handshake.info.as_ref())
                .is_some_and(|info| info.peer_properties.identity.is_none())
    }

    /// A routing identity in use stays with its principal.
    fn identity_held_by_other_principal(
        &self,
        peer_id: u64,
        identity: &bytes::Bytes,
        authentication: &PeerAuthentication,
    ) -> bool {
        let Some(holder) = self
            .identity_holder(peer_id, identity)
            .and_then(|old_id| self.peers.get(&old_id))
        else {
            return false;
        };
        let (Some(held), Some(claimant)) = (&holder.handshake.info, self.peers.get(&peer_id))
        else {
            return false;
        };

        let held = Principal {
            authentication: &held.authentication,
            origin: &holder.origin,
        };
        !held.is(Principal {
            authentication,
            origin: &claimant.origin,
        })
    }

    #[cfg_attr(
        not(any(feature = "ws", feature = "quic")),
        expect(clippy::unused_self)
    )]
    fn can_accept_carrier_peer(&self, peer_id: u64, identity: &bytes::Bytes) -> bool {
        #[cfg(feature = "ws")]
        if let Some(allowed) = self.carrier_ready_capacity(
            peer_id,
            identity,
            Endpoint::is_ws_family,
            self.options.ws.max_ready_peers,
        ) {
            return allowed;
        }

        #[cfg(feature = "quic")]
        if let Some(allowed) = self.carrier_ready_capacity(
            peer_id,
            identity,
            Endpoint::is_quic_family,
            self.options.quic.max_ready_peers,
        ) {
            return allowed;
        }

        #[cfg(not(any(feature = "ws", feature = "quic")))]
        let _ = (peer_id, identity);
        true
    }

    /// `None` when the peer does not belong to this carrier family.
    #[cfg(any(feature = "ws", feature = "quic"))]
    fn carrier_ready_capacity(
        &self,
        peer_id: u64,
        identity: &bytes::Bytes,
        family: impl Fn(&Endpoint) -> bool,
        limit: usize,
    ) -> Option<bool> {
        let candidate = self.peers.get(&peer_id)?;
        if !family(&candidate.origin.endpoint) || candidate.handshake.ready {
            return None;
        }

        let ready = self
            .peers
            .values()
            .filter(|peer| {
                peer.handshake.ready && !peer.progress.ended() && family(&peer.origin.endpoint)
            })
            .count();
        let replaced = self
            .identity_holder(peer_id, identity)
            .and_then(|old_id| self.peers.get(&old_id))
            .is_some_and(|peer| peer.handshake.ready && family(&peer.origin.endpoint));

        Some(ready.saturating_sub(usize::from(replaced)) < limit)
    }

    /// The driver of a peer reported its handshake. Older inproc connections
    /// complete theirs first, so that the newest one of an identity keeps it.
    pub(super) async fn handle_reported_handshake(
        &mut self,
        peer_id: u64,
        peer_minor: u8,
        peer_properties: Arc<PeerProperties>,
    ) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };
        if peer.inproc_settle.is_none() {
            self.handle_handshake_succeeded(peer_id, peer_minor, peer_properties)
                .await;
            return;
        }

        for (peer_id, peer_properties) in self.mail.inproc_handshakes.take_through(peer_id) {
            self.handle_handshake_succeeded(peer_id, peer_minor, peer_properties)
                .await;
        }
    }

    pub(super) async fn handle_handshake_succeeded(
        &mut self,
        peer_id: u64,
        peer_minor: u8,
        peer_properties: Arc<PeerProperties>,
    ) {
        let identity = self
            .chosen_identity(peer_id)
            .or_else(|| peer_properties.identity.clone())
            .unwrap_or_else(|| self.unused_identity(peer_id));

        if let Some(reason) = self.handshake_rejection(peer_id, &identity, &peer_properties) {
            self.refuse_identity(peer_id, &identity).await;
            self.reject_handshake(peer_id, reason);
            return;
        }

        if self.handshake_waits(&identity) {
            let peer = self.peers.get(&peer_id);
            if let Some(settle) = peer.and_then(|peer| peer.inproc_settle.as_ref()) {
                settle.release_waiters();
            }

            self.mail.held_handshakes.push(HeldHandshake {
                peer_id,
                peer_minor,
                identity,
                properties: peer_properties,
            });
            return;
        }

        let Some(info) = self.ready_peer_info(peer_id, peer_minor, &peer_properties) else {
            return;
        };

        let sender = omq_proto::Identity::new(&identity, info);
        // The compact snapshot is published before any data plane can run.
        let info = sender.peer_info().clone();

        // Admission can reject a replacement at the receive queue limit.
        // Keep the current route alive until the replacement owns its queue.
        let replaced = self.identity_holder(peer_id, &identity);
        let rival = replaced.is_some_and(|holder| self.rivals(holder, peer_id));
        let Some(activation) = self.receive_activation(peer_id, &sender, rival) else {
            return;
        };

        let Some(ready) = self.mark_peer_ready(peer_id, &identity, info) else {
            return;
        };

        self.add_ready_routes(peer_id, &ready, identity.clone(), sender);
        self.drop_queues_for(&identity, ready.route_id);
        // The new route owns the identity now. Evicting the old connection
        // first would leave a moment without a route, and a send from
        // another thread would find the identity unroutable.
        self.hand_identity_over(peer_id, &identity, replaced).await;
        self.link.monitor.publish(ready.event);

        // Replies must be routable before a different I/O/application thread
        // can observe readiness or the first incoming message.
        if ready.handle.inbox.send(activation).await.is_err() {
            // The driver may already have completed with an admitted data
            // prefix behind READY. Its reliable closure result retires the
            // peer after that prefix; removing it here loses routing state.
            return;
        }

        self.replay_state_to_peer(&ready.handle, ready.subs_replay)
            .await;
        self.send_kept_upstream(peer_id, ready.route_id);
        self.greet_subscriber(peer_id);
        self.settle_replay(peer_id).await;
    }

    /// Why a handshaked peer cannot become ready, if it cannot.
    fn handshake_rejection(
        &self,
        peer_id: u64,
        identity: &bytes::Bytes,
        peer_properties: &PeerProperties,
    ) -> Option<&'static str> {
        if !self.can_accept_ready_peer() || !self.can_accept_carrier_peer(peer_id, identity) {
            Some("socket peer limit reached")
        } else {
            self.identity_handover_rejection(peer_id, identity, &peer_properties.authentication)
        }
    }

    fn identity_handover_rejection(
        &self,
        peer_id: u64,
        identity: &bytes::Bytes,
        authentication: &PeerAuthentication,
    ) -> Option<&'static str> {
        if self.identity_generated_for_other(peer_id, identity)
            || self.identity_chosen_for_other(peer_id, identity)
        {
            return Some("routing identity already in use");
        }

        if self.socket_type == SocketType::Router {
            let late = self.link.shared.late_options.router_handover();
            let policy = late.unwrap_or_else(|| {
                self.peers
                    .get(&peer_id)
                    .map_or(self.options.router_handover, |peer| {
                        peer.origin.options.router_handover
                    })
            });
            match policy {
                omq_proto::RouterHandover::Reject => {
                    return self
                        .identity_holder(peer_id, identity)
                        .map(|_| "routing identity already in use");
                }
                omq_proto::RouterHandover::Replace => return None,
                omq_proto::RouterHandover::SamePrincipal => {}
            }
        }
        self.identity_held_by_other_principal(peer_id, identity, authentication)
            .then_some("routing identity in use by another principal")
    }

    fn reject_handshake(&mut self, peer_id: u64, reason: &str) {
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return;
        };

        peer.handshake.refused = true;
        self.link.monitor.publish(peer.handshake_failed(reason));

        // Let the driver report closure through the ordinary lifecycle.
        // Removing/aborting it here loses that event and strands an
        // outbound dialer after a local admission rejection.
        peer.handle.cancel.cancel();
    }

    fn ready_peer_info(
        &self,
        peer_id: u64,
        peer_minor: u8,
        peer_properties: &Arc<PeerProperties>,
    ) -> Option<PeerInfo> {
        let peer = self.peers.get(&peer_id)?;
        Some(peer.origin.peer_info(
            peer_id,
            peer_properties,
            Self::peer_protocol_version(&peer.origin.endpoint, peer_minor),
        ))
    }

    /// Flip the peer entry to ready. Returns what activation still needs.
    fn mark_peer_ready(
        &mut self,
        peer_id: u64,
        identity: &bytes::Bytes,
        info: PeerInfo,
    ) -> Option<ReadiedPeer> {
        let p = self.peers.get_mut(&peer_id)?;
        let became_ready = !p.handshake.ready;
        // Dropping the admission frees a pending-handshake slot.
        p.handshake = PeerHandshake {
            ready: true,
            ready_since: Some(std::time::Instant::now()),
            admission: None,
            refused: false,
            identity: identity.clone(),
            info: Some(info.clone()),
        };

        Some(ReadiedPeer {
            handle: p.handle.clone(),
            route_id: p.origin.route_id,
            subs_replay: self.routing.subscriptions.keys().cloned().collect(),
            peer_ident: p.origin.ident.clone(),
            io_thread: p.origin.io_thread,
            became_ready,
            event: MonitorEvent::HandshakeSucceeded {
                endpoint: p.origin.endpoint.clone(),
                peer: info,
            },
        })
    }

    /// Make the ready peer routable for sends and replies.
    fn add_ready_routes(
        &mut self,
        peer_id: u64,
        ready: &ReadiedPeer,
        identity: bytes::Bytes,
        sender: omq_proto::Identity,
    ) {
        // RADIO over DART fans out to every peer; the receiver filters.
        #[cfg(feature = "dart")]
        let any_groups = self.socket_type == SocketType::Radio
            && self.peers.get(&peer_id).is_some_and(|peer| {
                matches!(peer.origin.endpoint, omq_proto::Endpoint::Dart { .. })
            });
        #[cfg(not(feature = "dart"))]
        let any_groups = false;

        if self.socket_type == SocketType::Req {
            self.link
                .shared
                .req_awaiting_reply
                .peer_connected(ready.route_id, peer_id);
        }

        if any_groups {
            self.routing.send_strategy.connection_added_any_groups(
                peer_id,
                ready.handle.clone(),
                ready.io_thread,
            );
        } else {
            self.release_route_producer(ready.route_id, &identity);
            let route = self.endpoints.dialer_mut(ready.route_id);
            let replaced = self.routing.send_strategy.connection_added(AddedPeer {
                peer_id,
                route_id: ready.route_id,
                handle: ready.handle.clone(),
                identity,
                is_inproc: matches!(ready.peer_ident, PeerIdent::Inproc(_)),
                io_thread: ready.io_thread,
                lane_start: route.map_or(&mut None, |dialer| &mut dialer.lane_start),
            });
            if let Some(tx) = replaced {
                self.park_replaced_producer(ready.route_id, tx);
            }
        }

        self.routing.recv_strategy.admitted(peer_id, sender.clone());

        // Replies are routable now, so the peer may deliver into this
        // socket's receive queue.
        if let Some((port, mut open)) = self
            .peers
            .get_mut(&peer_id)
            .and_then(|peer| peer.inproc_inbound.take())
        {
            open.sink
                .set_peer_properties(sender.peer_info().peer_properties.clone());
            if self.socket_type == SocketType::Router {
                open.identity = Some(sender);
            }

            debug_assert!(open.sink.supports_direct());
            port.open(open);
        }

        if ready.became_ready {
            self.link.shared.ready_peers.add();
        }
    }

    fn receive_activation(
        &mut self,
        peer_id: u64,
        identity: &omq_proto::Identity,
        rival: bool,
    ) -> Option<crate::engine::PeerDriverCommand> {
        let Some(routes) = &mut self.link.peer_recv_routes else {
            if crate::routing::max_peer_count(self.socket_type) == Some(1) {
                self.link.spsc.queue_ring_last(peer_id);
                if let Some(config) = &self.resources.recv_sink_config {
                    config.peer_ready(peer_id);
                }
            }

            return Some(crate::engine::PeerDriverCommand::ActivateDataPlane);
        };

        let peer = self.peers.get(&peer_id)?;
        match routes.register_peer(identity.clone(), peer.handle.cancel.clone(), rival) {
            Ok(sink) => Some(crate::engine::PeerDriverCommand::ActivateWithRecvSink(
                Box::new(crate::engine::RecvSink::Peer(sink)),
            )),
            Err(error) => {
                if let Some(peer) = self.peers.get(&peer_id) {
                    self.link
                        .monitor
                        .publish(peer.handshake_failed(error.to_string()));
                    peer.handle.cancel.cancel();
                }

                None
            }
        }
    }

    fn peer_protocol_version(endpoint: &omq_proto::Endpoint, minor: u8) -> (u8, u8) {
        if Self::is_dart_endpoint(endpoint) {
            (0, 0)
        } else {
            (3, minor)
        }
    }
}

#[cfg(all(test, feature = "curve"))]
mod tests;
