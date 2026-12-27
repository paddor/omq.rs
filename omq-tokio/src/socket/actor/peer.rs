use super::{
    AnyConn, DialerEntry, DisconnectReason, Duration, InprocPeerSnapshot, InternalEvent, Message,
    MonitorEvent, PeerEntry, PeerIdent, ReconnectPolicy, Side, SocketDriver, SocketType, ZmtpEvent,
    peer_ident_socket_addr,
};
use crate::socket::actor::handover::ContestedIdentity;
use crate::socket::actor::lifecycle::PeerLifecycle;
use crate::socket::actor::peer_entry::Ending;
use crate::socket::actor::peer_materialize::{ByteStreamConnection, PeerSetup};
use crate::socket::dispatch::InprocSetup;
use crate::socket::recv::latest::{Lane, LatestMessage};
use omq_proto::backoff::next_delay;
use omq_proto::proto::command::PeerProperties;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Most receive queues that departed peers may leave unread before new
/// peers are refused: at the default HWM about 64 MiB of messages. A binding
/// can allow more, see `RecvSinkConfig::departed_allowance`.
const MAX_DEPARTED_RINGS: usize = 1024;

impl SocketDriver {
    pub(super) async fn handle_internal_event(&mut self, evt: InternalEvent) {
        match evt {
            #[cfg(feature = "dart")]
            InternalEvent::DartReady(peer) => self.dart_peer_ready(peer).await,
            InternalEvent::EndpointResolved { id, ack, result } => {
                self.finish_endpoint_resolution(id, ack, result).await;
            }
            InternalEvent::Accepted {
                conn,
                endpoint,
                options,
            } => {
                let peer = PeerSetup {
                    endpoint,
                    ident: conn.peer_ident().clone(),
                    options,
                    side: Side::Bind,
                    route_id: self.next_peer_id,
                    lane: Lane::Accepted(self.next_peer_id),
                    send_pipe_rx: None,
                    io_thread: None,
                };

                self.spawn_on_handshake(*conn, peer);
            }
            InternalEvent::Connected {
                conn,
                endpoint,
                route_id,
            } => {
                // The route owns its original options even when a completed
                // transport waits behind newer endpoint operations. A route
                // that waits since this dial takes no connection.
                let dialer = self.endpoints.dialer(route_id);
                let Some(dialer) = dialer.filter(|dialer| dialer.waits_for().is_none()) else {
                    return;
                };

                let peer = PeerSetup {
                    endpoint,
                    ident: conn.peer_ident().clone(),
                    options: dialer.options.clone(),
                    side: Side::Connect,
                    route_id,
                    lane: Lane::Dialed(dialer.first_route),
                    send_pipe_rx: self.lend_route_queue(route_id),
                    io_thread: dialer.lane_start.map(|start| start.lane),
                };

                self.spawn_on_handshake(*conn, peer);
                self.redial_unmaterialized_route(route_id);
            }
            InternalEvent::ConnectGaveUp { route_id } => self.drop_dial_route(route_id),
            InternalEvent::PeerEvent { peer_id, event } => {
                self.handle_peer_event(peer_id, event).await;
            }
            InternalEvent::PeerClosed { peer_id, reason } => {
                self.handle_peer_closed(peer_id, reason).await;
            }
        }
    }

    async fn handle_peer_closed(&mut self, peer_id: u64, reason: DisconnectReason) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };
        let ending = peer.ending(&reason);
        self.publish_close_failure(peer_id, &reason, ending == Ending::Stop);

        let Some(peer) = PeerLifecycle::new(self).remove_peer(peer_id, reason) else {
            return;
        };

        self.finish_peer_close(peer_id, peer, ending).await;
    }

    /// Close one peer on request. The connection heals like any dropped one:
    /// a dialed peer redials and an accepted peer reconnects from its side.
    pub(super) async fn disconnect_peer(&mut self, peer_id: u64) -> omq_proto::Result<()> {
        let Some(peer) =
            PeerLifecycle::new(self).remove_peer(peer_id, DisconnectReason::LocalClose)
        else {
            return Err(omq_proto::Error::Unroutable);
        };

        peer.handle.cancel.cancel();
        self.finish_peer_close(peer_id, peer, Ending::Redial).await;
        Ok(())
    }

    /// Stop a removed peer's task, then redial it if its route stays live.
    #[cfg_attr(not(feature = "dart"), expect(unused_variables))]
    async fn finish_peer_close(&mut self, peer_id: u64, mut peer: PeerEntry, ending: Ending) {
        if let Some(task) = peer.task.take() {
            super::stop_peer_task(task).await;
        }

        #[cfg(feature = "dart")]
        if matches!(peer.origin.endpoint, omq_proto::Endpoint::Dart { .. }) {
            if let Some(route_id) = self.dart_peer_closed(peer_id) {
                self.redial_dart_route(route_id).await;
            }
            return;
        }

        // A refused handshake would be refused again; stop dialing.
        if ending == Ending::Stop {
            if peer.origin.side.is_connect() {
                self.drop_dial_route(peer.origin.route_id);
            }

            return;
        }

        if peer.origin.side.is_connect()
            && !peer.progress.redialed
            && self.redials_route(peer.origin.route_id)
        {
            if matches!(peer.origin.options.reconnect, ReconnectPolicy::Disabled) {
                // No redial: end the route, so a later connect() dials again.
                self.drop_dial_route(peer.origin.route_id);
            } else {
                // Removing the peer parked its queue if the route keeps it.
                self.redial_closed_peer(self.lost_route(&peer, ending));
            }
        }
    }

    /// Redial the route of a peer whose driver ended but which stays in the
    /// table until the application took its events. A socket whose
    /// application does not receive would otherwise never reconnect.
    pub(super) fn redial_ended_peer(&mut self, peer_id: u64) {
        if self.close.started {
            return;
        }
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return;
        };
        let Some(completion) = peer.progress.completion.as_ref() else {
            return;
        };
        let ending = peer.ending(&completion.reason);
        // Removal handles a refused or closed peer, a disabled reconnect and DART.
        if ending == Ending::Stop
            || peer.progress.redialed
            || !peer.origin.side.is_connect()
            || matches!(peer.origin.options.reconnect, ReconnectPolicy::Disabled)
        {
            return;
        }
        #[cfg(feature = "dart")]
        if matches!(peer.origin.endpoint, omq_proto::Endpoint::Dart { .. }) {
            return;
        }
        peer.progress.redialed = true;
        // Its route still holds the queue: the peer is removed later.
        let peer = &self.peers[&peer_id];
        self.reclaim_route_queue(peer_id, peer);
        self.redial_closed_peer(self.lost_route(peer, ending));
    }

    /// Redial a route whose connected transport produced no peer. Its dial
    /// task has ended, so nothing else would retry it.
    fn redial_unmaterialized_route(&mut self, route_id: u64) {
        if self
            .peers
            .values()
            .any(|peer| peer.origin.route_id == route_id)
            || !self.redials_route(route_id)
        {
            return;
        }
        let Some(dialer) = self.endpoints.dialer(route_id) else {
            return;
        };
        let endpoint = dialer.task.endpoint.clone();
        let options = dialer.options.clone();
        let failed_attempts = dialer
            .failed_attempts
            .load(Ordering::Relaxed)
            .saturating_add(1);
        #[cfg(feature = "iroh")]
        let iroh_node = dialer.iroh_node.clone();
        let contested = dialer.contested.clone();
        let first_route = Some(dialer.first_route);
        let peer_identity = self.kept_identity(dialer);
        let lane_start = dialer.lane_start;
        let needs_connection = Some(dialer.queue.needs_connection());
        // Local admission limits can clear. No peer handshake has failed.
        let redial = !matches!(options.reconnect, ReconnectPolicy::Disabled);
        // Nothing took from the queue: the connection never became a peer.
        let queue = self.take_route_queue(route_id, redial);
        let upstream = self.take_kept_upstream(route_id);
        self.endpoints.dialers.retain(|d| d.route_id != route_id);
        if redial {
            self.start_redial(
                endpoint,
                options,
                super::endpoints::DialStart {
                    #[cfg(feature = "iroh")]
                    iroh_node,
                    failed_attempts,
                    first_route,
                    peer_identity,
                    queue,
                    needs_connection,
                    upstream,
                    contested,
                    lane_start,
                    ..Default::default()
                },
            );
        }
    }

    /// Monitor events for a peer that failed before or during its handshake.
    fn publish_close_failure(&self, peer_id: u64, reason: &DisconnectReason, refused: bool) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };

        if peer.pending_handshake() {
            let monitor = &self.link.monitor;
            match reason {
                DisconnectReason::Error(text) => {
                    monitor.publish(peer.handshake_failed(text.clone()));
                }
                DisconnectReason::HandshakeRefused(refusal) => {
                    monitor.publish(peer.handshake_failed(refusal.to_string()));
                }
                DisconnectReason::AuthenticationFailed { status, reason } => {
                    monitor.publish(MonitorEvent::HandshakeFailed {
                        endpoint: peer.origin.endpoint.clone(),
                        peer_ident: peer.origin.ident.clone(),
                        auth_status: Some(*status),
                        reason: reason.clone(),
                    });
                }
                // The driver says the same when the closing socket ends it.
                DisconnectReason::PeerClosed
                    if !peer.handshake.refused && !self.close.peers_requested =>
                {
                    let reason = "peer closed the connection during the handshake";
                    monitor.publish(peer.handshake_failed(reason));
                }
                _ => {}
            }
        }

        if refused && peer.origin.side.is_connect() {
            self.link.monitor.publish(MonitorEvent::ConnectStopped {
                endpoint: peer.origin.endpoint.clone(),
                reason: reason.clone(),
            });
        }
    }

    /// Restart the dial loop for a lost client peer, carrying its backoff
    /// and the queue of its route.
    pub(super) fn redial_closed_peer(&mut self, lost: LostRoute) {
        let LostRoute {
            route_id,
            endpoint,
            options,
            was_ready,
            keep_queue,
            delay,
        } = lost;
        let head_start = self.redial_head_start(route_id, &endpoint, &options.identity);
        let Some(head_start) = head_start else {
            return;
        };
        // Transport success does not reset backoff: READY does.
        let failed_attempts = if was_ready {
            1
        } else {
            self.endpoints
                .dialers
                .iter()
                .find(|dialer| dialer.route_id == route_id)
                .map_or(0, |dialer| dialer.failed_attempts.load(Ordering::Relaxed))
                .saturating_add(1)
        };

        let dialer = self.endpoints.dialer(route_id);
        let lane_start = dialer.and_then(|dialer| dialer.lane_start);
        #[cfg(feature = "iroh")]
        let iroh_node = dialer.and_then(|dialer| dialer.iroh_node.clone());
        let contested = dialer
            .and_then(|dialer| dialer.contested.clone())
            .map(ContestedIdentity::dialing);
        let first_route = dialer.map(|dialer| dialer.first_route);
        let peer_identity = dialer.and_then(|dialer| self.kept_identity(dialer));
        let needs_connection = dialer.map(|dialer| dialer.queue.needs_connection());
        let first_delay = delay.or_else(|| {
            if head_start.is_zero() {
                return None;
            }
            next_delay(&options.reconnect, failed_attempts)?.checked_add(head_start)
        });
        let queue = self.take_route_queue(route_id, keep_queue);
        let upstream = self.take_kept_upstream(route_id);
        // Only this route: the endpoint may carry other connects.
        self.endpoints.dialers.retain(|d| d.route_id != route_id);
        self.start_redial(
            endpoint,
            options,
            super::endpoints::DialStart {
                #[cfg(feature = "iroh")]
                iroh_node,
                failed_attempts,
                first_delay,
                first_route,
                peer_identity,
                queue,
                needs_connection,
                upstream,
                contested,
                lane_start,
                ..Default::default()
            },
        );
    }

    /// Snapshot for inproc bind/connect: socket type + identity. The
    /// inproc transport hands this to its peer at connect time so the
    /// synthesized handshake can populate `PeerProperties` without a
    /// real wire exchange.
    /// Whether inproc peers may deliver into this socket's receive queue
    /// from their own threads. The excluded types receive through the
    /// actor or need per-message peer metadata from the peer task. DISH
    /// needs no receive check here: its only peer type is RADIO, which
    /// sends `[group, body]` and nothing else.
    pub(super) fn inproc_direct_inbound(&self) -> bool {
        let preserves_metadata = self.resources.authenticated_recv_sink.is_none()
            || super::peer_materialize::can_bypass_actor_recv(self.socket_type)
            || self.socket_type == SocketType::Rep;
        preserves_metadata
            && !matches!(
                self.socket_type,
                SocketType::Pub
                    | SocketType::XPub
                    | SocketType::Radio
                    | SocketType::Peer
                    | SocketType::Stream
            )
    }

    /// Inproc bind or connect setup. `options` are the endpoint's own.
    pub(super) fn inproc_setup(&self, options: &omq_proto::Options) -> InprocSetup {
        InprocSetup {
            registry: self.resources.inproc_registry.clone(),
            snapshot: InprocPeerSnapshot {
                socket_type: self.socket_type,
                identity: options.identity.clone(),
            },
            recv: crate::transport::inproc::RecvConfig {
                direct: self.inproc_direct_inbound(),
                send_hwm: if self.options.conflate {
                    1
                } else {
                    options.send_queue_capacity()
                },
                recv_hwm: options.recv_queue_capacity(),
                conflate: self.options.conflate,
            },
        }
    }

    /// Drop a connect route's pre-ready send pipe. A REQ request queued
    /// there can no longer be answered, so alternation resets.
    pub(super) fn remove_connect_route(&mut self, route_id: u64) {
        self.routing.send_strategy.connect_pipe_removed(route_id);
        self.link.shared.req_awaiting_reply.route_removed(route_id);
    }

    /// Stop dialing a route and drop its pre-ready send pipe.
    pub(super) fn drop_dial_route(&mut self, route_id: u64) {
        self.endpoints.dialers.retain(|d| d.route_id != route_id);
        self.remove_connect_route(route_id);
    }

    fn spawn_on_handshake(&mut self, mut conn: AnyConn, peer: PeerSetup) {
        // During linger, the handshake may complete after begin_close().
        // Spawn anyway so queued messages can drain; teardown cancels once
        // the queue empties or linger expires.
        if !self.takes_new_peers() {
            return;
        }

        if self.socket_type != SocketType::Stream
            && let AnyConn::ByteStream { setup, .. } = &mut conn
            && !self.admit_byte_stream(setup, &peer)
        {
            return;
        }

        self.link.monitor.publish(connection_event(
            peer.side,
            peer.endpoint.clone(),
            peer.ident.clone(),
            self.next_peer_id,
        ));
        self.spawn_any_conn(conn, peer);
    }

    /// Admit a ZMTP byte stream to its handshake. A refused stream is closed:
    /// a dialer redials it with backoff, a remote dialer reconnects.
    fn admit_byte_stream(
        &mut self,
        setup: &mut Option<crate::transport::setup::SetupState>,
        peer: &PeerSetup,
    ) -> bool {
        if setup
            .as_ref()
            .is_some_and(|state| state.cancel.is_cancelled())
        {
            return false;
        }

        // A closing socket dials only to deliver its queue. Nobody reads the
        // departed queues any more, so waiting for that would not end.
        let delivers_queue = self.close.started && peer.side.is_connect();
        let limit = self.max_departed_rings();
        if !delivers_queue && self.departed_rings_full(limit) {
            let reason = format!("socket holds {limit} unread queues of departed peers");
            self.link.monitor.publish(peer.handshake_failed(reason));
            return false;
        }

        if setup.is_none() {
            let source = peer_ident_socket_addr(&peer.ident).map(|address| address.ip());
            let Some(admission) = crate::transport::setup::PendingHandshake::acquire(
                &self.endpoints.setup_admission,
                None,
                source,
            ) else {
                let reason = "socket pending-handshake limit reached";
                self.link.monitor.publish(peer.handshake_failed(reason));
                return false;
            };

            *setup = Some(crate::transport::setup::SetupState {
                deadline: None,
                cancel: self.link.cancel.clone(),
                admission,
            });
        }

        true
    }

    fn max_departed_rings(&self) -> usize {
        let config = self.resources.recv_sink_config.as_ref();
        let allowance = config.map_or(0, |config| config.departed_allowance());
        MAX_DEPARTED_RINGS.saturating_add(allowance)
    }

    /// Whether departed peers left `limit` unread queues.
    fn departed_rings_full(&self, limit: usize) -> bool {
        if self.departed_rings() < limit {
            return false;
        }

        // Some may be empty, and no receive has noticed yet.
        if let Some(fanin) = &self.link.spsc.fanin {
            fanin.retire_empty_lanes();
        }

        self.departed_rings() >= limit
    }

    /// Receive queues of departed peers that the application has not
    /// drained. Each holds up to `recv_hwm` messages, or one with `conflate`.
    fn departed_rings(&self) -> usize {
        let lanes = self
            .link
            .spsc
            .fanin
            .as_ref()
            .map_or(0, |fanin| fanin.departed_lanes());
        let rings = self
            .link
            .spsc
            .tcp_consumers
            .read()
            .unwrap()
            .iter()
            .filter(|ring| !self.peers.contains_key(&ring.peer_id))
            .count();

        let external = self
            .resources
            .recv_sink_config
            .as_ref()
            .map_or(0, |config| config.departed_queues());
        let latest = self.link.spsc.conflate_slot.as_ref().map_or(0, |slot| {
            slot.departed(|peer_id| self.peers.contains_key(&peer_id))
        });
        lanes + rings + external + latest
    }

    /// Dispatch on transport type: byte-stream conns get the full
    /// `ConnectionDriver` / codec stack; inproc conns skip both and
    /// run the `InprocPeerDriver` directly.
    fn spawn_any_conn(&mut self, conn: AnyConn, peer: PeerSetup) {
        match conn {
            AnyConn::ByteStream {
                stream,
                leftover,
                setup,
                ..
            } => {
                let _ = stream.apply_tcp_options(&peer.options);
                if self.socket_type == SocketType::Stream {
                    self.spawn_stream_connection(stream, peer);
                } else {
                    let conn = ByteStreamConnection {
                        stream,
                        peer,
                        leftover,
                        setup,
                    };
                    super::peer_materialize::spawn_byte_stream_connection(self, conn);
                }
            }
            AnyConn::Inproc { conn, .. } => {
                super::peer_materialize::spawn_inproc_peer(self, conn, peer);
            }
        }
    }

    async fn handle_peer_event(&mut self, peer_id: u64, event: ZmtpEvent) {
        match event {
            ZmtpEvent::HandshakeSucceeded {
                peer_minor,
                peer_properties,
            } => {
                self.handle_reported_handshake(peer_id, peer_minor, peer_properties)
                    .await;
            }
            ZmtpEvent::Message(msg) => {
                if self.close.started {
                    return;
                }

                if !self.peers.get(&peer_id).is_some_and(|p| p.handshake.ready) {
                    return;
                }

                if matches!(self.socket_type, SocketType::Req | SocketType::Rep) {
                    let routing_id = super::peer_materialize::server_routing_id(peer_id)
                        .expect("REQ/REP peer ID checked");
                    self.stage_receive(peer_id, msg.with_routing_id(routing_id));

                    return;
                }

                let Some(msg) = self.handle_legacy_subscribe(peer_id, msg) else {
                    return;
                };

                if self
                    .socket_type
                    .recv_parts()
                    .is_some_and(|parts| msg.len() != parts)
                {
                    return;
                }

                let message = self.routing.recv_strategy.prepare_message(peer_id, msg);
                if let Some(message) = message {
                    self.stage_receive(peer_id, message);
                }
            }
            ZmtpEvent::Command(cmd) => {
                if self.peers.get(&peer_id).is_some_and(|p| p.handshake.ready) {
                    self.handle_peer_command(peer_id, cmd);
                }
            }
        }
    }

    /// Take up the sink for messages with their peer's properties, if the
    /// socket got it only now. What earlier peers send stays on its way.
    pub(super) fn keep_properties_from_now_on(&mut self) {
        let resources = &mut self.resources;
        if resources.authenticated_recv_sink.is_none()
            && let Some(config) = &resources.recv_sink_config
        {
            resources.authenticated_recv_sink = config.authenticated_sink();
            resources.first_with_properties = self.next_peer_id;
        }
    }

    pub(super) fn stage_receive(&mut self, peer_id: u64, message: Message) {
        let properties = if self.resources.keeps_properties(peer_id) {
            self.peers.get(&peer_id).and_then(PeerEntry::properties)
        } else {
            None
        };
        self.stage_receive_from(peer_id, properties, message);
    }

    /// Stage a message of a peer that may be removed already. `properties`
    /// go with it to an authenticated receive queue, which needs them.
    #[inline]
    pub(super) fn stage_receive_from(
        &mut self,
        peer_id: u64,
        properties: Option<Arc<PeerProperties>>,
        message: Message,
    ) {
        debug_assert!(self.pending_receive.is_none());
        let authenticated = self.resources.keeps_properties(peer_id);
        if authenticated && properties.is_none() {
            self.begin_close(None, Some(Duration::ZERO));
            return;
        }

        let properties = properties.filter(|_| authenticated);
        self.pending_receive = Some(super::PendingReceive {
            peer_id,
            message,
            properties,
        });
        self.retry_pending_receive();
    }

    #[cold]
    fn replace_latest(&self, pending: super::PendingReceive) {
        let Some(latest) = &self.link.spsc.conflate_slot else {
            return;
        };

        let peer = self.peers.get(&pending.peer_id);
        let lane = peer.map_or(Lane::Accepted(pending.peer_id), |peer| peer.origin.lane);
        let message = LatestMessage {
            message: pending.message,
            properties: pending.properties,
            connection: pending.peer_id,
        };
        latest.send_latest(lane, message);
    }

    #[inline]
    pub(super) fn retry_pending_receive(&mut self) {
        let Some(mut pending) = self.pending_receive.take() else {
            return;
        };

        if self.link.spsc.conflate_slot.is_some() {
            self.replace_latest(pending);
            return;
        }

        let result = if let Some(properties) = &pending.properties {
            self.resources
                .authenticated_recv_sink
                .as_ref()
                .expect("authenticated receive sink configured")
                .try_send_authenticated(pending.message, properties.clone())
        } else {
            self.link.recv_tx.try_send(pending.message)
        };

        // With a closed queue the message is lost, as nobody can take it any
        // more. The close itself comes as a command, or with the last handle,
        // and has its own linger time.
        if let Err(crate::engine::Refused::Full(message)) = result {
            pending.message = message;
            self.pending_receive = Some(pending);
        }
    }
}

impl super::Resources {
    fn keeps_properties(&self, peer_id: u64) -> bool {
        self.authenticated_recv_sink.is_some() && peer_id >= self.first_with_properties
    }
}

impl SocketDriver {
    pub(super) fn uses_latency_profile(&self) -> bool {
        crate::socket::latency_profile(self.socket_type, &self.options)
    }
}

/// Spawn the socket driver actor. With a multi-thread IO pool, this
/// targets the primary IO thread; otherwise bare `tokio::spawn`. `ended` is
/// dropped after the actor.
pub(crate) fn spawn_driver(
    driver: SocketDriver,
    io_pool: &crate::context::IoPoolHandle,
    ended: tokio_util::sync::DropGuard,
) -> tokio::task::JoinHandle<()> {
    io_pool.spawn_primary(async move {
        Box::pin(driver.run()).await;
        drop(ended);
    })
}

/// A lost client peer's route, as its redial needs it.
pub(super) struct LostRoute {
    route_id: u64,
    endpoint: omq_proto::Endpoint,
    options: std::sync::Arc<omq_proto::Options>,
    was_ready: bool,
    keep_queue: bool,
    /// How long to wait at first, if not as the reconnect policy says.
    delay: Option<std::time::Duration>,
}

impl LostRoute {
    /// The route of a replaced connection, once it may dial again. What a
    /// ROUTER queued there is lost, as the identity led elsewhere since.
    pub(super) fn waiting(dialer: &DialerEntry) -> Self {
        Self {
            route_id: dialer.route_id,
            endpoint: dialer.task.endpoint.clone(),
            options: dialer.options.clone(),
            was_ready: true,
            keep_queue: dialer.peer_identity.is_some(),
            delay: None,
        }
    }
}

impl SocketDriver {
    fn lost_route(&self, peer: &PeerEntry, ending: Ending) -> LostRoute {
        LostRoute {
            route_id: peer.origin.route_id,
            endpoint: peer.origin.endpoint.clone(),
            options: peer.origin.options.clone(),
            was_ready: peer.handshake.ready,
            keep_queue: self.keeps_route_queue(peer),
            delay: match ending {
                Ending::RedialAfter(delay) => Some(delay),
                Ending::Stop | Ending::Redial => None,
            },
        }
    }
}

impl PeerSetup {
    /// Monitor event for a handshake this connection failed.
    pub(super) fn handshake_failed(&self, reason: impl Into<String>) -> MonitorEvent {
        MonitorEvent::HandshakeFailed {
            auth_status: None,
            endpoint: self.endpoint.clone(),
            peer_ident: self.ident.clone(),
            reason: reason.into(),
        }
    }
}

/// Connect endpoints report `Connected`, bind endpoints `Accepted`.
pub(super) fn connection_event(
    side: Side,
    endpoint: omq_proto::Endpoint,
    peer_ident: PeerIdent,
    connection_id: u64,
) -> MonitorEvent {
    if side.is_connect() {
        MonitorEvent::Connected {
            endpoint,
            peer_ident,
            connection_id,
        }
    } else {
        MonitorEvent::Accepted {
            endpoint,
            peer_ident,
            connection_id,
        }
    }
}
