use bytes::Bytes;
use omq_proto::Options;
use std::sync::Arc;

use super::dialer::FirstAttempt;
use super::endpoint_options::setup_timeout;
use super::handover::ContestedIdentity;
use super::route_queue::{CarriedQueue, RouteQueue};
use super::{
    ConnectionStatus, DialerEntry, DisconnectReason, Endpoint, EndpointOverrides, EndpointTask,
    Error, MonitorEvent, PeerInfo, Result, Side, SocketDriver, SocketType, bind_any,
    reject_encrypted_inproc,
};
use crate::routing::ConnectPipe;
use crate::socket::actor::lifecycle::PeerLifecycle;

/// How a dial loop starts.
#[derive(Default)]
pub(super) struct DialStart {
    #[cfg(feature = "iroh")]
    pub(super) iroh_node: Option<Arc<crate::transport::iroh::Node>>,
    pub(super) first: FirstAttempt,
    pub(super) failed_attempts: u32,
    /// Wait this long before the first retry, whatever the policy says.
    pub(super) first_delay: Option<std::time::Duration>,
    /// The first of the routes that this one continues.
    pub(super) first_route: Option<u64>,
    /// The queue of the route this dial loop replaces.
    pub(super) queue: Option<CarriedQueue>,
    /// Whether that route needs a connection to take sends. A new route does
    /// as the socket says now.
    pub(super) needs_connection: Option<bool>,
    /// The messages that an XSUB keeps for the route.
    pub(super) upstream: std::collections::VecDeque<crate::Message>,
    pub(super) contested: Option<ContestedIdentity>,
    /// The fan-out lane that served the route.
    pub(super) lane_start: Option<crate::routing::LaneStart>,
}

impl From<FirstAttempt> for DialStart {
    fn from(first: FirstAttempt) -> Self {
        Self {
            first,
            ..Self::default()
        }
    }
}

/// Answer a `bind` or `connect` once its inproc connections are up.
fn acknowledge_connected<T: Send + 'static>(
    connected: Option<tokio::sync::oneshot::Receiver<()>>,
    result: Result<T>,
    ack: super::oneshot::Sender<Result<T>>,
) {
    /// The other socket may belong to a runtime that nobody drives now, or be a
    /// PEER that takes no further client yet.
    const LIMIT: std::time::Duration = std::time::Duration::from_secs(5);

    let Some(connected) = connected else {
        let _ = ack.send(result);
        return;
    };

    drop(tokio::spawn(async move {
        let _ = tokio::time::timeout(LIMIT, connected).await;
        let _ = ack.send(result);
    }));
}

impl SocketDriver {
    pub(super) async fn handle_connect_command(
        &mut self,
        endpoint: Endpoint,
        overrides: EndpointOverrides,
        ack: super::oneshot::Sender<Result<()>>,
    ) {
        self.keep_properties_from_now_on();
        let named = super::endpoint_resolution::needs_dns(&endpoint);
        let resolves_first = named && !(overrides.resolve_later && endpoint.is_tcp_family());
        let options = match self.capture_connect_options(&endpoint, overrides) {
            Ok(options) => options,
            Err(error) => {
                let _ = ack.send(Err(error));
                return;
            }
        };
        if self.socket_type == SocketType::Stream && !endpoint.is_tcp_family() {
            let _ = ack.send(Err(Error::Protocol(
                "STREAM sockets only support tcp:// endpoints".into(),
            )));
        } else if matches!(endpoint, Endpoint::Udp { .. }) && named {
            self.start_endpoint_resolution(
                endpoint,
                options,
                super::endpoint_resolution::Ack::Connect(ack),
            );
        } else if matches!(endpoint, Endpoint::Udp { .. }) {
            let res = self
                .start_dial_udp(endpoint.clone(), endpoint, &options)
                .await;
            let _ = ack.send(res);
        } else if let Err(e) = reject_encrypted_inproc(&endpoint, &options.mechanism) {
            let _ = ack.send(Err(e));
        } else if let Err(e) = self
            .validate_setup_options(&endpoint, &options)
            .and_then(|()| Self::validate_dial_settings(&endpoint, &options))
            .and_then(|()| self.check_connect_identity(&options))
        {
            let _ = ack.send(Err(e));
        } else if resolves_first {
            self.start_endpoint_resolution(
                endpoint,
                options,
                super::endpoint_resolution::Ack::Connect(ack),
            );
        } else if Self::is_dart_endpoint(&endpoint) {
            #[cfg(feature = "dart")]
            let _ = ack.send(
                self.start_dart(endpoint.clone(), endpoint, options, Side::Connect)
                    .await
                    .map(|_| ()),
            );
        } else if !named
            && let Err(e) = super::preflight_connect_endpoint_resolution(&endpoint).await
        {
            let _ = ack.send(Err(e));
        } else if self.should_ignore_duplicate_connect(&endpoint) {
            let _ = ack.send(Ok(()));
        } else {
            self.start_connect(endpoint, options, ack);
        }
    }

    /// Dial `endpoint` and acknowledge the caller. On inproc, the caller
    /// waits until both sockets can send to each other and the peer applied
    /// this connection's first subscriptions, as libzmq's inproc connect does.
    fn start_connect(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
        ack: super::oneshot::Sender<Result<()>>,
    ) {
        #[cfg(feature = "iroh")]
        let iroh_node = if matches!(endpoint, Endpoint::Iroh(_)) {
            match self.resources.iroh_registry.acquire(&options.iroh) {
                Ok(node) => Some(node),
                Err(error) => {
                    let _ = ack.send(Err(error));
                    return;
                }
            }
        } else {
            None
        };
        let (settle, settled) = self.inproc_connect_settle(&endpoint);
        let first = FirstAttempt {
            settle,
            ..FirstAttempt::default()
        };
        let start = DialStart {
            #[cfg(feature = "iroh")]
            iroh_node,
            first,
            ..DialStart::default()
        };
        self.start_dial_task(endpoint, options, start);

        acknowledge_connected(settled, Ok(()), ack);
    }

    /// The side of an inproc publisher-subscriber pair that sends commands
    /// settles the connect, otherwise the connecting one. Its mark follows its
    /// handshake, and the bound side reads it after its own. A bound PEER can
    /// let clients wait, so a connecting PEER waits with libzmq semantics only.
    fn inproc_connect_settle(
        &self,
        endpoint: &Endpoint,
    ) -> (
        crate::transport::inproc::ConnectSettle,
        Option<tokio::sync::oneshot::Receiver<()>>,
    ) {
        use crate::transport::inproc::{ConnectSettle, SettleWaiter};

        if !matches!(endpoint, Endpoint::Inproc { .. }) {
            return (ConnectSettle::default(), None);
        }

        let (waiter, settled) = SettleWaiter::new();
        let mut settle = ConnectSettle::default();
        match self.socket_type {
            SocketType::Pub | SocketType::XPub | SocketType::Radio => {
                settle.listener = Some(waiter);
            }
            SocketType::Peer if !self.libzmq_semantics() => return (settle, None),
            _ => settle.connector = Some(waiter),
        }

        (settle, Some(settled))
    }

    /// Settings that only a dial uses and that no dial can succeed without.
    #[cfg_attr(
        not(any(feature = "quic", feature = "iroh")),
        expect(clippy::unnecessary_wraps)
    )]
    fn validate_dial_settings(endpoint: &Endpoint, options: &Options) -> Result<()> {
        #[cfg(feature = "iroh")]
        if let Endpoint::Iroh(address) = endpoint {
            options.iroh.validate_endpoint()?;
            if address.public_key().is_none() {
                return Err(Error::InvalidEndpoint(
                    "cannot connect to an Iroh wildcard".into(),
                ));
            }
        }
        #[cfg(feature = "quic")]
        crate::transport::quic::validate_connect(endpoint, options)?;
        #[cfg(not(feature = "quic"))]
        let _ = (endpoint, options);
        Ok(())
    }

    pub(super) fn is_dart_endpoint(endpoint: &Endpoint) -> bool {
        #[cfg(feature = "dart")]
        {
            matches!(endpoint, Endpoint::Dart { .. })
        }

        #[cfg(not(feature = "dart"))]
        {
            let _ = endpoint;
            false
        }
    }

    pub(super) fn socket_type_ignores_duplicate_connect(&self) -> bool {
        matches!(
            self.socket_type,
            SocketType::Dealer | SocketType::Sub | SocketType::Pub | SocketType::Req
        )
    }

    pub(super) fn should_ignore_duplicate_connect(&self, endpoint: &Endpoint) -> bool {
        if !self.socket_type_ignores_duplicate_connect() {
            return false;
        }

        self.endpoints
            .dialers
            .iter()
            .any(|d| &d.task.endpoint == endpoint)
            || self
                .peers
                .values()
                .any(|peer| peer.origin.side.is_connect() && &peer.origin.endpoint == endpoint)
    }

    #[cfg_attr(
        not(feature = "dart"),
        allow(unknown_lints, clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    pub(super) async fn unbind(&mut self, endpoint: &Endpoint) -> Result<()> {
        #[cfg(feature = "dart")]
        if self.stop_dart_endpoints(Some((endpoint, Side::Bind))).await {
            return Ok(());
        }

        let pending = self.cancel_pending_endpoints(Some((endpoint, Side::Bind)));
        let mut removed = self.stop_listeners(endpoint).await;
        if !pending
            && removed == 0
            && let Some(resolved) = self.endpoints.take_bound_as(endpoint)
        {
            // The form passed to bind(), such as a wildcard host.
            removed = self.stop_listeners(&resolved).await;
        }

        #[cfg(feature = "iroh")]
        if !pending && removed == 0 && matches!(endpoint, Endpoint::Iroh(_)) {
            let resolved = canonical_bind_endpoint(endpoint, &self.options);
            if &resolved != endpoint {
                removed = self.stop_listeners(&resolved).await;
            }
        }
        if pending || removed > 0 {
            Ok(())
        } else {
            Err(Error::Unroutable)
        }
    }

    pub(super) async fn unbind_all(&mut self, ack: super::oneshot::Sender<()>) {
        let tcp = self.endpoints.listeners.iter();
        let listeners = tcp.chain(&self.endpoints.udp_listeners);
        let bound: Vec<_> = listeners.map(|task| task.endpoint.clone()).collect();
        for endpoint in bound {
            // Two listeners can have one endpoint, and the first call ends both.
            let _ = self.unbind(&endpoint).await;
        }

        let _ = ack.send(());
    }

    /// Stop the listeners bound at `endpoint`, waiting for each task so
    /// the address is free on return. Returns how many were stopped.
    async fn stop_listeners(&mut self, endpoint: &Endpoint) -> usize {
        let removed = super::stop_matching(&mut self.endpoints.listeners, endpoint).await
            + super::stop_matching(&mut self.endpoints.udp_listeners, endpoint).await;
        if removed > 0 {
            self.endpoints
                .bind_aliases
                .retain(|(_, resolved)| resolved != endpoint);
            self.publish_endpoint_closed(endpoint);
        }
        removed
    }

    /// Tear down dialer(s) and live outbound peers targeting `endpoint`.
    ///
    /// The dial loop, any in-flight reconnect backoff, and already-
    /// handshaked client-side peer tasks are stopped. Returns
    /// `Error::Unroutable` if no dialer or live client peer matches.
    pub(super) async fn disconnect(&mut self, endpoint: &Endpoint) -> Result<()> {
        #[cfg(feature = "dart")]
        if self
            .stop_dart_endpoints(Some((endpoint, Side::Connect)))
            .await
        {
            return Ok(());
        }

        let pending = self.cancel_pending_endpoints(Some((endpoint, Side::Connect)));
        let before = self.endpoints.dialers.len() + self.endpoints.udp_dialers.len();

        let first_routes = self.remove_dialers_to(endpoint);
        let removed_udp_peers = self.remove_udp_dialers_to(endpoint);
        let removed_live_peers = self.stop_client_peers_to(endpoint).await;
        self.keep_unread_routes(endpoint, first_routes);

        if self.endpoints.dialers.len() + self.endpoints.udp_dialers.len() < before
            || removed_udp_peers > 0
            || removed_live_peers > 0
        {
            self.publish_endpoint_closed(endpoint);
            Ok(())
        } else if pending {
            Ok(())
        } else {
            Err(Error::Unroutable)
        }
    }

    /// Stop the dial loops for `endpoint` and drop their connect routes.
    /// Returns the first route of each.
    fn remove_dialers_to(&mut self, endpoint: &Endpoint) -> Vec<u64> {
        // Dropping an entry stops its task.
        let (removed_routes, first_routes): (Vec<u64>, Vec<u64>) = self
            .endpoints
            .dialers
            .extract_if(.., |d| d.task.endpoint == *endpoint)
            .map(|d| (d.route_id, d.first_route))
            .unzip();

        for route_id in removed_routes {
            self.remove_connect_route(route_id);
        }
        first_routes
    }

    /// Remember which of these routes to `endpoint` have unread messages.
    fn keep_unread_routes(&mut self, endpoint: &Endpoint, first_routes: Vec<u64>) {
        let Some(config) = &self.resources.recv_sink_config else {
            return;
        };

        let routes = &mut self.endpoints.unread_routes;
        routes.extend(first_routes.into_iter().map(|id| (endpoint.clone(), id)));
        routes.retain(|(_, first_route)| config.is_unread(*first_route));
    }

    /// Stop live client-side peers dialed to `endpoint`. Returns how many
    /// were removed.
    async fn stop_client_peers_to(&mut self, endpoint: &Endpoint) -> usize {
        let peer_ids: Vec<u64> = self
            .peers
            .iter()
            .filter_map(|(id, peer)| {
                if peer.origin.side.is_connect() && &peer.origin.endpoint == endpoint {
                    Some(*id)
                } else {
                    None
                }
            })
            .collect();

        let removed = peer_ids.len();

        // Cancel every peer first, then join, so the tasks wind down in parallel.
        let mut peer_tasks = Vec::with_capacity(peer_ids.len());
        for peer_id in peer_ids {
            if let Some(mut peer) =
                PeerLifecycle::new(self).remove_peer(peer_id, DisconnectReason::LocalClose)
            {
                peer_tasks.extend(peer.cancel_task());
            }
        }

        for task in peer_tasks {
            super::stop_peer_task(task).await;
        }

        removed
    }

    /// Snapshot one peer as a [`ConnectionStatus`]. Returns `None` if no
    /// peer with that id exists.
    pub(super) fn peer_status(&self, connection_id: u64) -> Option<ConnectionStatus> {
        let peer = self.peers.get(&connection_id)?;
        Some(ConnectionStatus {
            connection_id,
            endpoint: peer.origin.endpoint.clone(),
            identity: peer.handshake.identity.clone(),
            peer_info: peer.handshake.info.clone(),
            ended: peer.progress.ended(),
        })
    }

    pub(super) fn server_peer_info(&self, routing_id: u32) -> Option<PeerInfo> {
        let connection_id = u64::from(routing_id.checked_sub(1)?);
        self.peers.get(&connection_id)?.handshake.info.clone()
    }

    pub(super) async fn bind(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
    ) -> Result<Endpoint> {
        let reported = canonical_bind_endpoint(&endpoint, &options);
        let result = self.bind_transport(endpoint, options).await;
        if let Err(error) = &result {
            self.link.monitor.publish(MonitorEvent::BindFailed {
                endpoint: reported,
                failure: error.into(),
            });
        }
        result
    }

    /// The sockets that connected to an inproc name before its bind connect now.
    /// With libzmq semantics, the bind returns when that is done, and their
    /// subscriptions and messages have arrived.
    pub(super) fn acknowledge_bind(
        &self,
        bound: Result<Endpoint>,
        ack: super::oneshot::Sender<Result<Endpoint>>,
    ) {
        let connecting = match &bound {
            Ok(Endpoint::Inproc { name }) if self.libzmq_semantics() => {
                self.resources.inproc_registry.take_connecting(name)
            }
            _ => None,
        };
        acknowledge_connected(connecting, bound, ack);
    }

    fn libzmq_semantics(&self) -> bool {
        self.resources.compatibility == crate::routing::Compatibility::Libzmq
    }

    pub(super) fn publish_endpoint_closed(&self, endpoint: &Endpoint) {
        self.link.monitor.publish(MonitorEvent::EndpointClosed {
            endpoint: endpoint.clone(),
        });
    }

    async fn bind_transport(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
    ) -> Result<Endpoint> {
        self.validate_setup_options(&endpoint, &options)?;

        #[cfg(feature = "dart")]
        if matches!(endpoint, Endpoint::Dart { .. }) {
            return self
                .start_dart(endpoint.clone(), endpoint, options, Side::Bind)
                .await;
        }

        if self.socket_type == SocketType::Stream && !endpoint.is_tcp_family() {
            return Err(Error::Protocol(
                "STREAM sockets only support tcp:// endpoints".into(),
            ));
        }

        if matches!(endpoint, Endpoint::Udp { .. }) {
            let resolved = self.bind_udp(&endpoint, &options)?;
            self.endpoints.note_bound(endpoint, &resolved);
            return Ok(resolved);
        }

        reject_encrypted_inproc(&endpoint, &options.mechanism)?;

        let cancel = self.link.cancel.child_token();
        let mut bound = bind_any(
            &endpoint,
            &options,
            &self.inproc_setup(&options),
            #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
            self.carrier_accept(&endpoint, &options, &cancel),
        )
        .await?;
        // Only a PEER lets inproc clients wait before they are ready.
        if self.link.peer_recv_routes.is_some() {
            let limit = self.options.max_pending_handshakes;
            bound.listener.limit_pending_inproc(limit);
        }

        let resolved = self.start_listener(bound, options, cancel);
        self.endpoints.note_bound(endpoint, &resolved);
        Ok(resolved)
    }

    /// Listener-side carrier settings, sharing the inbound setup admission.
    #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
    fn carrier_accept<'a>(
        &self,
        endpoint: &Endpoint,
        options: &'a Options,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> crate::socket::dispatch::CarrierAccept<'a> {
        crate::socket::dispatch::CarrierAccept {
            #[cfg(feature = "iroh")]
            iroh_registry: self.resources.iroh_registry.clone(),
            options,
            setup: crate::transport::setup::AcceptSetup {
                admission: self.endpoints.setup_admission.clone(),
                timeout: setup_timeout(endpoint, options).unwrap_or_default(),
                cancel: cancel.clone(),
                monitor: self.link.monitor.clone(),
                allowlist: options.ip_allowlist.clone(),
                io_pool: self.resources.io_pool.clone(),
            },
        }
    }

    /// Announce a bound listener and start its accept loop. Returns the
    /// resolved endpoint.
    fn start_listener(
        &mut self,
        bound: crate::socket::dispatch::BoundListener,
        options: Arc<Options>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Endpoint {
        let resolved = bound.endpoint;
        self.link.monitor.publish(MonitorEvent::Listening {
            endpoint: resolved.clone(),
        });

        #[cfg(feature = "quic")]
        let quic_sockets = bound.listener.quic_sockets();
        let task = tokio::spawn(
            super::listener::ListenerTask {
                endpoint: resolved.clone(),
                options,
                cancel: cancel.clone(),
                tx: self.mail.internal_tx.clone(),
                admission: (self.socket_type != SocketType::Stream)
                    .then(|| self.endpoints.setup_admission.clone()),
                monitor: self.link.monitor.clone(),
            }
            .run(bound.listener),
        );

        #[cfg_attr(not(feature = "quic"), expect(unused_mut))]
        let mut listener = EndpointTask::new(resolved.clone(), cancel, task);
        #[cfg(feature = "quic")]
        {
            listener.quic_sockets = quic_sockets;
        }

        self.endpoints.listeners.push(listener);

        resolved
    }

    /// Dial a lost route again under a new route ID, with its queue if kept.
    pub(super) fn start_redial(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
        start: DialStart,
    ) {
        self.start_dial_task(endpoint, options, start);
    }

    pub(super) fn start_dial_task(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
        start: DialStart,
    ) {
        let DialStart {
            #[cfg(feature = "iroh")]
            iroh_node,
            first,
            failed_attempts,
            first_delay,
            first_route,
            queue,
            needs_connection,
            upstream,
            contested,
            lane_start,
        } = start;
        let Some(route_id) = self.alloc_id() else {
            return;
        };
        let needs_connection =
            needs_connection.unwrap_or_else(|| self.new_route_needs_connection(&endpoint));
        let pipe = self.route_send_pipe(route_id, queue, &options, needs_connection);
        let first_route = first_route.or_else(|| self.endpoints.take_unread_route(&endpoint));

        let cancel = self.link.cancel.child_token();
        let failed_attempts = Arc::new(std::sync::atomic::AtomicU32::new(failed_attempts));
        let setup = self.dial_setup(&endpoint, &options, cancel.clone());

        let task = tokio::spawn(
            super::dialer::DialTask {
                #[cfg(feature = "iroh")]
                iroh_node: tokio::sync::OnceCell::new_with(iroh_node.clone()),
                #[cfg(feature = "iroh")]
                iroh_registry: self.resources.iroh_registry.clone(),
                endpoint: endpoint.clone(),
                options: options.clone(),
                route_id,
                cancel: cancel.clone(),
                tx: self.mail.internal_tx.clone(),
                monitor: self.link.monitor.clone(),
                inproc: self.inproc_setup(&options),
                setup,
                first,
                failed_attempts: failed_attempts.clone(),
                first_delay,
                io_thread: lane_start.map(|start| start.lane),
                io_pool: self.resources.io_pool.clone(),
            }
            .run(),
        );

        self.endpoints.dialers.push(DialerEntry {
            #[cfg(feature = "iroh")]
            iroh_node,
            task: EndpointTask::new(endpoint, cancel, task),
            options,
            route_id,
            first_route: first_route.unwrap_or(route_id),
            queue: RouteQueue::new(pipe, needs_connection),
            upstream,
            failed_attempts,
            contested,
            lane_start,
        });
    }
}

impl SocketDriver {
    /// The routing identity that a connect route has before it has a peer, so
    /// that callers can address the peer before it connects. STREAM always
    /// gives one, ROUTER only what the application chose.
    pub(super) fn connect_identity(&self, route_id: u64, options: &Options) -> Option<Bytes> {
        let chosen = options.libzmq.connect_routing_id.clone();
        match self.socket_type {
            SocketType::Router => chosen,
            SocketType::Stream => Some(chosen.unwrap_or_else(|| self.generated_identity(route_id))),
            _ => None,
        }
    }

    /// The application must not choose an identity that another peer or connect
    /// route has.
    fn check_connect_identity(&self, options: &Options) -> Result<()> {
        let chosen = options.libzmq.connect_routing_id.as_ref();
        let holder =
            chosen.and_then(|identity| self.routing.send_strategy.peer_for_identity(identity));
        let used = holder.is_some_and(|id| {
            let peer = self.peers.get(&id);
            peer.is_none_or(|peer| !peer.progress.ended())
        });
        if used {
            return Err(Error::Config("routing identity already in use".into()));
        }

        Ok(())
    }

    fn dial_setup(
        &self,
        endpoint: &Endpoint,
        options: &Options,
        cancel: tokio_util::sync::CancellationToken,
    ) -> crate::transport::setup::DialSetup {
        // Inproc and raw STREAM have no ZMTP handshake to admit.
        let handshake =
            !matches!(endpoint, Endpoint::Inproc { .. }) && self.socket_type != SocketType::Stream;
        crate::transport::setup::DialSetup {
            admission: handshake.then(|| self.endpoints.dial_admission.clone()),
            timeout: dial_setup_timeout(endpoint, options),
            cancel,
        }
    }

    /// The send pipe of a new connect route: a carried queue, or a new one. If it
    /// is `held`, sends go there only once the route has a connection.
    fn route_send_pipe(
        &mut self,
        route_id: u64,
        queue: Option<CarriedQueue>,
        options: &Options,
        held: bool,
    ) -> Option<ConnectPipe> {
        if let Some(identity) = self.connect_identity(route_id, options) {
            if self.socket_type == SocketType::Stream && options.libzmq.connect_routing_id.is_none()
            {
                self.last_stream_routing_id = Some(identity.clone());
            }

            let (tx, rx) = queue.map_or_else(
                || crate::engine::send_pipe(options.send_queue_capacity()),
                CarriedQueue::into_ends,
            );
            // Sends to a STREAM peer wait for it anyway.
            if held && self.socket_type == SocketType::Router {
                return Some(ConnectPipe { rx, held: Some(tx) });
            }

            let routes = &mut self.routing.send_strategy;
            routes.insert_named_pipe(route_id, identity, tx);
            return Some(ConnectPipe { rx, held: None });
        }

        if let Some(queue) = queue {
            return Some(self.register_carried_queue(route_id, queue, held));
        }

        self.routing.send_strategy.make_connect_pipe(
            route_id,
            options,
            held,
            #[cfg(feature = "dart")]
            None,
        )
    }
}

fn canonical_bind_endpoint(endpoint: &Endpoint, options: &Options) -> Endpoint {
    #[cfg(feature = "iroh")]
    if let Endpoint::Iroh(address) = endpoint
        && address.public_key().is_none()
        && let Ok(key) = options.iroh.public_key()
        && let Ok(address) = omq_proto::IrohAddress::new(Some(key), address.service())
    {
        return Endpoint::Iroh(address);
    }
    #[cfg(not(feature = "iroh"))]
    let _ = options;
    endpoint.clone()
}

/// One connect-side budget across DNS, carrier setup, and ZMTP READY.
/// Inproc has neither a carrier nor a handshake.
pub(super) fn dial_setup_timeout(
    endpoint: &Endpoint,
    options: &Options,
) -> Option<std::time::Duration> {
    if matches!(endpoint, Endpoint::Inproc { .. }) {
        None
    } else {
        setup_timeout(endpoint, options)
    }
}
