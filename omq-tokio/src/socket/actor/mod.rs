//! Socket actor: owns per-socket state, multiplexes commands + internal events.

mod close;
mod completion;
#[cfg(feature = "dart")]
mod dart;
mod dialer;
mod endpoint_options;
mod endpoint_resolution;
mod endpoints;
mod handover;
mod handshake;
mod held;
mod inproc_driver;
mod libzmq_options;
mod lifecycle;
mod link;
mod listener;
mod peer;
mod peer_entry;
mod peer_materialize;
mod route_queue;
mod subscriptions;
mod udp_endpoints;
mod xpub_reports;

use close::{CloseState, PEER_TASK_JOIN_TIMEOUT, stop_peer_task};
pub(crate) use endpoint_options::apply_type_defaults;
pub(crate) use link::{
    CloseLinger, DriverEnv, EndpointOverrides, HandleLink, HandleShared, SocketCommand,
};
pub(crate) use peer::spawn_driver;
use peer_entry::{PeerEntry, PeerHandshake, PeerOrigin, Side};
pub(crate) use subscriptions::Backlog;

use std::pin::pin;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use std::time::Duration;

use futures::StreamExt as _;
use futures::channel::oneshot;
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::dispatch::{
    AnyConn, AnyStream, bind_any, generated_identity, peer_ident_socket_addr,
    preflight_connect_endpoint_resolution,
};
use super::monitor::{
    ConnectionStatus, DisconnectReason, MonitorEvent, MonitorPublisher, MonitorStream,
    PeerCommandKind, PeerInfo, PeerSubscriptions,
};
use super::udp::{JoinedGroups, new_joined_groups, spawn_dish_listener, spawn_radio_sender};
use crate::routing::{
    RecvStrategy, SendStrategy, max_peer_count, supports_groups, supports_subscribe,
};
#[cfg(feature = "dart")]
use crate::transport::dart::SocketState as DartSocketState;
use crate::transport::setup::Admission;
use crate::transport::{InprocConn, InprocPeerSnapshot, PeerIdent};
use omq_proto::endpoint::Endpoint;
use omq_proto::endpoint::reject_encrypted_inproc;
use omq_proto::error::{Error, Result};
use omq_proto::message::Message;
use omq_proto::options::{Options, ReconnectPolicy};
use omq_proto::proto::connection::{ConnectionConfig, Role};
use omq_proto::proto::{Command, Connection as ZmtpConnection, Event as ZmtpEvent, SocketType};

use crate::engine::rate_limit::SharedIpRateLimiter;
use crate::engine::{
    ActorPeerDriverHandle as PeerDriverHandle, ConnectionDriver, PeerDriverCommand,
    PeerDriverConfig, reserve_authenticated,
};

/// Events produced inside the driver (listeners accepting, connections
/// emitting ZMTP events, etc.) and funnelled through one shared mpsc.
/// Connections are boxed: each arrives once and would set the size of every
/// slot.
enum InternalEvent {
    #[cfg(feature = "dart")]
    DartReady(crate::transport::dart::worker::ReadyPeer),
    Accepted {
        conn: Box<AnyConn>,
        endpoint: Endpoint,
        options: Arc<Options>,
    },
    Connected {
        conn: Box<AnyConn>,
        endpoint: Endpoint,
        route_id: u64,
    },
    ConnectGaveUp {
        route_id: u64,
    },
    PeerEvent {
        peer_id: u64,
        event: ZmtpEvent,
    },
    EndpointResolved {
        id: u64,
        ack: endpoint_resolution::Ack,
        result: Result<endpoint_resolution::ResolvedEndpoint>,
    },
    PeerClosed {
        peer_id: u64,
        reason: DisconnectReason,
    },
}

/// The task serving one listener or dialer. Dropping it cancels and aborts
/// the task: a detached listener would keep its port bound, and a detached
/// dialer would keep redialing, after unbind, disconnect, or close.
struct EndpointTask {
    endpoint: Endpoint,
    cancel: CancellationToken,
    task: JoinHandle<()>,
    /// The sockets of a QUIC listener outlive its task.
    #[cfg(feature = "quic")]
    quic_sockets: Option<crate::transport::quic::ListenerSockets>,
}

impl EndpointTask {
    fn new(endpoint: Endpoint, cancel: CancellationToken, task: JoinHandle<()>) -> Self {
        Self {
            endpoint,
            cancel,
            task,
            #[cfg(feature = "quic")]
            quic_sockets: None,
        }
    }

    /// Stop the task without waiting for its end.
    fn halt(&self) {
        self.cancel.cancel();
        self.task.abort();
    }

    /// Stop the task and wait until it has released its socket.
    async fn stop(&mut self) {
        self.halt();
        let _ = tokio::time::timeout(PEER_TASK_JOIN_TIMEOUT, self.ended()).await;
    }

    async fn ended(&mut self) {
        let _ = (&mut self.task).await;
        #[cfg(feature = "quic")]
        if let Some(sockets) = &self.quic_sockets {
            sockets.released().await;
        }
    }
}

impl Drop for EndpointTask {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Stop the tasks serving `endpoint`. Returns how many were removed.
async fn stop_matching(tasks: &mut Vec<EndpointTask>, endpoint: &Endpoint) -> usize {
    let mut removed: Vec<_> = tasks
        .extract_if(.., |task| task.endpoint == *endpoint)
        .collect();

    for task in &mut removed {
        task.stop().await;
    }

    removed.len()
}

struct DialerEntry {
    #[cfg(feature = "iroh")]
    iroh_node: Option<Arc<crate::transport::iroh::Node>>,
    task: EndpointTask,
    options: Arc<Options>,
    route_id: u64,
    /// The ID that the route had at `connect()`. Each redial gives it a new
    /// one.
    first_route: u64,
    /// The identity under which a ROUTER or STREAM sends into the queue. A
    /// ROUTER knows it from the first connection on.
    peer_identity: Option<bytes::Bytes>,
    queue: route_queue::RouteQueue,
    /// What an XSUB sent while the route had no publisher.
    upstream: std::collections::VecDeque<Message>,
    failed_attempts: Arc<std::sync::atomic::AtomicU32>,
    /// Set once another connection also claimed the identity of this route's
    /// peer.
    contested: Option<handover::ContestedIdentity>,
    /// The fan-out lane that serves the route, or did last. The next
    /// connection goes on there.
    lane_start: Option<crate::routing::LaneStart>,
}

/// One outbound UDP RADIO sender. Its synthetic peer ID is also its send
/// route, so teardown can call `connection_removed`.
struct UdpDialerEntry {
    task: EndpointTask,
    inbox: crate::engine::control_inbox::Sender,
    peer_id: u64,
    /// Counts the dialer as a wire route until it is removed.
    _wire_route: crate::socket::send_budget::WireRoute,
}

struct PendingReceive {
    peer_id: u64,
    message: Message,
    properties: Option<Arc<omq_proto::proto::command::PeerProperties>>,
}

/// The socket actor.
pub(crate) struct SocketDriver {
    socket_type: SocketType,
    options: Options,
    /// Actor-side ends shared with the socket handle.
    link: HandleLink,
    mail: Mailboxes,
    peers: FxHashMap<u64, PeerEntry>,
    next_peer_id: u64,
    /// Where [`Self::generated_identity`] starts to count.
    first_identity: u32,
    last_stream_routing_id: Option<bytes::Bytes>,
    /// Receive blocked on a full pipe or sink, retried every pass.
    pending_receive: Option<PendingReceive>,
    endpoints: EndpointTable,
    routing: Routing,
    pub(crate) resources: Resources,
    #[cfg(feature = "dart")]
    pub(crate) dart: Arc<crate::transport::dart::SocketState>,
    close: CloseState,
}

/// Internal channels and backlogs the actor loop drains.
struct Mailboxes {
    internal_tx: mpsc::Sender<InternalEvent>,
    internal_rx: mpsc::Receiver<InternalEvent>,
    /// Multi-producer channel feeding peer-side events from every
    /// connection driver. Each entry is `(peer_id, PeerEvent)`. This
    /// replaces the per-connection shim task that used to wrap
    /// `Event` values into `InternalEvent::PeerEvent`.
    peer_out_tx: crate::engine::actor_output::DataSender,
    peer_out_rx: Option<crate::engine::actor_output::DataReceiver>,
    pending_peer_data: Option<crate::engine::actor_output::ActorData>,
    peer_control_tx: mpsc::Sender<(u64, crate::engine::PeerEvent)>,
    peer_control_rx: mpsc::Receiver<(u64, crate::engine::PeerEvent)>,
    /// One pre-reserved result per materialized driver. No data
    /// mailbox slot or additional publisher task is needed at teardown.
    peer_completions: FuturesUnordered<
        tokio::sync::oneshot::Receiver<crate::engine::peer_completion::PeerCompletion>,
    >,
    /// At most one terminal receive per completed STREAM peer. These wait
    /// behind the actor's existing pending receive without replacing it.
    stream_disconnects: std::collections::VecDeque<u64>,
    inproc_handshakes: peer_materialize::InprocHandshakes,
    /// Oldest first.
    held_handshakes: Vec<held::HeldHandshake>,
}

impl Mailboxes {
    fn new() -> Self {
        let (internal_tx, internal_rx) = mpsc::channel(128);
        let (peer_out_tx, peer_out_rx) = fanring::mpsc::channel_with_policy(256);
        let (peer_control_tx, peer_control_rx) = mpsc::channel(256);

        Self {
            internal_tx,
            internal_rx,
            peer_out_tx,
            peer_out_rx: Some(peer_out_rx),
            pending_peer_data: None,
            peer_control_tx,
            peer_control_rx,
            peer_completions: FuturesUnordered::new(),
            stream_disconnects: std::collections::VecDeque::new(),
            inproc_handshakes: peer_materialize::InprocHandshakes::default(),
            held_handshakes: Vec::new(),
        }
    }
}

/// Bound, dialed, and resolving endpoints, plus setup admission.
struct EndpointTable {
    listeners: Vec<EndpointTask>,
    /// Bound endpoints whose resolved form differs from the one passed to
    /// `bind()`, such as a wildcard host: `(requested, resolved)`. Lets
    /// `unbind()` take the requested form too.
    bind_aliases: Vec<(Endpoint, Endpoint)>,
    dialers: Vec<DialerEntry>,
    /// Endpoints that `disconnect()` left with unread messages in a binding,
    /// and the first route of each. The next `connect()` to one continues it.
    unread_routes: Vec<(Endpoint, u64)>,
    pending_endpoints: FxHashMap<u64, endpoint_resolution::PendingEndpoint>,
    /// UDP DISH listeners.
    udp_listeners: Vec<EndpointTask>,
    /// UDP RADIO outbound dialers.
    udp_dialers: Vec<UdpDialerEntry>,
    #[cfg(feature = "dart")]
    dart_endpoints: Vec<dart::Entry>,
    /// Inbound setups: accepted transports and listener carriers.
    setup_admission: crate::transport::setup::Admission,
    /// Outbound setups. Separate, so accepted peers cannot starve redials.
    dial_admission: crate::transport::setup::Admission,
}

impl EndpointTable {
    fn new(max_pending_handshakes: usize) -> Self {
        Self {
            listeners: Vec::new(),
            bind_aliases: Vec::new(),
            dialers: Vec::new(),
            unread_routes: Vec::new(),
            pending_endpoints: FxHashMap::default(),
            udp_listeners: Vec::new(),
            udp_dialers: Vec::new(),
            #[cfg(feature = "dart")]
            dart_endpoints: Vec::new(),
            setup_admission: Admission::new(max_pending_handshakes),
            dial_admission: Admission::new(max_pending_handshakes),
        }
    }

    /// Remember that `requested` was bound as `resolved`.
    fn note_bound(&mut self, requested: Endpoint, resolved: &Endpoint) {
        if requested != *resolved {
            self.bind_aliases.push((requested, resolved.clone()));
        }
    }

    /// The resolved endpoint of one bind of `requested`, forgetting it.
    fn take_bound_as(&mut self, requested: &Endpoint) -> Option<Endpoint> {
        let index = self
            .bind_aliases
            .iter()
            .position(|(alias, _)| alias == requested)?;
        Some(self.bind_aliases.swap_remove(index).1)
    }

    /// The route of `endpoint` whose messages come before new ones, forgetting
    /// it.
    fn take_unread_route(&mut self, endpoint: &Endpoint) -> Option<u64> {
        let mut routes = self.unread_routes.iter();
        let index = routes.position(|(unread, _)| unread == endpoint)?;
        Some(self.unread_routes.remove(index).1)
    }

    /// Whether an IP endpoint is bound or a bind is still resolving. Each
    /// keeps the IP allowlist it captured.
    fn has_ip_listener(&self) -> bool {
        #[cfg(feature = "dart")]
        if self.dart_endpoints.iter().any(dart::Entry::is_listener) {
            return true;
        }

        !self.udp_listeners.is_empty()
            || self
                .pending_endpoints
                .values()
                .any(|pending| pending.side == Side::Bind)
            || self.listeners.iter().any(|listener| {
                !matches!(
                    listener.endpoint,
                    Endpoint::Ipc(_) | Endpoint::Shm(_) | Endpoint::Inproc { .. }
                )
            })
    }

    fn dialer(&self, route_id: u64) -> Option<&DialerEntry> {
        self.dialers
            .iter()
            .find(|dialer| dialer.route_id == route_id)
    }

    fn dialer_mut(&mut self, route_id: u64) -> Option<&mut DialerEntry> {
        self.dialers
            .iter_mut()
            .find(|dialer| dialer.route_id == route_id)
    }

    fn cancel_all(&self) {
        #[cfg(feature = "dart")]
        for endpoint in &self.dart_endpoints {
            endpoint.cancel.cancel();
        }

        for l in &self.listeners {
            l.cancel.cancel();
        }

        for l in &self.udp_listeners {
            l.cancel.cancel();
        }

        for d in &self.dialers {
            d.task.cancel.cancel();
        }
    }
}

/// Socket-type routing state.
struct Routing {
    send_strategy: SendStrategy,
    recv_strategy: RecvStrategy,
    /// Active subscription prefixes for SUB / XSUB, and how often each was
    /// subscribed. Replayed to new peers on `HandshakeSucceeded` so
    /// late-connecting publishers get our state.
    subscriptions: std::collections::BTreeMap<bytes::Bytes, u64>,
    /// Active group joins for DISH. Replayed to new ZMTP peers on
    /// handshake; checked locally on every UDP datagram. Shared with
    /// UDP listener tasks via `Arc<Mutex<HashSet<Bytes>>>` so JOIN /
    /// LEAVE is visible without a control channel.
    joined_groups: JoinedGroups,
    /// Which XPUB subscription notifications reach the application.
    xpub_reports: xpub_reports::XpubReports,
    /// Where the actor queues its own messages: those of XSUB for its
    /// publishers, and those of a publisher for one subscriber.
    peer_lanes: crate::engine::data_inbox::SenderLanes,
}

/// Runtime resources and receive sinks the actor hands to its peers.
pub(crate) struct Resources {
    compatibility: crate::routing::Compatibility,
    io_pool: crate::context::IoPoolHandle,
    inproc_registry: Arc<crate::transport::inproc::InprocRegistry>,
    #[cfg(feature = "iroh")]
    iroh_registry: Arc<crate::transport::iroh::Registry>,
    pub(crate) payload_pools: Arc<super::pools::Configuration>,
    #[cfg(target_os = "linux")]
    shm_send_pool: omq_shm::SendPool,
    compression_pool: Option<Arc<crate::engine::compression_pool::CompressionPool>>,
    recv_ip_rate_limiter: Option<Arc<SharedIpRateLimiter>>,
    recv_sink_config: Option<Arc<crate::engine::RecvSinkConfig>>,
    authenticated_recv_sink: Option<crate::engine::RecvSink>,
    /// The first peer whose messages go there with its properties.
    first_with_properties: u64,
    /// Large-body buffers this socket's connections share. omq-libzmq
    /// sockets have none, so `zmq_msg_data` can expose each body in place.
    recv_buf_pool: Option<Arc<crate::engine::driver::RecvBufPool>>,
}

/// Wait for space in the queue of a blocked receive: that of `sender`, or the
/// socket's own. Reserves nothing, so the caller tries again.
async fn receive_space(
    pipe: &super::recv::SharedRecvPipe,
    sender: Option<&crate::engine::AuthenticatedSender>,
) {
    if let Some(sender) = sender {
        let _ = sender.reserve().await;
    } else {
        pipe.space_ready().await;
    }
}

impl SocketDriver {
    pub(crate) fn new(
        socket_type: SocketType,
        options: Options,
        send_strategy: SendStrategy,
        link: HandleLink,
        env: DriverEnv,
    ) -> Self {
        // An authenticated sink delivers each message with its peer's
        // properties, so the actor routes those receives itself.
        let authenticated_recv_sink = env
            .recv_sink_config
            .as_ref()
            .and_then(|config| config.authenticated_sink());

        let resources = Resources {
            compatibility: env.compatibility,
            io_pool: env.io_pool,
            inproc_registry: env.inproc_registry,
            #[cfg(feature = "iroh")]
            iroh_registry: env.iroh_registry,
            payload_pools: Arc::new(super::pools::Configuration::new(socket_type, &options)),
            #[cfg(target_os = "linux")]
            shm_send_pool: send_strategy.shm_send_pool(&options),
            compression_pool: None,
            recv_ip_rate_limiter: recv_ip_rate_limiter(&options),
            recv_sink_config: env.recv_sink_config,
            authenticated_recv_sink,
            first_with_properties: 0,
            recv_buf_pool: (env.compatibility == crate::routing::Compatibility::Native)
                .then(crate::engine::driver::RecvBufPool::new),
        };

        let late = link.shared.late_options.clone();
        let xpub_reports = xpub_reports::XpubReports::new(&options, late);

        Self {
            socket_type,
            link,
            mail: Mailboxes::new(),
            peers: FxHashMap::default(),
            next_peer_id: 0,
            first_identity: rand::random(),
            last_stream_routing_id: None,
            pending_receive: None,
            endpoints: EndpointTable::new(options.max_pending_handshakes),
            routing: Routing {
                send_strategy,
                recv_strategy: RecvStrategy::for_socket_type(socket_type),
                subscriptions: std::collections::BTreeMap::new(),
                joined_groups: new_joined_groups(),
                xpub_reports,
                peer_lanes: crate::engine::data_inbox::SenderLanes::default(),
            },
            resources,
            #[cfg(feature = "dart")]
            dart: Arc::new(DartSocketState::new(options.dart, socket_type)),
            close: CloseState::new(),
            options,
        }
    }

    async fn run(mut self) {
        let authenticated_sender = self.authenticated_sender();
        let mut authenticated_credit = pin!(reserve_authenticated(authenticated_sender.as_ref()));
        // Ends once every handle is gone, or after a close once every call that
        // had a place in the inbox arrived there.
        let mut commands_open = true;

        loop {
            let pending_peer = self.pending_receive.as_ref().map(|pending| pending.peer_id);
            // Closing drops a blocked receive, then starts a fresh reservation.
            if self.close.started && self.pending_receive.take().is_some() {
                authenticated_credit.set(reserve_authenticated(authenticated_sender.as_ref()));
            }

            let retry_receive = authenticated_sender.is_none();
            if !self.service_backlogs(pending_peer, retry_receive).await {
                self.teardown().await;
                return;
            }

            let linger_sleep = self.linger_sleep();
            let close_seen = self.close_drain_wait();
            let blocked_sender = self.blocked_sender();

            // Drained before the wait on close progress: loop again so the peers
            // get their close request without waiting on a select arm.
            if close_seen.is_some() && self.close_can_advance() {
                continue;
            }

            // Biased order: cancel and linger first, then caller commands and
            // internal events, then data. Backlogs above are drained every pass,
            // so data volume cannot hide control traffic.
            tokio::select! {
                biased;
                () = self.link.cancel.cancelled() => {
                    self.teardown().await;
                    return;
                }
                () = async { linger_sleep.unwrap().await }, if self.close.deadline.is_some() => {
                    self.teardown().await;
                    return;
                }
                () = self.close.progress.changed_after(close_seen.unwrap_or(0)), if close_seen.is_some() => {}
                cmd = self.link.cmd_rx.recv(), if commands_open => {
                    commands_open = self.handle_command_slot(cmd).await;
                }
                Some(evt) = self.mail.internal_rx.recv() => {
                    self.handle_internal_event(evt).await;
                }
                Some(completion) = self.mail.peer_completions.next(), if !self.mail.peer_completions.is_empty() => {
                    if let Ok(completion) = completion {
                        self.handle_peer_completion(completion).await;
                    }
                }
                Some((peer_id, event)) = self.mail.peer_control_rx.recv() => {
                    self.handle_peer_control(peer_id, event).await;
                }
                permit = &mut authenticated_credit,
                    if self.pending_receive.is_some() && authenticated_sender.is_some() => {
                    self.deliver_authenticated(permit).await;
                    authenticated_credit.set(reserve_authenticated(authenticated_sender.as_ref()));
                }
                () = receive_space(&self.link.recv_tx, blocked_sender.as_ref()), if retry_receive && self.pending_receive.is_some() => {}
                Ok(data) = std::future::poll_fn(|context| self.mail.peer_out_rx.as_mut().unwrap().poll_recv(context)),
                    if self.pending_receive.is_none() && self.mail.pending_peer_data.is_none() => {
                    self.drain_peer_data(data).await;
                }
                () = tokio::task::yield_now(),
                    if self.departures_wait() && self.pending_receive.is_none() => {}
            }
        }
    }

    /// Sender for receives that carry peer properties. `None` without an
    /// authenticated sink.
    fn authenticated_sender(&self) -> Option<crate::engine::AuthenticatedSender> {
        self.resources
            .authenticated_recv_sink
            .as_ref()
            .and_then(crate::engine::RecvSink::authenticated_sender)
    }

    /// Where a blocked receive with properties waits for space.
    fn blocked_sender(&self) -> Option<crate::engine::AuthenticatedSender> {
        self.pending_receive.as_ref()?.properties.as_ref()?;
        self.authenticated_sender()
    }

    /// Work done before every select: retry the blocked receive, then drain
    /// each backlog within its budget. Returns false once the actor must exit.
    async fn service_backlogs(&mut self, pending_peer: Option<u64>, retry_receive: bool) -> bool {
        if retry_receive {
            self.retry_pending_receive();
        }

        // A peer whose completion waited behind the blocked receive can retire
        // once that receive was admitted.
        if self.pending_receive.is_none()
            && let Some(peer_id) = pending_peer
        {
            self.retire_completed_peer(peer_id).await;
        }

        self.drain_peer_completions().await;
        self.drain_peer_control().await;
        self.retry_peer_data().await;
        self.drain_stream_disconnects().await;
        self.report_departed_peers();

        if self.request_peer_close_if_drained().await {
            return false;
        }

        !self.should_exit()
    }

    /// Hand the blocked receive to the authenticated sink with the credit
    /// reserved for it. A closed sink only loses the message.
    async fn deliver_authenticated(
        &mut self,
        permit: core::result::Result<
            crate::engine::AuthenticatedPermit<'_>,
            mpsc::error::SendError<()>,
        >,
    ) {
        let pending = self.pending_receive.take().unwrap();
        let peer_id = pending.peer_id;
        if let Ok(permit) = permit {
            // Authenticated receives always carry the peer's properties.
            self.resources
                .authenticated_recv_sink
                .as_ref()
                .unwrap()
                .send_authenticated_reserved(pending.message, pending.properties.unwrap(), permit);
        }

        self.retire_completed_peer(peer_id).await;
    }

    /// While closing, queued commands are drained and dropped. A closed
    /// command channel means every handle is gone. Returns whether another
    /// command can come.
    async fn handle_command_slot(&mut self, cmd: Option<SocketCommand>) -> bool {
        let more = cmd.is_some();
        match cmd {
            Some(_) if self.close.started => {}
            Some(c) => self.handle_command(c).await,
            None => {
                // All handles dropped. No caller can await an ack here,
                // but configured linger still controls background drain.
                self.begin_close(None, self.options.linger);
            }
        }

        more
    }

    #[expect(clippy::too_many_lines, reason = "one arm per command")]
    async fn handle_command(&mut self, cmd: SocketCommand) {
        match cmd {
            SocketCommand::Bind {
                endpoint,
                overrides,
                ack,
            } => {
                self.handle_bind_command(endpoint, overrides, ack).await;
            }
            SocketCommand::BindListener { listener, ack } => {
                self.keep_properties_from_now_on();
                let _ = ack.send(self.bind_listener(listener));
            }
            SocketCommand::Connect {
                endpoint,
                overrides,
                ack,
            } => {
                self.handle_connect_command(endpoint, overrides, ack).await;
            }
            SocketCommand::SetIpAllowlist { allowlist, ack } => {
                let _ = ack.send(self.set_ip_allowlist(allowlist));
            }
            SocketCommand::SetLibzmqOptions { options, ack } => {
                self.set_libzmq_options(*options);
                let _ = ack.send(());
            }
            SocketCommand::Subscribe { prefix, ack } => {
                self.change_topics(Command::Subscribe(prefix), ack);
            }
            SocketCommand::Unsubscribe { prefix, ack } => {
                self.change_topics(Command::Cancel(prefix), ack);
            }
            SocketCommand::Join { group, ack } => self.change_topics(Command::Join(group), ack),
            SocketCommand::Leave { group, ack } => self.change_topics(Command::Leave(group), ack),
            SocketCommand::TryChangeTopics { change, ack } => self.try_change_topics(change, ack),
            SocketCommand::SendUpstream(msg) => self.send_upstream(&msg),
            SocketCommand::Unbind { endpoint, ack } => {
                let _ = ack.send(self.unbind(&endpoint).await);
            }
            SocketCommand::UnbindAll { ack } => self.unbind_all(ack).await,
            SocketCommand::Disconnect { endpoint, ack } => {
                let _ = ack.send(self.disconnect(&endpoint).await);
            }
            SocketCommand::DisconnectPeer { connection_id, ack } => {
                let _ = ack.send(self.disconnect_peer(connection_id).await);
            }
            SocketCommand::QueryConnection { connection_id, ack } => {
                let _ = ack.send(self.peer_status(connection_id));
            }
            SocketCommand::QueryPeerInfo { routing_id, ack } => {
                let _ = ack.send(self.server_peer_info(routing_id));
            }
            SocketCommand::QueryConnections { ack } => {
                let _ = ack.send(self.ready_connections());
            }
            SocketCommand::MonitorWithSubscriptions { ack } => {
                let _ = ack.send(self.monitor_with_subscriptions());
            }
            SocketCommand::QueryStreamRoutingId { ack } => {
                let _ = ack.send(self.last_stream_routing_id.clone());
            }
            SocketCommand::QueryTopicsCount { ack } => {
                let _ = ack.send(self.topics_count());
            }
            SocketCommand::Close { ack, linger } => {
                self.begin_close(ack, linger.resolve(self.options.linger));
            }
        }
    }

    async fn handle_bind_command(
        &mut self,
        endpoint: Endpoint,
        overrides: EndpointOverrides,
        ack: oneshot::Sender<Result<Endpoint>>,
    ) {
        self.keep_properties_from_now_on();
        // Snapshot options now; later option changes must not affect this bind.
        let options = match self.capture_bind_options(&endpoint, overrides) {
            Ok(options) => options,
            Err(error) => {
                let _ = ack.send(Err(error));
                return;
            }
        };
        if let Err(error) = self.validate_setup_options(&endpoint, &options) {
            let _ = ack.send(Err(error));
        } else if endpoint_resolution::needs_dns(&endpoint) {
            self.start_endpoint_resolution(endpoint, options, endpoint_resolution::Ack::Bind(ack));
        } else {
            let bound = self.bind(endpoint, options).await;
            self.acknowledge_bind(bound, ack);
        }
    }

    /// Status of every peer past its handshake.
    fn ready_connections(&self) -> Vec<ConnectionStatus> {
        self.peers
            .iter()
            .filter_map(|(id, peer)| {
                peer.handshake
                    .ready
                    .then(|| self.peer_status(*id))
                    .flatten()
            })
            .collect()
    }

    /// The actor marks peers ready, registers subscriptions, and removes
    /// peers in the same steps that publish the matching monitor events, so
    /// the new stream carries exactly the changes after this snapshot.
    fn monitor_with_subscriptions(&self) -> (MonitorStream, Vec<PeerSubscriptions>) {
        let monitor = self.link.monitor.subscribe();
        let mut peers: Vec<_> = self
            .peers
            .iter()
            .filter(|(_, peer)| peer.handshake.ready)
            .filter_map(|(id, peer)| {
                Some(PeerSubscriptions {
                    peer: peer.handshake.info.clone()?,
                    prefixes: self.routing.send_strategy.peer_subscriptions(*id),
                })
            })
            .collect();

        peers.sort_unstable_by_key(|peer| peer.peer.connection_id);
        (monitor, peers)
    }

    /// A peer whose connection ended holds no place: it only waits for the
    /// application to take its events. The next peer also takes the place of an
    /// inproc one that is leaving, but waits for its end, see
    /// [`Self::handshake_waits`].
    pub(super) fn can_accept_ready_peer(&self) -> bool {
        max_peer_count(self.socket_type).is_none_or(|max| {
            let peers = self.peers.values();
            let live = peers.filter(|peer| peer.live() && !peer.leaving()).count();
            live < max
        })
    }
}

/// One limiter per socket, shared by all peers and keyed by remote IP.
fn recv_ip_rate_limiter(options: &Options) -> Option<Arc<SharedIpRateLimiter>> {
    options
        .recv_ip_rate_limit
        .map(SharedIpRateLimiter::new)
        .map(Arc::new)
}

/// Acknowledge a subscription or group change once every backlogged peer
/// took its protocol command and every inproc peer applied it. The waiting
/// happens off the actor, so slow peers backpressure the caller without
/// making the socket unresponsive.
fn ack_after_protocol_drain<T: Default + Send + 'static>(
    result: Result<subscriptions::ProtocolSent>,
    ack: oneshot::Sender<Result<T>>,
) {
    let mut sent = match result {
        Ok(sent) => sent,
        Err(error) => {
            let _ = ack.send(Err(error));
            return;
        }
    };

    if sent.is_done() {
        let _ = ack.send(Ok(T::default()));
    } else {
        tokio::spawn(async move {
            sent.wait().await;
            let _ = ack.send(Ok(T::default()));
        });
    }
}

#[cfg(test)]
mod tests;
