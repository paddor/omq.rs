//! Inproc peer setup: ports, send and receive paths, and the peer driver.

use super::recv_bypass::{FaninProducer, fanin_recv_sink, wrap_routed_sink};
use super::{PeerChannels, PeerEntry, PeerSetup, can_bypass_actor_recv, make_send_pipe};
use crate::engine::connection_messages::ConnectionMessages;
use crate::engine::send_pipe::SendPipeProducerHandle;
use crate::engine::{RecvSink, SendPipeLease};
use crate::socket::actor::inproc_driver::{
    InprocChannels, InprocDriverCtx, ReceiveRoutes, RelayOutside, SendRoutes, inproc_peer_driver,
};
use crate::socket::actor::lifecycle::PeerLifecycle;
use crate::socket::actor::{InprocConn, SocketDriver, SocketType};
use crate::socket::recv::latest::Lane;
use omq_proto::options::Options;
use omq_proto::proto::command::PeerProperties;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Inproc peers whose relay task has not reported the handshake yet, in the
/// order of their connections. The relay tasks run on different threads, so a
/// newer one can report first.
#[derive(Default)]
pub(in crate::socket::actor) struct InprocHandshakes(VecDeque<(u64, Arc<PeerProperties>)>);

impl InprocHandshakes {
    /// Take peer `reported` and those that connected before it. None is left
    /// if a newer connection reported earlier.
    pub(in crate::socket::actor) fn take_through(
        &mut self,
        reported: u64,
    ) -> Vec<(u64, Arc<PeerProperties>)> {
        self.0
            .binary_search_by_key(&reported, |(peer_id, _)| *peer_id)
            .map_or_else(|_| Vec::new(), |last| self.0.drain(..=last).collect())
    }

    /// The connection of this peer ended without a report.
    pub(in crate::socket::actor) fn forget(&mut self, peer_id: u64) {
        self.0.retain(|(waiting, _)| *waiting != peer_id);
    }
}

/// The peer that a receive sink is for.
#[derive(Clone, Copy)]
struct InprocSource {
    peer_id: u64,
    lane: Lane,
    peer_send_hwm: usize,
    /// Of the endpoint.
    recv_hwm: usize,
    max_message_size: Option<usize>,
}

impl InprocSource {
    /// The queue is the whole pipe between both sockets, as in libzmq.
    fn capacity(self) -> usize {
        self.recv_hwm.saturating_add(self.peer_send_hwm)
    }
}

/// The limit for the messages of an inproc peer. libzmq has none there.
fn inproc_size_limit(options: &Options) -> Option<usize> {
    if options.libzmq.limits_each_frame {
        return None;
    }

    options.max_message_size
}

/// Receive sink for an inproc peer that has no receive port. Its
/// messages are relayed by the peer task. Sockets with a fan-in queue
/// always have a port, so that queue never appears here.
fn inproc_sink(socket: &SocketDriver, source: InprocSource) -> Option<RecvSink> {
    let mut recv_sink = take_inproc_recv_sink(socket, source);
    if matches!(socket.socket_type, SocketType::Server | SocketType::Req) {
        // Routed receives need a sink that tags each message.
        recv_sink.get_or_insert_with(|| RecvSink::Channel(socket.link.recv_tx.clone()));
    }

    let rep = socket.socket_type == SocketType::Rep;
    recv_sink.map(|sink| wrap_routed_sink(socket.socket_type, source.peer_id, sink, rep))
}

/// Inproc fast path: no codec, greeting, or frame headers. The peers
/// exchanged socket type and identity during connect, so the handshake
/// succeeds at once and a small relay task carries messages and commands.
pub(in crate::socket::actor) fn spawn_inproc_peer(
    socket: &mut SocketDriver,
    mut conn: InprocConn,
    peer: PeerSetup,
) {
    let peer_id = match admit_inproc_peer(socket, conn.peer.socket_type) {
        Ok(peer_id) => peer_id,
        Err(reason) => {
            // No peer entry exists, so no driver reports this. A connect
            // route is redialed by the caller.
            socket.link.monitor.publish(peer.handshake_failed(reason));
            return;
        }
    };
    // Before the peer entry exists: a closed actor output then leaves no
    // entry without a task behind.
    let Ok(peer_output) = socket.mail.peer_out_tx.try_register() else {
        return;
    };

    let ends = register_inproc_peer(socket, peer_id, &mut conn, peer);
    spawn_inproc_driver(socket, peer_id, conn, ends, peer_output);
}

/// Driver-side ends of an inproc peer that is already in the peer table.
struct InprocDriverEnds {
    inbox: crate::engine::control_inbox::Receiver,
    data_inbox: crate::engine::data_inbox::Receiver,
    cancel: tokio_util::sync::CancellationToken,
    max_message_size: Option<usize>,
    recv_sink: Option<RecvSink>,
    send_pipe_rx: SendPipeLease,
    messages: ConnectionMessages,
    probe_router: bool,
    outbound: Option<crate::transport::inproc::InprocSender>,
    partner_port: Option<Arc<crate::transport::inproc::InprocPort>>,
    io_assignment: crate::context::IoThreadLease,
}

/// Choose send and receive routes and insert the peer entry. Takes the
/// outbound port from `conn`; the rest goes to the driver.
fn register_inproc_peer(
    socket: &mut SocketDriver,
    peer_id: u64,
    conn: &mut InprocConn,
    mut peer: PeerSetup,
) -> InprocDriverEnds {
    let dialed = peer.side.is_connect();
    let messages = ConnectionMessages::for_inproc(socket.socket_type, &peer.options, dialed);
    let probe_router =
        super::probes_router(socket.socket_type, &socket.link.shared.late_options, &peer);
    let partner_port = conn.outbound.clone();
    // As much as the ring behind the partner's port holds.
    let ring_hwm = peer
        .options
        .send_queue_capacity()
        .saturating_add(conn.peer_recv_hwm);
    // This task has to send these ahead of the messages of the handle.
    let relays = probe_router || messages.hello.is_some();
    let outbound = conn.outbound.take().filter(|_| !relays);
    let (send_pipe, send_pipe_rx, outbound) = inproc_send_path(
        socket,
        outbound.map(|port| (port, ring_hwm)),
        peer.send_pipe_rx.take().unwrap_or_default(),
        &peer.options,
    );
    // Without a direct route, the messages for this peer wait on its inbox.
    let queues = outbound.is_none() && socket.routing.send_strategy.routes_by_inbox();
    let PeerChannels {
        mut handle,
        control,
        data,
    } = socket.peer_channels(queues, &peer.options);
    let cancel = handle.cancel.clone();
    let source = InprocSource {
        peer_id,
        lane: peer.lane,
        peer_send_hwm: conn.peer_send_hwm,
        recv_hwm: peer.options.recv_queue_capacity(),
        max_message_size: inproc_size_limit(&peer.options),
    };
    let (recv_sink, inproc_inbound) =
        inproc_receive_path(socket, source, conn.inbound.as_ref(), &cancel);
    let io_assignment = socket.resources.io_pool.reserve_thread();

    handle.routes.send_pipe = send_pipe;
    handle.routes.inproc.clone_from(&outbound);
    // A `connect` waits for this side's first commands, sent once the
    // peer is ready.
    if let Some(waiter) = conn.connect_waiter.take() {
        conn.settle.outgoing.register(waiter);
    }
    let mut entry = PeerEntry {
        inproc_inbound,
        inproc_settle: Some(conn.settle.clone()),
        subscriptions: socket.subscription_ledger(),
        ..PeerEntry::new(peer.into_origin(io_assignment.index()), handle)
    };
    entry.handshake.admission = conn.admission.take();
    PeerLifecycle::new(socket).insert_peer(peer_id, entry);

    InprocDriverEnds {
        inbox: control,
        data_inbox: data,
        cancel,
        max_message_size: source.max_message_size,
        recv_sink,
        send_pipe_rx,
        messages,
        probe_router,
        partner_port,
        outbound,
        io_assignment,
    }
}

/// Spawn the relay task for a registered inproc peer on its IO thread.
fn spawn_inproc_driver(
    socket: &mut SocketDriver,
    peer_id: u64,
    conn: InprocConn,
    ends: InprocDriverEnds,
    peer_output: crate::engine::actor_output::DataSender,
) {
    let mut ends = ends;
    let peer_props = PeerProperties::default()
        .with_socket_type(conn.peer.socket_type)
        .with_identity(conn.peer.identity.clone());
    let peer_props = Arc::new(peer_props);
    if let Some(sink) = &mut ends.recv_sink {
        sink.set_peer_properties(peer_props.clone());
    }
    let handshakes = &mut socket.mail.inproc_handshakes;
    handshakes.0.push_back((peer_id, peer_props.clone()));
    // Without a port or sink, messages go straight into the shared pipe.
    let recv_direct = (can_bypass_actor_recv(socket.socket_type)
        && ends.recv_sink.is_none()
        && conn.inbound.is_none())
    .then(|| socket.link.recv_tx.clone());

    let subscriptions = socket
        .peers
        .get(&peer_id)
        .and_then(|peer| peer.subscriptions.clone());
    let completion = socket.reserve_completion(peer_id);

    let ctx = InprocDriverCtx {
        peer_out: crate::engine::actor_output::PeerOutput::actor(peer_output),
        subscriptions: socket.subscription_gate(peer_id, subscriptions),
        completion,
        peer_id,
        cancel: ends.cancel,
        settle: conn.settle,
        max_message_size: ends.max_message_size,
        receive: ReceiveRoutes {
            inbound: conn.inbound,
            recv_sink: ends.recv_sink,
            recv_direct,
            socket_close_state: socket.link.recv_tx.clone(),
        },
        send: SendRoutes::new(
            ends.outbound,
            ends.send_pipe_rx,
            ends.partner_port,
            ends.probe_router,
        ),
        messages: ends.messages,
        outside: RelayOutside {
            peer_control: socket.mail.peer_control_tx.clone(),
            peer_props,
            blocking_recv_waker: socket.link.spsc.blocking_recv_waker.clone(),
        },
    };

    let channels = InprocChannels {
        out: conn.out,
        in_rx: conn.in_rx,
        data_inbox: ends.data_inbox,
        inbox: ends.inbox,
    };
    let driver = inproc_peer_driver(channels, ctx);

    let task = socket
        .resources
        .io_pool
        .spawn_leased(ends.io_assignment, driver);
    socket.set_peer_task(peer_id, task);
}

/// Allocate a peer id if this socket can take another ready peer of
/// `peer_type`; else the reason it cannot.
///
/// Monitors know the connection by its id already, so a refused one uses up
/// its id, too.
fn admit_inproc_peer(
    socket: &mut SocketDriver,
    peer_type: SocketType,
) -> Result<u64, &'static str> {
    let peer_id = socket.alloc_routable_peer_id();
    if !socket.can_accept_ready_peer() {
        return Err("socket peer limit reached");
    }

    if !omq_proto::proto::is_compatible(socket.socket_type, peer_type) {
        return Err("incompatible socket types");
    }

    peer_id.ok_or("no routable peer id left")
}

/// Pick the inproc send route: the handle-side pipe and, when sends go
/// straight to the peer, the direct sender. `outbound` is the peer's port with
/// the size of the ring behind it.
fn inproc_send_path(
    socket: &SocketDriver,
    outbound: Option<(Arc<crate::transport::inproc::InprocPort>, usize)>,
    route_queue: SendPipeLease,
    options: &omq_proto::Options,
) -> (
    Option<SendPipeProducerHandle>,
    SendPipeLease,
    Option<crate::transport::inproc::InprocSender>,
) {
    // Sends go straight into the peer's receive queue when both the peer
    // and this socket's send strategy support it. The connect-side pipe,
    // if any, becomes that route's backlog.
    let outbound = outbound.filter(|_| {
        !socket.options.conflate && socket.routing.send_strategy.supports_inproc_direct()
    });

    if let Some((port, ring_hwm)) = outbound {
        // This side can be ready before the peer opens its port.
        let welcomes = socket.options.libzmq.welcome_message.is_some();
        if welcomes || socket.routing.send_strategy.loses_early_sends() {
            port.hold_early(ring_hwm);
        }

        let sender = crate::transport::inproc::InprocSender::new(port, route_queue);
        let pipe = crate::engine::inproc_send_pipe(sender.clone());
        let handle = Some(Arc::new(Mutex::new(Some(pipe))));
        (handle, SendPipeLease::default(), Some(sender))
    } else if route_queue.get().is_some() {
        (None, route_queue, None)
    } else {
        let (send_pipe, send_pipe_rx) = make_send_pipe(socket, options);
        let send_pipe_rx = send_pipe_rx.map(SendPipeLease::owned);
        (send_pipe, send_pipe_rx.unwrap_or_default(), None)
    }
}

type InprocInbound = (
    Arc<crate::transport::inproc::InprocPort>,
    crate::transport::inproc::OpenPort,
);

/// Pick the inproc receive route: a sink for the relay task, or the
/// receive port to open once the peer is ready.
fn inproc_receive_path(
    socket: &mut SocketDriver,
    source: InprocSource,
    inbound: Option<&Arc<crate::transport::inproc::InprocPort>>,
    cancel: &tokio_util::sync::CancellationToken,
) -> (Option<RecvSink>, Option<InprocInbound>) {
    // With a receive port, every inbound message enters this connection's
    // ring through it: the peer's own threads when it sends directly, this
    // peer task otherwise.
    let Some(port) = inbound else {
        return (inproc_sink(socket, source), None);
    };

    let sink = inproc_port_sink(socket, source);
    let open = crate::transport::inproc::OpenPort {
        sink,
        identity: None,
        max_message_size: source.max_message_size,
        cancel: cancel.clone(),
    };

    (None, Some((port.clone(), open)))
}

/// Sink behind an inproc receive port: one ring for this connection,
/// sized for the peer's send HWM plus this socket's receive HWM. The
/// socket's receive path drains it directly. Sockets that keep only the
/// latest message, or that hand an external consumer their own ring, use
/// that queue instead.
fn inproc_port_sink(socket: &mut SocketDriver, source: InprocSource) -> RecvSink {
    let peer_id = source.peer_id;
    let sink = take_inproc_recv_sink(socket, source).unwrap_or_else(|| {
        let cap = source.recv_hwm.saturating_add(source.peer_send_hwm.max(1));

        if let Some(fanin) = &socket.link.spsc.fanin
            && fanin.source_aware()
        {
            return fanin_recv_sink(fanin, &socket.link.recv_tx, FaninProducer::Inproc(cap));
        }

        PeerLifecycle::new(socket).yring_sink(peer_id, cap, Some(source.peer_send_hwm))
    });

    let rep = socket.socket_type == SocketType::Rep;
    wrap_routed_sink(socket.socket_type, peer_id, sink, rep)
}

fn take_inproc_recv_sink(socket: &SocketDriver, source: InprocSource) -> Option<RecvSink> {
    if let Some(latest) = socket.latest_sink(source.peer_id, source.lane) {
        return Some(RecvSink::Conflate(latest));
    }

    if !can_bypass_actor_recv(socket.socket_type) && socket.socket_type != SocketType::Rep {
        return None;
    }

    let sinks = socket.resources.recv_sink_config.as_ref()?;
    sinks.take_sink_in_lane(source.peer_id, source.lane, source.capacity())
}
