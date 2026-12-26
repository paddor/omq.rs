//! Receive paths that bypass the socket actor.

use super::PeerSetup;
use crate::engine::RecvSink;
use crate::socket::actor::lifecycle::PeerLifecycle;
use crate::socket::actor::{AnyStream, ConnectionDriver, SocketDriver, SocketType};
use crate::socket::recv::latest::{Lane, LatestSink};
use std::sync::Arc;

/// The wire peer that a receive path is for.
#[derive(Clone, Copy)]
pub(super) struct WireReceiver {
    peer_id: u64,
    lane: Lane,
    /// Of its endpoint.
    recv_hwm: usize,
}

impl WireReceiver {
    pub(super) fn new(peer_id: u64, peer: &PeerSetup) -> Self {
        Self {
            peer_id,
            lane: peer.lane,
            recv_hwm: peer.options.recv_queue_capacity(),
        }
    }
}

pub(super) fn attach_recv_bypass(
    socket: &mut SocketDriver,
    peer_driver: ConnectionDriver<AnyStream>,
    peer: WireReceiver,
) -> ConnectionDriver<AnyStream> {
    if socket.socket_type == SocketType::Dish && peer_driver.uses_shm() {
        // DISH's only receive transform is validating group + body. SHM
        // drivers can do that before the existing per-peer receive queue.
        return attach_yring_recv_bypass(socket, peer_driver, peer, false)
            .with_recv_parts(SocketType::Dish.recv_parts());
    }

    let rep_latency = socket.socket_type == SocketType::Rep && socket.uses_latency_profile();
    if !can_bypass_actor_recv(socket.socket_type) && !rep_latency {
        return peer_driver;
    }

    let has_authenticated_sink = socket
        .resources
        .recv_sink_config
        .as_ref()
        .is_some_and(|config| config.authenticated_sink().is_some());
    let can_use_direct_sink = has_authenticated_sink
        || can_use_yring_recv_bypass(socket.socket_type, socket.uses_latency_profile());

    if can_use_direct_sink {
        attach_yring_recv_bypass(socket, peer_driver, peer, rep_latency)
    } else if rep_latency || matches!(socket.socket_type, SocketType::Server | SocketType::Req) {
        let sink = RecvSink::Channel(socket.link.recv_tx.clone());
        peer_driver.with_recv_sink(wrap_routed_sink(
            socket.socket_type,
            peer.peer_id,
            sink,
            rep_latency,
        ))
    } else {
        peer_driver.with_recv_direct(socket.link.recv_tx.clone())
    }
}

fn attach_yring_recv_bypass(
    socket: &mut SocketDriver,
    peer_driver: ConnectionDriver<AnyStream>,
    peer: WireReceiver,
    rep_latency: bool,
) -> ConnectionDriver<AnyStream> {
    let WireReceiver {
        peer_id,
        lane,
        recv_hwm,
    } = peer;
    if let Some(mut latest) = socket.latest_sink(peer_id, lane) {
        if peer_driver.uses_shm() {
            latest = latest.copying();
        }
        return peer_driver.with_recv_sink(RecvSink::Conflate(latest));
    }

    let authenticated = socket
        .resources
        .recv_sink_config
        .as_ref()
        .and_then(|config| {
            config.authenticated_sink()?;
            // A wire peer owns a distinct lane. Cloning the root sink would
            // make unrelated peers share its capacity and FIFO ordering.
            config.take_sink_in_lane(peer_id, lane, recv_hwm)
        });

    let sink = if let Some(sink) = authenticated {
        sink
    } else {
        socket
            .resources
            .recv_sink_config
            .as_ref()
            .and_then(|cfg| cfg.take_sink_in_lane(peer_id, lane, recv_hwm))
            .unwrap_or_else(|| {
                if let Some(fanin) = &socket.link.spsc.fanin {
                    let shared = recv_hwm == socket.options.recv_queue_capacity();
                    let lane = FaninProducer::Wire((!shared).then_some(recv_hwm));
                    return fanin_recv_sink(fanin, &socket.link.recv_tx, lane);
                }

                PeerLifecycle::new(socket).yring_sink(peer_id, recv_hwm, None)
            })
    };

    peer_driver.with_recv_sink(wrap_routed_sink(
        socket.socket_type,
        peer_id,
        sink,
        rep_latency,
    ))
}

impl SocketDriver {
    /// Sink that keeps only the peer's latest message, if the socket
    /// conflates. It comes before all other queues, also those of a binding,
    /// which would keep every message.
    pub(in crate::socket::actor) fn latest_sink(
        &self,
        peer_id: u64,
        lane: Lane,
    ) -> Option<LatestSink> {
        let slot = self.link.spsc.conflate_slot.clone()?;
        Some(LatestSink::new(slot, lane, peer_id))
    }
}

/// Wrap a peer's sink for routed receives: REP saves the envelope (when
/// `rep`), SERVER and REQ tag messages with the peer's routing ID.
pub(in crate::socket::actor) fn wrap_routed_sink(
    socket_type: SocketType,
    peer_id: u64,
    sink: RecvSink,
    rep: bool,
) -> RecvSink {
    if rep {
        RecvSink::rep(sink, peer_id)
    } else if matches!(socket_type, SocketType::Server | SocketType::Req) {
        RecvSink::server(
            sink,
            server_routing_id(peer_id).expect("SERVER/REQ peer ID checked"),
        )
    } else {
        sink
    }
}

/// How a peer joins the socket's fan-in queue.
#[derive(Clone, Copy, Debug)]
pub(in crate::socket::actor) enum FaninProducer {
    /// Wire peer, with a lane capacity unless it is the default one.
    Wire(Option<usize>),
    /// Inproc receive port with its own lane capacity.
    Inproc(usize),
    /// DART peer with its own lane capacity; DART flushes deferred
    /// publications itself.
    #[cfg(feature = "dart")]
    Dart(usize),
}

pub(in crate::socket::actor) fn fanin_recv_sink(
    fanin: &Arc<crate::socket::fanin::Fanin>,
    recv_tx: &Arc<crate::socket::recv::SharedRecvPipe>,
    kind: FaninProducer,
) -> RecvSink {
    let producer = match kind {
        FaninProducer::Wire(None) => fanin.register(),
        FaninProducer::Wire(Some(capacity)) => fanin.register_wire(capacity),
        FaninProducer::Inproc(capacity) => fanin.register_with_capacity(capacity),
        #[cfg(feature = "dart")]
        FaninProducer::Dart(capacity) => fanin.register_dart(capacity),
    };

    if let Some(producer) = producer {
        return RecvSink::Fanin(crate::socket::fanin::Sink::owned(producer));
    }

    // Close/drop can shut down fan-in before the actor handles a connection
    // event. Keep receive closed without preventing outbound linger drain.
    recv_tx.close();

    RecvSink::Channel(recv_tx.clone())
}

pub(in crate::socket::actor) fn can_bypass_actor_recv(t: SocketType) -> bool {
    matches!(
        t,
        SocketType::Pull
            | SocketType::Dealer
            | SocketType::Req
            | SocketType::Sub
            | SocketType::XSub
            | SocketType::Pair
            | SocketType::Client
            | SocketType::Server
            | SocketType::Channel
            | SocketType::Gather
    )
}

pub(in crate::socket::actor) fn server_routing_id(peer_id: u64) -> Option<u32> {
    peer_id.checked_add(1).and_then(|id| u32::try_from(id).ok())
}

pub(super) fn can_use_yring_recv_bypass(t: SocketType, latency_profile: bool) -> bool {
    can_bypass_actor_recv(t) && t != SocketType::Client && (t != SocketType::Req || latency_profile)
}
