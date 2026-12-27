//! Send queues of `connect()` routes, kept across their connections.
//!
//! A connect route's queue takes sends before any connection exists. Each
//! connection borrows its read end and gives it back when it ends, so the
//! redial sends what is still queued. A connection lost before READY took
//! nothing; one lost after READY loses only what it took out, as in libzmq.
//!
//! The queue of a ROUTER is for one peer identity. It takes sends from the
//! first connection on, and as long as no other connection has the identity.

use std::sync::atomic::Ordering;

use bytes::Bytes;
use omq_proto::Options;

use super::endpoints::DialStart;
use super::{DialerEntry, Endpoint, PeerEntry, SocketDriver, SocketType};
use crate::engine::{SendPipeConsumer, SendPipeHome, SendPipeLease, SendPipeProducer};
use crate::routing::ConnectPipe;

/// The send queue of one connect route.
#[derive(Debug, Default)]
pub(super) struct RouteQueue {
    /// The read end while no connection holds it.
    home: SendPipeHome,
    /// The write end while it is out of routing: until the redial of a lost
    /// connection, while a direct inproc connection takes sends itself, and
    /// while the route has no connection but needs one to take sends.
    parked: Option<SendPipeProducer>,
    /// The route takes sends only while it is connected.
    needs_connection: bool,
}

impl RouteQueue {
    pub(super) fn new(pipe: Option<ConnectPipe>, needs_connection: bool) -> Self {
        let (rx, parked) = pipe.map(|pipe| (pipe.rx, pipe.held)).unzip();
        Self {
            home: rx.map(SendPipeHome::new).unwrap_or_default(),
            parked: parked.flatten(),
            needs_connection,
        }
    }

    pub(super) fn needs_connection(&self) -> bool {
        self.needs_connection
    }
}

/// How messages get into the queue of a connect route.
struct RouteSends<'a> {
    /// The identity of its peer. A ROUTER can know it only once the route had a
    /// connection.
    identity: Option<&'a Bytes>,
    /// Only once the route has a connection.
    held: bool,
}

/// Both ends of a queue on their way to the route that redials it.
pub(super) struct CarriedQueue {
    from_route: u64,
    tx: SendPipeProducer,
    rx: SendPipeConsumer,
}

impl CarriedQueue {
    pub(super) fn into_ends(self) -> (SendPipeProducer, SendPipeConsumer) {
        (self.tx, self.rx)
    }
}

impl SocketDriver {
    /// The queue of the new connect route `route_id`, and in `start` the identity
    /// of its peer, if that is known.
    pub(super) fn route_queue(
        &mut self,
        route_id: u64,
        endpoint: &Endpoint,
        options: &Options,
        start: &mut DialStart,
    ) -> RouteQueue {
        let kept = start.peer_identity.take();
        start.peer_identity = kept.or_else(|| self.connect_identity(route_id, options));
        let needs_connection = start
            .needs_connection
            .unwrap_or_else(|| self.new_route_needs_connection(endpoint));
        let sends = RouteSends {
            identity: start.peer_identity.as_ref(),
            held: needs_connection,
        };
        let pipe = self.route_send_pipe(route_id, start.queue.take(), options, sends);

        RouteQueue::new(pipe, needs_connection)
    }

    /// The send pipe of a new connect route: a carried queue, or a new one.
    fn route_send_pipe(
        &mut self,
        route_id: u64,
        queue: Option<CarriedQueue>,
        options: &Options,
        RouteSends { identity, held }: RouteSends<'_>,
    ) -> Option<ConnectPipe> {
        let by_identity = matches!(self.socket_type, SocketType::Router | SocketType::Stream);
        // The latency profile sends to its peers without a queue.
        if by_identity && (identity.is_some() || self.routing.send_strategy.needs_peer_send_pipe())
        {
            if self.socket_type == SocketType::Stream && options.libzmq.connect_routing_id.is_none()
            {
                self.last_stream_routing_id = identity.cloned();
            }

            let (tx, rx) = queue.map_or_else(
                || crate::engine::send_pipe(options.send_queue_capacity()),
                CarriedQueue::into_ends,
            );
            // Sends to a STREAM peer wait for it anyway.
            let held = held && self.socket_type == SocketType::Router;
            let Some(identity) = identity.filter(|_| !held) else {
                return Some(ConnectPipe { rx, held: Some(tx) });
            };

            let routes = &mut self.routing.send_strategy;
            routes.insert_named_pipe(route_id, identity.clone(), tx);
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

    /// Lend a route's queue to its new connection.
    pub(super) fn lend_route_queue(&self, route_id: u64) -> Option<SendPipeLease> {
        self.endpoints.dialer(route_id)?.queue.home.lend()
    }

    /// Whether a lost peer's route keeps its queue for the redial. A ready
    /// REQ peer may have sent the request, and its loss ends the wait for the
    /// reply; a kept copy would arrive as a second request. What a ROUTER sent
    /// to a peer is not for another one.
    pub(super) fn keeps_route_queue(&self, peer: &PeerEntry) -> bool {
        let drops = match self.socket_type {
            SocketType::Req => peer.handshake.ready && !self.returned_request(peer),
            SocketType::Router => self
                .endpoints
                .dialer(peer.origin.route_id)
                .is_some_and(|dialer| dialer.peer_identity.is_none()),
            _ => false,
        };

        peer.origin.side.is_connect() && !drops
    }

    /// The identity that a route's peer has also after the redial. That of a
    /// STREAM names one connection.
    pub(super) fn kept_identity(&self, dialer: &DialerEntry) -> Option<Bytes> {
        let identity = dialer.peer_identity.clone();
        identity.filter(|_| self.socket_type == SocketType::Router)
    }

    /// Whether a lost inproc connection left the request in its route's
    /// queue. The bound socket can go away before it takes the request.
    fn returned_request(&self, peer: &PeerEntry) -> bool {
        matches!(peer.origin.endpoint, Endpoint::Inproc { .. })
            && self
                .endpoints
                .dialer(peer.origin.route_id)
                .is_some_and(|dialer| dialer.queue.home.holds_messages())
    }

    /// Take back what a lost inproc connection did not deliver. A REQ then
    /// still waits for its request's reply, from the next connection.
    pub(super) fn reclaim_route_queue(&self, peer_id: u64, peer: &PeerEntry) {
        if let Some(sender) = &peer.handle.routes.inproc {
            sender.return_backlog();
        }

        if self.socket_type == SocketType::Req && self.returned_request(peer) {
            self.link
                .shared
                .req_awaiting_reply
                .request_returned(peer.origin.route_id, peer_id);
        }
    }

    /// Keep the producer that a direct inproc connection replaced, for the
    /// route's next connection.
    pub(super) fn park_replaced_producer(&mut self, route_id: u64, tx: SendPipeProducer) {
        if let Some(dialer) = self.endpoints.dialer_mut(route_id) {
            dialer.queue.parked = Some(tx);
        }
    }

    /// Keep the producer of a removed peer's route until the redial. A route
    /// that cannot keep it drops it, and a REQ request queued there is lost.
    pub(super) fn park_route_producer(&mut self, peer: &PeerEntry, tx: SendPipeProducer) {
        let route_id = peer.origin.route_id;
        if self.keeps_route_queue(peer)
            && let Some(dialer) = self.endpoints.dialer_mut(route_id)
        {
            // Behind a ready inproc connection the route's own producer is
            // parked already, and `tx` ends with the connection.
            dialer.queue.parked.get_or_insert(tx);
            return;
        }

        drop(tx);
        self.link.shared.req_awaiting_reply.route_removed(route_id);
    }

    /// Whether early sends to a new route wait for
    /// [`Self::release_route_producer`], as the socket's setting says now.
    pub(super) fn new_route_needs_connection(&self, endpoint: &Endpoint) -> bool {
        let inproc = matches!(endpoint, Endpoint::Inproc { .. });
        !inproc && self.link.shared.connections_only.load(Ordering::Relaxed)
    }

    /// Route sends to a held queue, as the connection to the peer `identity` is
    /// ready.
    pub(super) fn release_route_producer(&mut self, route_id: u64, identity: &Bytes) {
        let routes = &mut self.routing.send_strategy;
        let by_identity = self.socket_type == SocketType::Router;
        let Some(dialer) = self.endpoints.dialer_mut(route_id) else {
            return;
        };

        let held = dialer.queue.needs_connection || by_identity;
        let held = held.then(|| dialer.queue.parked.take()).flatten();
        // Without a queue, the route of a ROUTER ends with its connection.
        if by_identity && (held.is_some() || dialer.peer_identity.is_some()) {
            dialer.peer_identity = Some(identity.clone());
        }

        match held {
            Some(tx) if by_identity => routes.insert_named_pipe(route_id, identity.clone(), tx),
            Some(tx) => routes.redial_connect_pipe(route_id, route_id, Some(tx)),
            None => {}
        }
    }

    /// The connection of route `route_id` has the peer `identity` now. Other
    /// connect routes to it have lost it, and with it what they queued.
    pub(super) fn drop_queues_for(&mut self, identity: &Bytes, route_id: u64) {
        if self.socket_type != SocketType::Router {
            return;
        }

        let routes = &mut self.routing.send_strategy;
        for dialer in &mut self.endpoints.dialers {
            if dialer.route_id == route_id || dialer.peer_identity.as_ref() != Some(identity) {
                continue;
            }

            dialer.peer_identity = None;
            // `None` if the route has a connection, which goes on for now.
            let waiting = routes.connection_removed(dialer.route_id, dialer.route_id, false);
            let borrowed = dialer.queue.home.take().is_none();
            dialer.queue.parked = waiting.filter(|_| borrowed);
        }
    }

    /// Whether no accepted message waits in a send queue. A queue that a lost
    /// connection gave back is out of routing until the redial.
    pub(super) fn sends_drained(&self) -> bool {
        self.routing.send_strategy.is_drained()
            && self.parked_producers().all(SendPipeProducer::is_empty)
            && self.endpoints.dialers.iter().all(|d| d.upstream.is_empty())
    }

    /// Signal `close.progress` when a send queue drains.
    pub(super) fn watch_send_queues(&self) {
        self.routing.send_strategy.watch_close(&self.close.progress);
        for tx in self.parked_producers() {
            tx.watch_close(&self.close.progress);
        }
    }

    fn parked_producers(&self) -> impl Iterator<Item = &SendPipeProducer> {
        self.endpoints
            .dialers
            .iter()
            .filter_map(|dialer| dialer.queue.parked.as_ref())
    }

    /// Whether a dial route without a connection dials again. A close that
    /// still lingers redials while the route holds messages, so that the next
    /// connection takes them.
    pub(super) fn redials_route(&self, route_id: u64) -> bool {
        if !self.close.started {
            return true;
        }

        self.close.lingers() && self.route_holds_messages(route_id)
    }

    fn route_holds_messages(&self, route_id: u64) -> bool {
        let dialer = self.endpoints.dialer(route_id);
        if dialer.is_some_and(|dialer| !dialer.upstream.is_empty()) {
            return true;
        }

        let parked = dialer.and_then(|dialer| dialer.queue.parked.as_ref());

        match parked {
            Some(tx) => !tx.is_empty(),
            // The queue of a connection that never became a peer is still in
            // routing.
            None => !self.routing.send_strategy.is_drained(),
        }
    }

    /// Take a route's queue out of routing for the dial loop that replaces
    /// the route. `None` drops the queue: `keep` is false, the route never
    /// had one, or a connection still holds its read end.
    pub(super) fn take_route_queue(&mut self, route_id: u64, keep: bool) -> Option<CarriedQueue> {
        let (parked, rx) = self
            .endpoints
            .dialer_mut(route_id)
            .map_or((None, None), |dialer| {
                (dialer.queue.parked.take(), dialer.queue.home.take())
            });
        // An ended inproc peer can still have its own producer in routing.
        let routed = self.routing.send_strategy.take_connect_pipe(route_id, keep);
        let tx = parked.or(routed);

        if keep && let (Some(tx), Some(rx)) = (tx, rx) {
            return Some(CarriedQueue {
                from_route: route_id,
                tx,
                rx,
            });
        }

        self.remove_connect_route(route_id);
        None
    }

    /// Route sends into a carried queue under its new route ID, unless it is
    /// `held`.
    pub(super) fn register_carried_queue(
        &mut self,
        route_id: u64,
        queue: CarriedQueue,
        held: bool,
    ) -> ConnectPipe {
        let (held, tx) = if held {
            (Some(queue.tx), None)
        } else {
            (None, Some(queue.tx))
        };
        self.routing
            .send_strategy
            .redial_connect_pipe(queue.from_route, route_id, tx);
        self.link
            .shared
            .req_awaiting_reply
            .route_moved(queue.from_route, route_id);

        ConnectPipe { rx: queue.rx, held }
    }
}
