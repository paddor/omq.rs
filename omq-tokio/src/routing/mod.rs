//! Routing strategies: per-socket-type send and recv policy.
//!
//! Each socket type pairs a [`SendStrategy`] (what happens when the user
//! calls `send`?) with a [`RecvStrategy`] (where do incoming messages go?).
//!
//! | Type        | Send                                  | Recv                  |
//! |-------------|---------------------------------------|-----------------------|
//! | PUSH/PAIR   | `RoundRobin` (work-stealing)            | `FairQueue`             |
//! | PULL        | None                                  | `FairQueue`             |
//! | DEALER      | `RoundRobin`                            | `FairQueue`             |
//! | PUB         | `FanOut` (subscription-filtered)        | None                  |
//! | SUB/XSUB    | None (sends SUBSCRIBE/CANCEL only)    | `FairQueue`             |
//! | ROUTER      | Identity (peer lookup by first frame) | `IdentityRecv` (prefix) |
//!
//! With `Options::conflate`, PUB, XPUB, and RADIO send through `Conflate`. The
//! other types that support it only change the mode of their send pipes.
//! REP envelope save/restore lives at the socket-type wiring level.

pub(crate) mod exclusive;
pub(crate) mod fan_out;
pub(crate) mod identity;
pub(crate) mod latency;
pub(crate) mod peer_outbound;
pub(crate) mod recv_strategy;
pub(crate) mod round_robin;

// subscription matcher lives in omq-proto now.
pub(crate) use omq_proto::subscription;

use std::collections::VecDeque;

use bytes::Bytes;
use smallvec::SmallVec;

use crate::engine::data_inbox::SenderLanes;
use crate::engine::{ActorPeerDriverHandle, SendPipeConsumer, SendPipeProducer};
use omq_proto::error::{Error, Result};
use omq_proto::message::Message;
use omq_proto::options::Options;
use omq_proto::proto::SocketType;
use omq_proto::routing::{FanOutKind, SendCategory, send_category};
use tokio::sync::oneshot;

pub(crate) use exclusive::{ExclusiveSend, Submitter as ExclusiveSubmitter};
pub(crate) use fan_out::{
    ConflatingFanOut, FanOutMode, FanOutSend, LaneStart, Submitter as FanOutSubmitter,
};
pub(crate) use identity::{IdentityRecv, IdentitySend, Submitter as IdentitySubmitter};
pub(crate) use latency::{LatencySend, Submitter as LatencySubmitter};
pub(crate) use recv_strategy::RecvStrategy;
pub(crate) use round_robin::{RoundRobinSend, Submitter as RoundRobinSubmitter};

pub(crate) use omq_proto::routing::supports_conflate;

/// Dispatch over the routed variants of [`SendStrategy`] or
/// [`SendSubmitter`]. `none` is the value for sockets that cannot send.
macro_rules! each_route {
    ($value:expr, none => $none:expr, $route:ident => $body:expr $(,)?) => {
        match $value {
            Self::None => $none,
            Self::RoundRobin($route) => $body,
            Self::Latency($route) => $body,
            Self::Exclusive($route) => $body,
            Self::FanOut($route) => $body,
            Self::Conflate($route) => $body,
            Self::Identity($route) => $body,
        }
    };
}

fn send_unsupported() -> Error {
    Error::Protocol("socket type does not support send".into())
}

/// Sort out one send attempt: `None` once admitted, or the message handed
/// back by a full route.
#[inline]
pub(crate) fn unsent(
    attempt: core::result::Result<(), omq_proto::TrySendError>,
) -> Result<Option<Message>> {
    match attempt {
        Ok(()) => Ok(None),
        Err(omq_proto::TrySendError::Full(message)) => Ok(Some(message)),
        Err(omq_proto::TrySendError::Error(error)) => Err(error),
        Err(omq_proto::TrySendError::Closed) => Err(Error::Closed),
    }
}

/// Max messages one outbound drain batch encodes before flushing.
pub(crate) const OUTBOUND_BATCH_MAX_MSGS: usize = 512;

pub(crate) type RepEnvelope = SmallVec<[Bytes; 2]>;

/// Native or libzmq semantics. Libzmq sockets keep lossy fan-out writable and
/// receive large bodies into storage the application owns alone. Fixed at
/// construction, before any socket handles are published.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Compatibility {
    #[default]
    Native,
    Libzmq,
}

pub(crate) fn split_rep_request(msg: &Message) -> Option<(RepEnvelope, Message)> {
    let mut envelope = RepEnvelope::new();
    let mut parts = msg.iter();

    while let Some(part) = parts.next() {
        if part.is_empty() {
            let body = Message::multipart(parts);
            return (!body.is_empty()).then_some((envelope, body));
        }

        envelope.push(part);
    }

    None
}

/// Wrap a REP reply in its envelope and delimiter. A single-frame body under
/// an empty envelope keeps the compact delimited form, without a parts table.
pub(crate) fn rep_reply_with_envelope(envelope: &RepEnvelope, body: Message) -> Message {
    envelope
        .iter()
        .rev()
        .fold(Message::with_prefix(Bytes::new(), body), |reply, frame| {
            Message::with_prefix(frame.clone(), reply)
        })
}

/// A peer that just became routable, as handed to the send strategy.
pub(crate) struct AddedPeer<'a> {
    pub(crate) peer_id: u64,
    pub(crate) route_id: u64,
    pub(crate) handle: ActorPeerDriverHandle,
    pub(crate) identity: Bytes,
    pub(crate) is_inproc: bool,
    pub(crate) io_thread: usize,
    /// Kept with the peer's connect route. Only fan-out uses it.
    pub(crate) lane_start: &'a mut Option<LaneStart>,
}

/// Send-side policy.
#[derive(Debug)]
pub(crate) enum SendStrategy {
    None,
    RoundRobin(RoundRobinSend),
    Latency(LatencySend),
    Exclusive(ExclusiveSend),
    FanOut(FanOutSend),
    Conflate(ConflatingFanOut),
    Identity(IdentitySend),
}

#[derive(Debug, Clone)]
pub(crate) enum SendSubmitter {
    None,
    RoundRobin(RoundRobinSubmitter),
    Latency(LatencySubmitter),
    Exclusive(ExclusiveSubmitter),
    FanOut(FanOutSubmitter),
    Conflate(ConflatingFanOut),
    Identity(IdentitySubmitter),
}

impl SendSubmitter {
    /// An XPUB in manual mode received a notification of `peer`, or of one that
    /// is gone.
    pub(crate) fn note_subscriber(&self, peer: Option<u64>) {
        match self {
            Self::FanOut(sender) => sender.note_subscriber(peer),
            Self::Conflate(sender) => sender.note_subscriber(peer),
            _ => {}
        }
    }

    /// Subscribe the peer of that notification to `prefix`, or cancel that.
    pub(crate) fn change_subscriber(&self, prefix: &[u8], subscribe: bool) {
        match self {
            Self::FanOut(sender) => sender.change_subscriber(prefix, subscribe),
            Self::Conflate(sender) => sender.change_subscriber(prefix, subscribe),
            _ => {}
        }
    }

    pub(crate) fn try_send_request(
        &self,
        message: Message,
        request: &crate::socket::handle::ReqAwaitingReply,
    ) -> core::result::Result<(), omq_proto::TrySendError> {
        request.select_route(|| match self {
            Self::RoundRobin(sender) => sender.try_send_routed(message),
            Self::Latency(sender) => sender.try_send_routed(message),
            _ => unreachable!("REQ uses round-robin routing"),
        })
    }

    pub(crate) async fn send_request(
        &self,
        mut message: Message,
        request: &crate::socket::handle::ReqAwaitingReply,
    ) -> Result<()> {
        while let Some(returned) = unsent(self.try_send_request(message, request))? {
            message = returned;
            self.wait_send_ready().await;
        }

        Ok(())
    }

    pub(crate) fn clone_shared(&self) -> Self {
        match self {
            Self::Identity(s) => Self::Identity(s.clone_shared()),
            Self::FanOut(s) => Self::FanOut(s.clone_shared()),
            Self::Latency(s) => Self::Latency(s.clone_shared()),
            _ => self.clone(),
        }
    }

    pub(crate) fn shutdown(&self) {
        each_route!(self, none => {}, s => s.shutdown());
    }

    /// Whether publications wait for a full subscriber. No-op except for
    /// fan-out, and for `conflate`, which never fills up.
    pub(crate) fn set_nodrop(&self, nodrop: bool) {
        if let Self::FanOut(s) = self {
            s.set_nodrop(nodrop);
        }
    }

    /// No-op except for identity routing.
    pub(crate) fn set_router_mandatory(&self, mandatory: bool) {
        if let Self::Identity(s) = self {
            s.set_router_mandatory(mandatory);
        }
    }

    /// One synchronous attempt for routes whose [`send`](Self::send) starts
    /// with a plain `try_send`. Returns the message when the caller must await
    /// `send`, so a send with space never builds the large send future.
    #[inline]
    pub(crate) fn send_now(&self, msg: Message) -> Result<Option<Message>> {
        let attempt = match self {
            Self::RoundRobin(s) => s.try_send(msg),
            Self::Latency(s) => s.try_send(msg),
            Self::Exclusive(s) => s.try_send(msg),
            Self::FanOut(s) => return s.send_now(msg),
            // Identity sends do more than one `try_send`.
            Self::None | Self::Conflate(_) | Self::Identity(_) => return Ok(Some(msg)),
        };

        unsent(attempt)
    }

    pub(crate) async fn send(&self, msg: Message) -> Result<()> {
        each_route!(self, none => Err(send_unsupported()), s => s.send(msg).await)
    }

    pub(crate) async fn send_to(&self, identity: &[u8], msg: Message) -> Result<()> {
        match self {
            Self::Identity(s) => s.send_to(identity, msg).await,
            _ => Err(Error::Protocol("identity route unavailable".into())),
        }
    }

    pub(crate) fn try_send_to(
        &self,
        identity: &[u8],
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        match self {
            Self::Identity(s) => s.try_send_to_message(identity, msg),
            _ => Err(omq_proto::error::TrySendError::Error(Error::Protocol(
                "identity route unavailable".into(),
            ))),
        }
    }

    pub(crate) async fn send_server(&self, msg: Message) -> Result<()> {
        match self {
            Self::Identity(s) => s.send_server(msg).await,
            _ => Err(Error::Protocol("SERVER route unavailable".into())),
        }
    }

    pub(crate) fn try_send_server(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        match self {
            Self::Identity(s) => s.try_send_server(msg),
            _ => Err(omq_proto::error::TrySendError::Error(Error::Protocol(
                "SERVER route unavailable".into(),
            ))),
        }
    }

    pub(crate) fn send_rep(
        &self,
        peer_id: u64,
        envelope: &RepEnvelope,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        match self {
            Self::Identity(s) => s.send_rep(peer_id, envelope, msg),
            _ => Err(omq_proto::error::TrySendError::Error(Error::Protocol(
                "REP route unavailable".into(),
            ))),
        }
    }

    #[inline]
    pub(crate) fn try_send(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        each_route!(
            self,
            none => Err(omq_proto::TrySendError::Error(send_unsupported())),
            s => s.try_send(msg),
        )
    }

    pub(crate) fn try_send_many(
        &self,
        messages: &mut VecDeque<Message>,
        max: usize,
    ) -> core::result::Result<usize, omq_proto::error::TrySendError> {
        if let Self::RoundRobin(s) = self {
            s.try_send_many(messages, max)
        } else {
            let mut sent = 0usize;
            while sent < max {
                let Some(msg) = messages.pop_front() else {
                    break;
                };

                match self.try_send(msg) {
                    Ok(()) => sent += 1,
                    Err(omq_proto::error::TrySendError::Full(returned)) => {
                        messages.push_front(returned);
                        if sent > 0 {
                            return Ok(sent);
                        }

                        let msg = messages.pop_front().expect("returned message present");
                        return Err(omq_proto::error::TrySendError::Full(msg));
                    }
                    Err(error) => return Err(error),
                }
            }

            Ok(sent)
        }
    }

    /// Whether `try_send` of an ordinary message would be admitted now.
    pub(crate) fn send_ready(&self) -> bool {
        each_route!(self, none => false, s => s.send_ready())
    }

    /// Completes once [`Self::send_ready`] is true. Never completes for
    /// socket types that cannot send.
    pub(crate) async fn wait_send_ready(&self) {
        each_route!(
            self,
            none => std::future::pending().await,
            s => s.wait_send_ready().await,
        );
    }

    pub(crate) async fn wait_send_progress(&self, msg: &Message) {
        match self {
            Self::None | Self::FanOut(_) | Self::Conflate(_) => tokio::task::yield_now().await,
            Self::RoundRobin(s) => s.wait_send_progress().await,
            Self::Latency(s) => s.wait_send_progress().await,
            Self::Exclusive(s) => s.wait_send_progress().await,
            Self::Identity(s) => s.wait_send_progress(msg).await,
        }
    }

    pub(crate) async fn wait_peer_send_progress(&self, peer_id: u64) {
        if let Self::Identity(submitter) = self {
            submitter.wait_peer_send_progress(peer_id).await;
        }
    }
}

impl SendStrategy {
    pub(crate) fn with_compatibility(mut self, compatibility: Compatibility) -> Self {
        if let Self::FanOut(send) = &mut self {
            send.set_compatibility(compatibility);
        }

        self
    }

    pub(crate) fn watch_close(
        &self,
        progress: &std::sync::Arc<crate::engine::signal::StateSignal>,
    ) {
        each_route!(self, none => {}, send => send.watch_close(progress));
    }

    pub(crate) fn for_socket_type(
        t: SocketType,
        options: &Options,
        io_pool: &crate::context::IoPoolHandle,
    ) -> Self {
        match send_category(t) {
            SendCategory::None => Self::None,
            SendCategory::FanOut(kind) => {
                let mode = match kind {
                    FanOutKind::SubscriptionPrefix => {
                        FanOutMode::by_subscription(options.libzmq.invert_matching)
                    }
                    FanOutKind::Group => FanOutMode::Group,
                };

                if options.conflate {
                    Self::Conflate(ConflatingFanOut::new(mode, &options.libzmq))
                } else {
                    Self::FanOut(FanOutSend::new(t, options, mode, io_pool))
                }
            }
            SendCategory::IdentityRouted => Self::Identity(IdentitySend::new(t, options)),
            SendCategory::RoundRobin if uses_latency_round_robin(t, options) => {
                Self::Latency(LatencySend::new(options))
            }
            SendCategory::Exclusive if uses_latency_exclusive(t, options) => {
                Self::Latency(LatencySend::new(options))
            }
            // REP replies go to the peer that sent the request.
            SendCategory::RoundRobin if t == SocketType::Rep => {
                Self::Identity(IdentitySend::new(t, options))
            }
            SendCategory::RoundRobin => Self::RoundRobin(RoundRobinSend::new(options)),
            SendCategory::Exclusive => Self::Exclusive(ExclusiveSend::new(options)),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn shm_send_pool(&self, options: &Options) -> omq_shm::SendPool {
        match self {
            Self::FanOut(send) => send.shm_send_pool(),
            _ => omq_shm::SendPool::new(options.send_queue_capacity(), options.shm_max_memory),
        }
    }

    pub(crate) fn submitter(&self) -> SendSubmitter {
        match self {
            Self::None => SendSubmitter::None,
            Self::RoundRobin(s) => SendSubmitter::RoundRobin(s.submitter()),
            Self::Latency(s) => SendSubmitter::Latency(s.submitter()),
            Self::Exclusive(s) => SendSubmitter::Exclusive(s.submitter()),
            Self::FanOut(s) => SendSubmitter::FanOut(s.submitter()),
            Self::Conflate(s) => SendSubmitter::Conflate(s.clone()),
            Self::Identity(s) => SendSubmitter::Identity(s.submitter()),
        }
    }

    /// Route sends to a ready peer. Returns the producer of its connect
    /// route when the peer takes sends through its own.
    pub(crate) fn connection_added(&mut self, peer: AddedPeer<'_>) -> Option<SendPipeProducer> {
        let AddedPeer {
            peer_id,
            route_id,
            handle,
            identity: peer_identity,
            is_inproc,
            io_thread,
            lane_start,
        } = peer;

        match self {
            Self::None => {}
            Self::RoundRobin(s) => return s.connection_added(route_id, &handle),
            Self::Latency(s) => s.connection_added(route_id, &handle),
            Self::Exclusive(s) => return s.connection_added(route_id, &handle),
            Self::FanOut(s) => s.connection_added(peer_id, handle, io_thread, lane_start),
            Self::Conflate(s) => s.connection_added(peer_id, &handle, false),
            Self::Identity(s) => {
                return s.connection_added(peer_id, handle, peer_identity, is_inproc);
            }
        }

        None
    }

    /// FanOut-only: register a peer that matches every group / every
    /// subscription. UDP RADIO uses this since DISH never sends JOIN
    /// over the wire. No-op for non-FanOut strategies.
    pub(crate) fn connection_added_any_groups(
        &mut self,
        peer_id: u64,
        handle: ActorPeerDriverHandle,
        io_thread: usize,
    ) {
        match self {
            Self::FanOut(s) => s.connection_added_any_groups(peer_id, handle, io_thread),
            Self::Conflate(s) => s.connection_added(peer_id, &handle, true),
            _ => {}
        }
    }

    /// Stop routing to a peer. Round-robin and exclusive routes hand back the
    /// producer of their connect pipe, so a redial can keep what it queues.
    /// `redials` says that the route of the peer stays.
    pub(crate) fn connection_removed(
        &mut self,
        peer_id: u64,
        route_id: u64,
        redials: bool,
    ) -> Option<SendPipeProducer> {
        match self {
            Self::None => {}
            Self::RoundRobin(s) => return s.take_connect_pipe(route_id),
            Self::Latency(s) => return s.take_connect_pipe(route_id),
            Self::Exclusive(s) => return s.take_connect_pipe(route_id, redials),
            Self::FanOut(s) => s.connection_removed(peer_id),
            Self::Conflate(s) => s.connection_removed(peer_id),
            Self::Identity(s) => return s.connection_removed(peer_id),
        }

        None
    }

    /// Stop routing into a connect route's pipe and hand back its producer.
    /// With `redials`, [`Self::redial_connect_pipe`] follows.
    pub(crate) fn take_connect_pipe(
        &mut self,
        route_id: u64,
        redials: bool,
    ) -> Option<SendPipeProducer> {
        match self {
            Self::RoundRobin(s) => s.take_connect_pipe(route_id),
            Self::Latency(s) => s.take_connect_pipe(route_id),
            Self::Exclusive(s) => s.take_connect_pipe(route_id, redials),
            Self::Identity(s) => s.take_connect_pipe(route_id),
            Self::None | Self::FanOut(_) | Self::Conflate(_) => None,
        }
    }

    /// Route sends into the connect pipe taken from route `from`, which dials
    /// again as `route_id`. Without `tx`, the caller holds that until the route
    /// has a connection.
    pub(crate) fn redial_connect_pipe(
        &mut self,
        from: u64,
        route_id: u64,
        tx: Option<SendPipeProducer>,
    ) {
        match (self, tx) {
            (Self::RoundRobin(s), Some(tx)) => s.insert_connect_pipe(route_id, tx),
            (Self::Latency(s), Some(tx)) => s.insert_connect_pipe(route_id, tx),
            (Self::Exclusive(s), tx) => s.redial_connect_pipe(from, route_id, tx),
            _ => {}
        }
    }

    pub(crate) fn connect_pipe_removed(&mut self, route_id: u64) {
        match self {
            Self::RoundRobin(s) => s.connection_removed(route_id),
            Self::Latency(s) => s.connection_removed(route_id),
            Self::Identity(s) => drop(s.connection_removed(route_id)),
            Self::Exclusive(s) => s.connection_removed(route_id),
            Self::None | Self::FanOut(_) | Self::Conflate(_) => {}
        }
    }

    /// Route sends to `identity` into the pipe of a connect route. Only for
    /// ROUTER and STREAM.
    pub(crate) fn insert_named_pipe(
        &mut self,
        route_id: u64,
        identity: Bytes,
        tx: SendPipeProducer,
    ) {
        let Self::Identity(strategy) = self else {
            unreachable!("identity routing")
        };

        strategy.insert_connect_pipe(route_id, identity, tx);
    }

    pub(crate) fn peer_for_identity(&self, identity: &Bytes) -> Option<u64> {
        match self {
            Self::Identity(s) => s.peer_for_identity(identity),
            _ => None,
        }
    }

    /// Record a SUBSCRIBE from a peer. No-op except for fan-out. The receiver
    /// is for a change that a worker thread still has to apply.
    pub(crate) fn peer_subscribe(
        &self,
        peer_id: u64,
        prefix: Bytes,
    ) -> Option<oneshot::Receiver<()>> {
        match self {
            Self::FanOut(s) => return s.peer_subscribe(peer_id, prefix),
            Self::Conflate(s) => s.peer_subscribe(peer_id, &prefix),
            _ => {}
        }

        None
    }

    /// Publish what follows to the peers without a matching subscription. No-op
    /// except for PUB and XPUB.
    pub(crate) fn set_inverted(&self, inverted: bool) {
        match self {
            Self::FanOut(s) => s.set_inverted(inverted),
            Self::Conflate(s) => s.set_inverted(inverted),
            _ => {}
        }
    }

    /// Take the options for the manual mode of an XPUB. No-op except for PUB and
    /// XPUB.
    pub(crate) fn set_manual(&self, options: &omq_proto::options::LibzmqOptions) {
        match self {
            Self::FanOut(s) => s.set_manual(options),
            Self::Conflate(s) => s.set_manual(options),
            _ => {}
        }
    }

    /// Send a message to one peer, whatever its subscriptions are. Lost if the
    /// peer has no space. No-op except for fan-out.
    pub(crate) fn send_to_peer(&self, lanes: &SenderLanes, peer_id: u64, message: Message) {
        match self {
            Self::FanOut(s) => s.send_to_peer(lanes, peer_id, message),
            Self::Conflate(s) => s.send_to_peer(peer_id, message),
            _ => {}
        }
    }

    /// The peer's registered SUBSCRIBE prefixes. Empty except for fan-out.
    pub(crate) fn peer_subscriptions(&self, peer_id: u64) -> Vec<Bytes> {
        match self {
            Self::FanOut(s) => s.peer_subscriptions(peer_id),
            Self::Conflate(s) => s.peer_subscriptions(peer_id),
            _ => Vec::new(),
        }
    }

    /// Record a CANCEL from a peer. No-op except for fan-out.
    pub(crate) fn peer_cancel(&self, peer_id: u64, prefix: &[u8]) {
        match self {
            Self::FanOut(s) => s.peer_cancel(peer_id, prefix),
            Self::Conflate(s) => s.peer_cancel(peer_id, prefix),
            _ => {}
        }
    }

    /// Record a JOIN from a peer (RADIO/DISH).
    pub(crate) fn peer_join(&self, peer_id: u64, group: &[u8]) {
        match self {
            Self::FanOut(s) => s.peer_join(peer_id, group),
            Self::Conflate(s) => s.peer_join(peer_id, group),
            _ => {}
        }
    }

    /// Record a LEAVE from a peer (RADIO/DISH).
    pub(crate) fn peer_leave(&self, peer_id: u64, group: &[u8]) {
        match self {
            Self::FanOut(s) => s.peer_leave(peer_id, group),
            Self::Conflate(s) => s.peer_leave(peer_id, group),
            _ => {}
        }
    }

    /// Allocate a connect-side pre-ready pipe. The producer is immediately
    /// eligible for routing, unless the caller holds it; the dialer keeps the
    /// consumer until a connection completes the handshake. DART sockets pass
    /// their type so the pipe validates messages. `options` are the endpoint's.
    pub(crate) fn make_connect_pipe(
        &mut self,
        route_id: u64,
        options: &Options,
        held: bool,
        #[cfg(feature = "dart")] dart: Option<SocketType>,
    ) -> Option<ConnectPipe> {
        let (capacity, _) = connect_pipe_shape(options);
        match self {
            Self::RoundRobin(s) => s.pipe_cap = capacity,
            Self::Latency(s) => s.pipe_cap = capacity,
            Self::Exclusive(s) => s.pipe_cap = capacity,
            _ => return None,
        }

        match self {
            Self::RoundRobin(s) => Some(s.make_connect_pipe(
                route_id,
                held,
                #[cfg(feature = "dart")]
                dart,
            )),
            Self::Latency(s) => Some(s.make_connect_pipe(
                route_id,
                held,
                #[cfg(feature = "dart")]
                dart,
            )),
            Self::Exclusive(s) => Some(s.make_connect_pipe(
                route_id,
                held,
                #[cfg(feature = "dart")]
                dart,
            )),
            _ => None,
        }
    }

    pub(crate) fn needs_peer_send_pipe(&self) -> bool {
        match self {
            Self::RoundRobin(_) | Self::Exclusive(_) | Self::Conflate(_) => true,
            Self::Identity(s) => s.needs_peer_send_pipe(),
            Self::None | Self::Latency(_) | Self::FanOut(_) => false,
        }
    }

    /// Whether sends to an inproc peer can go straight into its receive
    /// queue. Fan-out publishes to inproc peers from the calling thread;
    /// its lanes only serve wire peers. PEER lanes keep their own queues.
    pub(crate) fn supports_inproc_direct(&self) -> bool {
        match self {
            Self::RoundRobin(_) | Self::Latency(_) | Self::Exclusive(_) | Self::FanOut(_) => true,
            Self::Identity(s) => s.supports_inproc_direct(),
            Self::None | Self::Conflate(_) => false,
        }
    }

    /// Whether an inproc peer that did not open its receive port yet loses
    /// messages, because sends to a full peer drop. Fan-out drops them too, but
    /// it publishes nothing before the peer's subscriptions, which follow the
    /// port.
    pub(crate) fn loses_early_sends(&self) -> bool {
        matches!(self, Self::Identity(s) if s.drops_when_full())
    }

    /// Whether a peer with a full queue loses new messages: lossy PUB, XPUB,
    /// and RADIO, REP, and ROUTER unless it is mandatory.
    pub(crate) fn drops_when_full(&self) -> bool {
        match self {
            Self::FanOut(s) => s.drops_when_full(),
            Self::Identity(s) => s.drops_when_full(),
            _ => false,
        }
    }

    /// Whether routed messages take a peer's transmit slot or its inbox, and no
    /// send pipe.
    pub(crate) fn routes_by_inbox(&self) -> bool {
        matches!(self, Self::Identity(s) if s.needs_transmit_slot())
    }

    pub(crate) fn needs_transmit_slot(&self) -> bool {
        match self {
            Self::Latency(_) | Self::FanOut(_) => true,
            Self::Identity(s) => s.needs_transmit_slot(),
            Self::None | Self::RoundRobin(_) | Self::Exclusive(_) | Self::Conflate(_) => false,
        }
    }

    /// Reject new sends while retaining every already accepted queue owner.
    pub(crate) fn stop_admission(&self) {
        each_route!(self, none => {}, s => s.stop_admission());
    }

    pub(crate) fn shutdown(&mut self) {
        each_route!(self, none => {}, s => s.shutdown());
    }

    pub(crate) fn is_drained(&self) -> bool {
        each_route!(self, none => true, s => s.is_drained())
    }

    /// An exclusive route whose connection keeps others with queued messages
    /// from connecting. See [`exclusive::ExclusiveSend::finished_route`].
    pub(crate) fn finished_route(&self) -> Option<u64> {
        match self {
            Self::Exclusive(s) => s.finished_route(),
            _ => None,
        }
    }
}

fn uses_latency_round_robin(t: SocketType, options: &Options) -> bool {
    // Only send pipes conflate, and the latency route has none for a peer.
    if options.mechanism.has_frame_transform() || options.conflate {
        return false;
    }

    match t {
        // REQ keeps its historical latency default. Other round-robin
        // socket types opt in explicitly so existing throughput-oriented
        // applications retain their queues.
        SocketType::Req => options.workload_profile != Some(omq_proto::WorkloadProfile::Throughput),
        SocketType::Dealer | SocketType::Client => {
            options.workload_profile == Some(omq_proto::WorkloadProfile::Latency)
        }
        _ => false,
    }
}

fn uses_latency_exclusive(t: SocketType, options: &Options) -> bool {
    !options.mechanism.has_frame_transform()
        && matches!(t, SocketType::Pair | SocketType::Channel)
        && options.workload_profile == Some(omq_proto::WorkloadProfile::Latency)
}

/// The pipe of a connect route.
#[derive(Debug)]
pub(crate) struct ConnectPipe {
    pub(crate) rx: SendPipeConsumer,
    /// The write end, for a route that takes no sends without a connection. It
    /// never was in routing: a waiting sender would use it at once.
    pub(crate) held: Option<SendPipeProducer>,
}

/// Capacity and mode of a connect route's pipe.
fn connect_pipe_shape(options: &Options) -> (usize, crate::engine::SendPipeMode) {
    if options.conflate {
        (1, crate::engine::SendPipeMode::Conflate)
    } else {
        (
            options.send_queue_capacity(),
            crate::engine::SendPipeMode::Queue,
        )
    }
}

/// Connect-side pipes of DART sockets validate messages for their type.
#[cfg(feature = "dart")]
fn with_dart(
    mut tx: crate::engine::SendPipeProducer,
    dart: Option<SocketType>,
) -> crate::engine::SendPipeProducer {
    if let Some(kind) = dart {
        tx.set_dart(kind);
    }

    tx
}

/// Maximum peer count imposed by the socket type. Per RFC 31, PAIR is
/// strictly 1:1; all other types accept N peers.
pub(crate) fn max_peer_count(t: SocketType) -> Option<usize> {
    match t {
        SocketType::Pair | SocketType::Channel => Some(1),
        _ => None,
    }
}

/// Whether this socket type exposes subscribe / unsubscribe.
pub(crate) fn supports_subscribe(t: SocketType) -> bool {
    matches!(t, SocketType::Sub | SocketType::XSub)
}

/// Whether this socket type exposes join / leave (groups).
pub(crate) fn supports_groups(t: SocketType) -> bool {
    matches!(t, SocketType::Dish)
}

#[cfg(test)]
mod tests;
