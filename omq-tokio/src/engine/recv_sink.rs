//! Receive queue admission and bounded pending delivery for connection drivers.
//!
//! A full queue retains one decoded delivery without repeating metadata/rate
//! admission. MPSC reservations stay pinned across select turns and use their
//! actual permit. REP admits body and saved envelope together. Raw yring
//! consumers signal queue space and closure through `StateSignal`.

use std::sync::Arc;

use omq_proto::error::TrySendError;
use omq_proto::message::Message;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::signal::StateSignal;

mod authenticated_queue;
mod config;
mod peer_rings;
pub use authenticated_queue::AuthenticatedRecvReceiver;
pub(crate) use authenticated_queue::{
    Permit as AuthenticatedPermit, Sender as AuthenticatedSender,
};
pub use config::RecvSinkConfig;
pub use peer_rings::PeerRings;

pub(crate) async fn reserve_authenticated(
    sender: Option<&AuthenticatedSender>,
) -> core::result::Result<AuthenticatedPermit<'_>, mpsc::error::SendError<()>> {
    match sender {
        Some(sender) => sender.reserve().await,
        None => std::future::pending().await,
    }
}

/// Where the driver routes decoded inbound messages.
///
/// `Channel`: push into the shared recv pipe (yring + Mutex).
/// `Yring`: direct push to a per-peer lock-free SPSC ring + external
/// signal, used by omq-libzmq for direct delivery.
#[allow(private_interfaces)]
pub enum RecvSink {
    /// Shared socket receive queue.
    Channel(Arc<crate::socket::recv::SharedRecvPipe>),
    /// Direct SPSC ring with a consumer notification callback.
    Yring(YringSink),
    /// Fair receive queues partitioned by peer.
    Fanin(crate::socket::fanin::Sink),
    /// Messages accompanied by authenticated peer properties.
    Authenticated(AuthenticatedRecvSink),
    /// Replaces the peer's earlier message while that is unread.
    Conflate(crate::socket::recv::latest::LatestSink),
    /// REP receive path retaining the request route and envelope.
    Rep(RepRecvSink),
    /// Attach an opaque connection ID for SERVER routing or REQ validation.
    Server(ServerRecvSink),
    /// Fair PEER receive path retaining peer routing information.
    Peer(crate::socket::peer_recv::PeerRecvSink),
}

/// A message that a sink did not take.
#[derive(Debug)]
pub(crate) enum Refused {
    Full(Message),
    /// The socket closed the queue. With the message, unless the sink dropped
    /// it: an inproc sender must not do that under its locks.
    Closed(Option<Message>),
}

impl From<Refused> for TrySendError {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Full(message) => Self::Full(message),
            Refused::Closed(_) => Self::Closed,
        }
    }
}

/// Keep the peer route attached to the complete request until application
/// receive. No envelope side queue may depend on receive-source ordering.
#[derive(Debug)]
pub struct RepRecvSink {
    sink: Box<RecvSink>,
    routing_id: u32,
}

impl RepRecvSink {
    fn try_send(
        &mut self,
        message: Message,
        pending_flush: &mut bool,
    ) -> core::result::Result<(), Refused> {
        let original_routing_id = message.routing_id();
        let result = self.sink.try_send_unwrapped(
            message.with_routing_id(self.routing_id),
            false,
            pending_flush,
        );

        match result {
            Err(Refused::Full(returned)) => Err(Refused::Full(restore_routing_id(
                returned,
                original_routing_id,
            ))),
            other => other,
        }
    }
}

/// Attach the connection's opaque routing ID without constructing an identity
/// frame or multipart message. REQ removes it at application admission.
#[derive(Debug)]
pub struct ServerRecvSink {
    sink: Box<RecvSink>,
    routing_id: u32,
}

/// Yring-based recv sink. Pushes decoded messages directly into a
/// lock-free SPSC ring and signals the consumer via a callback on
/// empty-to-non-empty transitions.
#[allow(private_interfaces)]
pub struct YringSink {
    /// Producer for the receiving peer's ring.
    pub producer: yring::Producer<Message>,
    /// Notify the consumer when the queue becomes nonempty.
    pub signal: Box<dyn Fn() + Send + Sync>,
    /// Notify producers when receive capacity or closure changes.
    pub space: Arc<StateSignal>,
}

/// Message plus authenticated peer properties for compatibility layers that
/// expose ZAP metadata on each received message.
#[derive(Debug)]
pub struct AuthenticatedRecvItem {
    message: Message,
    peer_properties: Arc<omq_proto::proto::command::PeerProperties>,
}

impl AuthenticatedRecvItem {
    /// A message without a peer that has properties, such as a datagram.
    pub(crate) fn without_peer(message: Message) -> Self {
        Self {
            message,
            peer_properties: Arc::default(),
        }
    }

    /// Separate the message from its authenticated peer properties.
    pub fn into_parts(self) -> (Message, Arc<omq_proto::proto::command::PeerProperties>) {
        (self.message, self.peer_properties)
    }
}

/// Bounded receive lane for one peer, carrying its authenticated properties.
#[derive(Clone)]
pub struct AuthenticatedRecvSink {
    registration: authenticated_queue::Registration,
    space: Option<Arc<StateSignal>>,
    sender: AuthenticatedSender,
    peer_properties: Option<Arc<omq_proto::proto::command::PeerProperties>>,
}

impl std::fmt::Debug for AuthenticatedRecvSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticatedRecvSink")
            .field("peer_properties", &self.peer_properties)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RecvSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Channel(pipe) => f.debug_tuple("Channel").field(pipe).finish(),
            Self::Yring(y) => f
                .debug_struct("Yring")
                .field("producer", &y.producer)
                .finish_non_exhaustive(),
            Self::Authenticated(_) => f.debug_tuple("Authenticated").finish_non_exhaustive(),
            Self::Conflate(_) => f.debug_tuple("Conflate").finish_non_exhaustive(),
            Self::Rep(_) => f.debug_tuple("Rep").finish_non_exhaustive(),
            Self::Fanin(_) => f.debug_tuple("Fanin").finish_non_exhaustive(),
            Self::Peer(_) => f.debug_tuple("Peer").finish_non_exhaustive(),
            Self::Server(server) => f
                .debug_struct("Server")
                .field("routing_id", &server.routing_id)
                .finish_non_exhaustive(),
        }
    }
}

impl std::fmt::Debug for YringSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("YringSink")
            .field("producer", &self.producer)
            .finish_non_exhaustive()
    }
}

impl YringSink {
    #[inline]
    pub(super) fn flush_and_signal(&mut self) {
        if let yring::FlushResult::Flushed {
            was_empty: true, ..
        } = self.producer.flush_and_check()
        {
            (self.signal)();
        }
    }

    /// Deliver a message as soon as there is space for it. Drops the message
    /// and returns false if nobody reads the ring any more.
    pub async fn deliver(&mut self, mut message: Message) -> bool {
        loop {
            // Space that the application makes from here on ends the wait.
            let seen = self.space.generation();
            match self.producer.push(message) {
                Ok(()) => {
                    self.flush_and_signal();
                    return true;
                }
                Err(_) if self.producer.is_consumer_dropped() => return false,
                Err(returned) => message = returned,
            }
            self.space.changed_after(seen).await;
        }
    }

    #[inline]
    pub(super) fn flush_pending(&mut self, pending: &mut bool) {
        if *pending {
            self.flush_and_signal();
            *pending = false;
        }
    }

    pub(super) fn try_send_deferred(
        &mut self,
        m: Message,
        pending: &mut bool,
    ) -> core::result::Result<(), Refused> {
        match self.producer.push(m) {
            Ok(()) => {
                *pending = true;
                Ok(())
            }
            Err(message) => {
                self.flush_pending(pending);
                if self.producer.is_consumer_dropped() {
                    Err(Refused::Closed(Some(message)))
                } else {
                    Err(Refused::Full(message))
                }
            }
        }
    }
}

#[cold]
fn refused_by_closed(sink: &mut crate::socket::fanin::Sink) -> core::result::Result<(), Refused> {
    Err(Refused::Closed(sink.take_pending()))
}

impl RecvSink {
    #[cfg(target_os = "linux")]
    pub(super) fn batch_sink(&mut self) -> Option<&mut crate::socket::fanin::Sink> {
        match self {
            Self::Fanin(sink) => Some(sink),
            Self::Server(server) => server.sink.batch_sink(),
            _ => None,
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn push_batch(&mut self, mut batch: omq_shm::ReceivedBatch) -> bool {
        match self {
            Self::Fanin(sink) => sink.push_batch(batch),
            Self::Server(server) => {
                batch.set_routing_id(server.routing_id);
                server.sink.push_batch(batch)
            }
            _ => unreachable!("batch receive sink"),
        }
    }

    /// Create authenticated receive queues with bounded capacity per peer.
    /// Each connection gets its own queue, fairly drained by one receiver.
    pub fn authenticated(
        cap: usize,
        signal: Arc<dyn Fn() + Send + Sync>,
    ) -> (Self, AuthenticatedRecvReceiver) {
        authenticated_queue::channel(cap, signal)
    }

    pub(crate) fn set_peer_properties(
        &mut self,
        peer_properties: Arc<omq_proto::proto::command::PeerProperties>,
    ) {
        match self {
            Self::Authenticated(sink) => sink.peer_properties = Some(peer_properties),
            Self::Conflate(sink) => sink.set_peer_properties(peer_properties),
            Self::Rep(rep) => rep.sink.set_peer_properties(peer_properties),
            Self::Server(server) => server.sink.set_peer_properties(peer_properties),
            Self::Channel(_) | Self::Yring(_) | Self::Peer(_) | Self::Fanin(_) => {}
        }
    }

    pub(crate) fn try_send_authenticated(
        &self,
        message: Message,
        peer_properties: Arc<omq_proto::proto::command::PeerProperties>,
    ) -> core::result::Result<(), Refused> {
        let Self::Authenticated(sink) = self else {
            unreachable!("actor authentication sink is unwrapped");
        };

        match sink.sender.try_send(AuthenticatedRecvItem {
            message,
            peer_properties,
        }) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(item)) => Err(Refused::Full(item.message)),
            Err(mpsc::error::TrySendError::Closed(item)) => {
                Err(Refused::Closed(Some(item.message)))
            }
        }
    }

    pub(crate) fn send_authenticated_reserved(
        &self,
        message: Message,
        peer_properties: Arc<omq_proto::proto::command::PeerProperties>,
        permit: AuthenticatedPermit<'_>,
    ) {
        debug_assert!(matches!(self, Self::Authenticated(_)));
        permit.send(AuthenticatedRecvItem {
            message,
            peer_properties,
        });
    }

    pub(crate) fn authenticated_sender(&self) -> Option<AuthenticatedSender> {
        match self {
            Self::Authenticated(sink) => Some(sink.sender.clone()),
            Self::Rep(rep) => rep.sink.authenticated_sender(),
            Self::Server(server) => server.sink.authenticated_sender(),
            _ => None,
        }
    }

    pub(super) fn send_reserved(
        &mut self,
        message: Message,
        permit: AuthenticatedPermit<'_>,
    ) -> bool {
        match self {
            Self::Rep(rep) => rep
                .sink
                .send_reserved(message.with_routing_id(rep.routing_id), permit),
            Self::Server(server) => server
                .sink
                .send_reserved(message.with_routing_id(server.routing_id), permit),
            Self::Authenticated(sink) => {
                let properties = sink
                    .peer_properties
                    .clone()
                    .expect("authenticated sink activated after handshake");
                self.send_authenticated_reserved(message, properties, permit);

                true
            }
            _ => unreachable!("authenticated receive reservation"),
        }
    }

    pub(crate) fn rep(sink: RecvSink, peer_id: u64) -> Self {
        Self::Rep(RepRecvSink {
            sink: Box::new(sink),
            routing_id: u32::try_from(peer_id + 1).expect("REP peer ID checked"),
        })
    }

    pub(crate) fn server(sink: RecvSink, routing_id: u32) -> Self {
        Self::Server(ServerRecvSink {
            sink: Box::new(sink),
            routing_id,
        })
    }

    pub(super) fn is_yring(&self) -> bool {
        match self {
            Self::Yring(_) | Self::Peer(_) | Self::Fanin(_) => true,
            Self::Server(server) => server.sink.is_yring(),
            _ => false,
        }
    }

    #[cfg(test)]
    pub(crate) async fn send(&mut self, m: Message) -> bool {
        let mut message = m;
        loop {
            match self.try_send_with_flush_mode(message, false, &mut false) {
                Ok(()) => return true,
                Err(Refused::Full(returned)) => message = returned,
                Err(_) => return false,
            }

            if let Some(sender) = self.authenticated_sender() {
                return match sender.reserve().await {
                    Ok(permit) => self.send_reserved(message, permit),
                    Err(_) => false,
                };
            }

            self.receive_space_ready().await;
        }
    }

    #[inline]
    pub(super) fn try_send_with_flush_mode(
        &mut self,
        m: Message,
        defer_yring_flush: bool,
        pending_yring_flush: &mut bool,
    ) -> core::result::Result<(), Refused> {
        if let Self::Rep(rep) = self {
            return rep.try_send(m, pending_yring_flush);
        }

        if let Self::Server(server) = self {
            return server.sink.try_send_unwrapped(
                m.with_routing_id(server.routing_id),
                defer_yring_flush,
                pending_yring_flush,
            );
        }

        self.try_send_unwrapped(m, defer_yring_flush, pending_yring_flush)
    }

    #[inline]
    fn try_send_unwrapped(
        &mut self,
        message: Message,
        defer: bool,
        pending: &mut bool,
    ) -> core::result::Result<(), Refused> {
        let alive = match self {
            Self::Fanin(sink) => {
                let alive = if defer {
                    *pending = true;
                    sink.push_deferred(message)
                } else {
                    sink.push(message)
                };

                if !alive {
                    return refused_by_closed(sink);
                }

                alive
            }
            Self::Peer(sink) => {
                let alive = sink.push(message);
                if !defer {
                    sink.flush();
                }

                alive
            }
            Self::Channel(pipe) => return pipe.try_send(message),
            Self::Yring(sink) => {
                sink.try_send_deferred(message, pending)?;
                if !defer {
                    sink.flush_pending(pending);
                }

                return Ok(());
            }
            Self::Authenticated(sink) => {
                let properties = sink
                    .peer_properties
                    .clone()
                    .expect("authenticated sink activated after handshake");

                return self.try_send_authenticated(message, properties);
            }
            Self::Conflate(sink) => sink.send(message),
            Self::Rep(_) | Self::Server(_) => unreachable!("unwrapped receive sink"),
        };

        if alive {
            Ok(())
        } else {
            Err(Refused::Closed(None))
        }
    }

    /// Whether a foreign thread can deliver into this sink. The other
    /// sinks need the owning driver for admission or peer metadata.
    pub(crate) fn supports_direct(&self) -> bool {
        match self {
            Self::Channel(_) | Self::Yring(_) | Self::Fanin(_) | Self::Conflate(_) => true,
            Self::Rep(rep) => rep.sink.supports_direct(),
            Self::Server(server) => server.sink.supports_direct(),
            Self::Authenticated(sink) => sink.peer_properties.is_some() && sink.space.is_some(),
            Self::Peer(_) => false,
        }
    }

    /// Deliver without waiting. PEER retains one blocked delivery for its
    /// budget-aware waiter; other full queues return the original message.
    pub(crate) fn try_deliver(&mut self, message: Message) -> core::result::Result<(), Refused> {
        self.try_deliver_inner(message, false, &mut false)
    }

    /// Defer notification and return rejected ownership to the sender.
    /// The caller must flush accepted messages before waiting or returning.
    pub(crate) fn try_deliver_deferred(
        &mut self,
        message: Message,
        pending: &mut bool,
    ) -> core::result::Result<(), Refused> {
        self.try_deliver_inner(message, true, pending)
    }

    fn try_deliver_inner(
        &mut self,
        message: Message,
        defer: bool,
        pending: &mut bool,
    ) -> core::result::Result<(), Refused> {
        let routing_id = message.routing_id();
        let wrapped = matches!(self, Self::Server(_));

        match self.try_send_with_flush_mode(message, defer, pending) {
            Ok(()) => {}
            Err(Refused::Full(message)) => {
                return Err(Refused::Full(if wrapped {
                    restore_routing_id(message, routing_id)
                } else {
                    message
                }));
            }
            Err(error) => return Err(error),
        }

        let unwrapped = self.direct_inner();
        let returned = if let Self::Fanin(sink) = unwrapped {
            let message = sink.take_pending();
            // Register the producer's space wake before the endpoint parks.
            let full = message.is_some() && sink.is_full();

            if message.is_some() && !full {
                sink.space().notify_changed();
            }

            message
        } else {
            #[cfg(feature = "dart")]
            if defer && let Self::Peer(sink) = unwrapped {
                sink.take_pending()
            } else {
                None
            }

            #[cfg(not(feature = "dart"))]
            None
        };

        if let Some(message) = returned {
            return Err(Refused::Full(if wrapped {
                restore_routing_id(message, routing_id)
            } else {
                message
            }));
        }

        Ok(())
    }

    pub(crate) fn flush_delivery(&mut self, pending: &mut bool) {
        self.flush_deferred(pending);
    }

    #[cfg(feature = "dart")]
    pub(crate) fn dart_forward_to(&mut self, signal: &Arc<super::signal::DataSignal>) {
        if let Self::Peer(sink) = self.direct_inner() {
            sink.dart_forward_to(signal);
        } else if let Some(space) = self.direct_space() {
            space.dart_forward_to(signal);
        }
    }

    fn direct_inner(&mut self) -> &mut Self {
        let mut unwrapped = self;
        loop {
            unwrapped = match unwrapped {
                Self::Rep(rep) => rep.sink.as_mut(),
                Self::Server(server) => server.sink.as_mut(),
                _ => return unwrapped,
            };
        }
    }

    /// Signal that changes when the queue behind this sink frees space.
    /// `None` for sinks that are never full.
    pub(crate) fn direct_space(&mut self) -> Option<Arc<StateSignal>> {
        match self.direct_inner() {
            Self::Channel(pipe) => Some(pipe.space_signal()),
            Self::Yring(sink) => Some(sink.space.clone()),
            Self::Authenticated(sink) => Some(sink.sender.space()),
            Self::Fanin(sink) => {
                let _ = sink.is_full();
                Some(sink.space())
            }
            _ => None,
        }
    }

    pub(crate) fn direct_has_space(&mut self) -> bool {
        match self.direct_inner() {
            Self::Channel(pipe) => pipe.has_space(),
            Self::Yring(sink) => sink.producer.is_consumer_dropped() || !sink.producer.is_full(),
            Self::Fanin(sink) => !sink.is_full(),
            Self::Authenticated(sink) => sink.sender.is_closed() || sink.sender.capacity() > 0,
            _ => true,
        }
    }

    /// Whether the receiving socket has closed the queue behind this sink.
    pub(crate) fn direct_is_closed(&mut self) -> bool {
        match self.direct_inner() {
            Self::Channel(pipe) => pipe.is_closed(),
            Self::Yring(sink) => sink.producer.is_consumer_dropped(),
            Self::Fanin(sink) => sink.is_closed(),
            Self::Authenticated(sink) => sink.sender.is_closed(),
            _ => false,
        }
    }

    pub(crate) async fn receive_space_ready(&mut self) {
        match self.direct_inner() {
            Self::Channel(pipe) => pipe.space_ready().await,
            Self::Yring(sink) => {
                sink.space
                    .wait_until(|| sink.producer.is_consumer_dropped() || !sink.producer.is_full())
                    .await;
            }
            Self::Authenticated(sink) => {
                // Only a readiness wait: cancellation loses queue priority but
                // cannot lose a message. The caller retries admission afterward.
                let _ = sink.sender.reserve().await;
            }
            Self::Fanin(sink) => sink.ready().await,
            Self::Peer(sink) => sink.ready().await,
            Self::Conflate(_) => {}
            Self::Rep(_) | Self::Server(_) => unreachable!("unwrapped receive sink"),
        }
    }

    pub(super) fn flush_deferred(&mut self, pending_yring_flush: &mut bool) {
        if let Self::Fanin(sink) = self {
            if *pending_yring_flush {
                sink.flush();
                *pending_yring_flush = false;
            }
        } else if let Self::Peer(sink) = self {
            sink.flush();
        } else if let Self::Yring(sink) = self {
            sink.flush_pending(pending_yring_flush);
        } else if let Self::Server(server) = self {
            server.sink.flush_deferred(pending_yring_flush);
        }
    }

    pub(crate) fn peer_blocked(&self) -> bool {
        match self {
            Self::Peer(sink) => sink.blocked(),
            Self::Fanin(sink) => sink.blocked(),
            Self::Server(server) => server.sink.peer_blocked(),
            _ => false,
        }
    }

    /// If another connection took over the identity of this PEER one: fires
    /// when that one can deliver nothing more of what its client sent.
    pub(crate) fn finishes_until(&self) -> Option<CancellationToken> {
        match self {
            Self::Peer(sink) => sink.finishes_until(),
            _ => None,
        }
    }

    pub(crate) fn retry_peer_pending(&mut self) -> bool {
        match self {
            Self::Peer(sink) => sink.retry_pending(),
            Self::Fanin(sink) => sink.retry_pending(),
            Self::Server(server) => server.sink.retry_peer_pending(),
            _ => true,
        }
    }
}

/// Replace the routing ID a wrapper sink attached with the caller's original.
#[inline]
fn restore_routing_id(mut message: Message, original: Option<u32>) -> Message {
    let _ = message.take_routing_id();
    match original {
        Some(routing_id) => message.with_routing_id(routing_id),
        None => message,
    }
}

#[cfg(test)]
mod tests;
