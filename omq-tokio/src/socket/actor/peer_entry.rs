//! The actor's record of one peer.

use std::sync::Arc;

use tokio::task::JoinHandle;

use super::{
    DisconnectReason, Endpoint, MonitorEvent, Options, PeerDriverHandle, PeerIdent, PeerInfo,
    ReconnectPolicy,
};
use crate::engine::peer_completion::PeerCompletion;
use crate::socket::recv::latest::Lane;
use crate::transport::setup::PendingHandshake;
use omq_proto::proto::command::PeerProperties;

/// The endpoint operation a peer or endpoint came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Side {
    /// Accepted on, or bound to, a local endpoint.
    Bind,
    /// Dialed through `connect()`.
    Connect,
}

impl Side {
    pub(super) const fn is_connect(self) -> bool {
        matches!(self, Self::Connect)
    }
}

/// What follows an ended connection that this socket dialed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ending {
    /// Dialing again would fail again.
    Stop,
    /// Dial again, as the reconnect policy says.
    Redial,
    /// Dial again, after this long at first.
    RedialAfter(std::time::Duration),
}

/// Where a peer came from. Fixed once the peer is registered.
pub(super) struct PeerOrigin {
    /// Immutable endpoint-generation configuration, including reconnects.
    pub(super) options: Arc<Options>,
    /// Endpoint this peer arrived at (bind side) or dialed to (connect
    /// side). Surfaced in monitor events.
    pub(super) endpoint: Endpoint,
    /// Dialed or accepted. Dialed peers redial after a mid-session drop.
    pub(super) side: Side,
    /// Send-strategy route id. For connect-side round-robin pipes this is
    /// allocated at `connect()` time and can differ from the peer id.
    pub(super) route_id: u64,
    /// Whose latest message one of this peer replaces, if the socket
    /// conflates.
    pub(super) lane: Lane,
    pub(super) ident: PeerIdent,
    pub(super) local_address: Option<PeerIdent>,
    pub(super) remote_address: Option<PeerIdent>,
    /// Logical data IO thread index used by routing. The driver future owns
    /// its load reservation.
    pub(super) io_thread: usize,
}

impl PeerOrigin {
    /// What monitors and `connections()` report for this peer.
    pub(super) fn peer_info(
        &self,
        connection_id: u64,
        peer_properties: &Arc<PeerProperties>,
        zmtp_version: (u8, u8),
    ) -> PeerInfo {
        PeerInfo {
            authentication: peer_properties.authentication.clone(),
            diagnostics: omq_proto::PeerDiagnostics {
                endpoint: self.endpoint.to_string(),
                local_address: self.local_address.clone(),
                remote_address: self.remote_address.clone(),
            },
            connection_id,
            peer_address: super::peer_ident_socket_addr(&self.ident)
                .or_else(|| super::peer_ident_socket_addr(self.remote_address.as_ref()?)),
            peer_identity: peer_properties.identity.clone(),
            peer_properties: peer_properties.clone(),
            zmtp_version,
        }
    }
}

/// Handshake state and what the handshake learned about the peer.
#[derive(Default)]
pub(super) struct PeerHandshake {
    /// True after this peer is eligible for data-plane routing. For
    /// ZMTP byte streams this flips on `HandshakeSucceeded`; pre-auth
    /// peers stay pending and must not count against socket-type peer
    /// limits.
    pub(super) ready: bool,
    pub(super) ready_since: Option<std::time::Instant>,
    /// Pending-handshake slot, held only by byte-stream peers still inside
    /// the ZMTP handshake and by accepted inproc peers of a PEER, which may
    /// have to wait. Raw STREAM and DART have no ZMTP handshake.
    pub(super) admission: Option<PendingHandshake>,
    /// The socket refused the peer, and has reported that.
    pub(super) refused: bool,
    /// Set on `HandshakeSucceeded` (the peer's READY property or server-
    /// generated default). Stays empty if the peer sent no identity.
    pub(super) identity: bytes::Bytes,
    /// Populated on `HandshakeSucceeded` so Disconnected events can carry
    /// the last-known identity / properties.
    pub(super) info: Option<PeerInfo>,
}

/// How far the actor got through the peer's events, plus the driver's
/// final result once it arrives.
#[derive(Default)]
pub(super) struct PeerProgress {
    pub(super) handled_events: u64,
    pub(super) handled_control: u64,
    pub(super) completion: Option<PeerCompletion>,
    /// The route was redialed when the driver ended, ahead of the peer's
    /// removal.
    pub(super) redialed: bool,
}

impl PeerProgress {
    /// The connection ended. The peer stays until the application took
    /// every event it delivered.
    pub(super) const fn ended(&self) -> bool {
        self.completion.is_some()
    }
}

pub(super) struct PeerEntry {
    pub(super) origin: PeerOrigin,
    pub(super) handle: PeerDriverHandle,
    pub(super) handshake: PeerHandshake,
    pub(super) progress: PeerProgress,
    /// What the peer subscribed to or joined, shared with its driver, when
    /// the socket limits it.
    pub(super) subscriptions: Option<Arc<crate::engine::subscription_ledger::SubscriptionLedger>>,
    /// What a publisher still has to say to this subscriber.
    pub(super) welcome: Option<bytes::Bytes>,
    /// Inproc receive port and its sink, opened once this peer is ready.
    pub(super) inproc_inbound: Option<(
        Arc<crate::transport::inproc::InprocPort>,
        crate::transport::inproc::OpenPort,
    )>,
    /// Inproc callers waiting for either side's commands to apply.
    pub(super) inproc_settle: Option<crate::transport::inproc::InprocSettle>,
    pub(super) task: Option<JoinHandle<()>>,
    /// Counts a non-inproc peer as a wire route while its entry lives.
    pub(super) _wire_route: Option<crate::socket::send_budget::WireRoute>,
}

impl PeerEntry {
    /// A peer that has not finished any handshake and has no task yet.
    pub(super) fn new(origin: PeerOrigin, handle: PeerDriverHandle) -> Self {
        Self {
            origin,
            handle,
            handshake: PeerHandshake::default(),
            progress: PeerProgress::default(),
            subscriptions: None,
            welcome: None,
            inproc_inbound: None,
            inproc_settle: None,
            task: None,
            _wire_route: None,
        }
    }

    /// Count this peer as a wire route until the entry drops.
    pub(super) fn holding(self, route: crate::socket::send_budget::WireRoute) -> Self {
        Self {
            _wire_route: Some(route),
            ..self
        }
    }

    /// What the peer sent in its handshake, once that is over.
    pub(super) fn properties(&self) -> Option<Arc<PeerProperties>> {
        let info = self.handshake.info.as_ref()?;
        Some(info.peer_properties.clone())
    }

    /// Ready, and its connection has not ended.
    pub(super) const fn live(&self) -> bool {
        self.handshake.ready && !self.progress.ended()
    }

    /// The other end of this inproc connection is closing or gone.
    pub(super) fn leaving(&self) -> bool {
        self.inproc_settle
            .as_ref()
            .is_some_and(crate::transport::inproc::InprocSettle::is_closed)
    }

    /// True while a byte-stream peer is inside its ZMTP handshake.
    pub(super) fn pending_handshake(&self) -> bool {
        self.handshake.admission.is_some()
    }

    /// What follows this connection, which ended for `reason`. `LocalClose`
    /// means that the application closed it with an empty STREAM message.
    pub(super) fn ending(&self, reason: &DisconnectReason) -> Ending {
        if *reason == DisconnectReason::LocalClose || self.stop_after_handshake_failure() {
            return Ending::Stop;
        }
        if !matches!(reason, DisconnectReason::HandshakeRefused(_)) {
            return Ending::Redial;
        }

        let options = &self.origin.options;
        match (options.reconnect, options.reconnect_after_refusal) {
            (ReconnectPolicy::Disabled, _) | (_, None) => Ending::Stop,
            (_, Some(delay)) => Ending::RedialAfter(delay),
        }
    }

    pub(super) fn stop_after_handshake_failure(&self) -> bool {
        self.origin.options.reconnect_stop_handshake_failed
            && !self.handshake.ready
            && (self.pending_handshake()
                || matches!(self.origin.endpoint, omq_proto::Endpoint::Inproc { .. }))
    }

    /// Cancel the peer's driver and take its task to join.
    pub(super) fn cancel_task(&mut self) -> Option<JoinHandle<()>> {
        self.handle.cancel.cancel();
        self.task.take()
    }

    /// Monitor event for a handshake this peer failed.
    pub(super) fn handshake_failed(&self, reason: impl Into<String>) -> MonitorEvent {
        MonitorEvent::HandshakeFailed {
            auth_status: None,
            endpoint: self.origin.endpoint.clone(),
            peer_ident: self.origin.ident.clone(),
            reason: reason.into(),
        }
    }
}
