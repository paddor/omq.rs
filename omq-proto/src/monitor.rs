//! Connection-lifecycle event types.
//!
//! `MonitorEvent` and friends are pure data. The runtime backend emits
//! these types via its own broadcast / fan-out implementation.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use crate::endpoint::Endpoint;
use crate::error::HandshakeRefusal;
use crate::proto::PeerProperties;

/// Opaque peer identifier returned by transport accept paths. Used in
/// monitor events and by identity-routed strategies that want to
/// distinguish peers before protocol admission completes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeerIdent {
    /// Cryptographically authenticated Iroh node public key.
    #[cfg(feature = "iroh")]
    Iroh([u8; 32]),
    /// IP peer socket address, including TCP, QUIC, and DART.
    Socket(SocketAddr),
    /// IPC peer path.
    Path(String),
    /// Inproc peer name.
    Inproc(String),
}

impl fmt::Display for PeerIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(feature = "iroh")]
            Self::Iroh(key) => {
                f.write_str(&crate::proto::z85::encode(key).map_err(|_| fmt::Error)?)
            }
            Self::Socket(a) => write!(f, "{a}"),
            Self::Path(p) => write!(f, "{p}"),
            Self::Inproc(n) => write!(f, "inproc://{n}"),
        }
    }
}

/// A connection-lifecycle event emitted by a socket.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum MonitorEvent {
    /// A transport listener could not bind its requested endpoint.
    BindFailed {
        /// Requested endpoint.
        endpoint: Endpoint,
        /// Owned error snapshot, independent of the bind call's returned error.
        failure: MonitorFailure,
    },
    /// An incoming transport could not be accepted or admitted for setup.
    AcceptFailed {
        /// Listening endpoint.
        endpoint: Endpoint,
        /// Remote identity if transport authentication already completed.
        peer_ident: Option<PeerIdent>,
        /// Error details from the accept or setup operation.
        failure: MonitorFailure,
    },
    /// A transport endpoint was retired by unbind, disconnect, or socket close.
    EndpointClosed {
        /// Canonical endpoint that closed.
        endpoint: Endpoint,
    },
    /// Bind succeeded and the listener is active.
    Listening {
        /// Bound endpoint.
        endpoint: Endpoint,
    },
    /// An incoming transport peer was accepted. For DART, compatible READY
    /// metadata has already been admitted; this does not authenticate the peer.
    Accepted {
        /// Bound endpoint that accepted this peer.
        endpoint: Endpoint,
        /// Transport-level peer identity.
        peer_ident: PeerIdent,
        /// Stable per-socket connection id.
        connection_id: u64,
    },
    /// An outbound transport peer was reached. DART emits this after local
    /// READY admission; it does not confirm remote data delivery.
    Connected {
        /// Connected endpoint.
        endpoint: Endpoint,
        /// Transport-level peer identity.
        peer_ident: PeerIdent,
        /// Stable per-socket connection id.
        connection_id: u64,
    },
    /// Protocol admission completed; the peer is locally ready for data.
    /// DART uses READY admission rather than a ZMTP handshake.
    HandshakeSucceeded {
        /// Endpoint for this peer.
        endpoint: Endpoint,
        /// Peer metadata from the completed handshake.
        peer: PeerInfo,
    },
    /// The ZMTP handshake failed.
    HandshakeFailed {
        /// Endpoint for this peer.
        endpoint: Endpoint,
        /// Transport-level peer identity.
        peer_ident: PeerIdent,
        /// Status returned by local authentication, absent for other failures.
        auth_status: Option<crate::AuthenticationStatus>,
        /// Human-readable failure reason.
        reason: String,
    },
    /// A dial attempt will retry after `retry_in`.
    ConnectDelayed {
        /// Endpoint that will be retried.
        endpoint: Endpoint,
        /// Backoff duration before the next dial.
        retry_in: Duration,
        /// One-based retry attempt count.
        attempt: u32,
    },
    /// No further connection attempt follows: after a fatal refusal, a failure at which the
    /// options stop or that `ReconnectPolicy::Disabled` does not repeat, because the endpoint
    /// leads back to the socket itself, or because the application closed the connection with an
    /// empty STREAM message.
    /// After a failed handshake, a preceding `HandshakeFailed` event retains the human-readable reason.
    ConnectStopped {
        /// Endpoint whose automatic connection attempts stopped.
        endpoint: Endpoint,
        /// Structured terminal connection failure.
        reason: DisconnectReason,
    },
    /// A peer connection was torn down.
    Disconnected {
        /// Endpoint for this peer.
        endpoint: Endpoint,
        /// Peer metadata from the connection.
        peer: PeerInfo,
        /// Close reason.
        reason: DisconnectReason,
    },
    /// A remote peer sent a SUBSCRIBE command. Emitted on PUB/XPUB
    /// sockets when the subscription is registered in the send-side
    /// prefix filter.
    SubscribeReceived {
        /// Stable per-socket id of the subscribing connection.
        connection_id: u64,
        /// Subscribed prefix.
        prefix: Bytes,
    },
    /// A SUBSCRIBE on a PUB/XPUB socket was not registered:
    /// `Options::subscription_admission` rejected it, or the peer holds
    /// `Options::max_peer_subscriptions` prefixes. The peer is not told.
    SubscribeRejected {
        /// Stable per-socket id of the subscribing connection.
        connection_id: u64,
        /// Rejected prefix.
        prefix: Bytes,
    },
    /// A remote peer sent a CANCEL command (unsubscribe).
    UnsubscribeReceived {
        /// Stable per-socket id of the canceling connection.
        connection_id: u64,
        /// Unsubscribed prefix.
        prefix: Bytes,
    },
    /// A remote peer sent a JOIN command (RADIO/DISH group membership).
    JoinReceived {
        /// Joined group name.
        group: Bytes,
    },
    /// A JOIN on a RADIO socket was not registered: the peer holds
    /// `Options::max_peer_subscriptions` groups. The peer is not told.
    JoinRejected {
        /// Stable per-socket id of the joining connection.
        connection_id: u64,
        /// Rejected group name.
        group: Bytes,
    },
    /// A remote peer sent a LEAVE command.
    LeaveReceived {
        /// Left group name.
        group: Bytes,
    },
    /// A post-handshake ZMTP command from the peer that the routing
    /// layer doesn't consume itself: `ERROR` and any `Unknown` extension
    /// command. SUBSCRIBE / CANCEL / JOIN / LEAVE / PING / PONG are
    /// handled internally and never surface here.
    PeerCommand {
        /// Endpoint for this peer.
        endpoint: Endpoint,
        /// Peer metadata from the connection.
        peer: PeerInfo,
        /// Peer-sent command.
        command: PeerCommandKind,
    },
    /// The socket driver finished teardown.
    Closed,
}

/// Cloneable transport error details for monitor subscribers.
#[derive(Debug, Clone)]
pub struct MonitorFailure {
    /// Portable error category, including errors synthesized by a transport.
    pub kind: std::io::ErrorKind,
    /// Original operating-system error number when one exists.
    pub os_error: Option<i32>,
    /// Human-readable error description.
    pub message: String,
}

impl From<&crate::Error> for MonitorFailure {
    fn from(error: &crate::Error) -> Self {
        let (kind, os_error) = match error {
            crate::Error::Io(error) => (error.kind(), error.raw_os_error()),
            crate::Error::Config(_) | crate::Error::InvalidEndpoint(_) => {
                (std::io::ErrorKind::InvalidInput, None)
            }
            crate::Error::UnsupportedScheme(_)
            | crate::Error::Protocol(_)
            | crate::Error::HandshakeFailed(_)
            | crate::Error::HandshakeRefused(_) => (std::io::ErrorKind::Unsupported, None),
            crate::Error::AuthenticationFailed { .. } => {
                (std::io::ErrorKind::PermissionDenied, None)
            }
            crate::Error::Timeout => (std::io::ErrorKind::TimedOut, None),
            crate::Error::WouldBlock => (std::io::ErrorKind::WouldBlock, None),
            _ => (std::io::ErrorKind::Other, None),
        };
        Self {
            kind,
            os_error,
            message: error.to_string(),
        }
    }
}

/// The peer-sent commands surfaced via [`MonitorEvent::PeerCommand`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PeerCommandKind {
    /// The peer sent ZMTP `ERROR { reason }`.
    Error {
        /// Peer-provided error reason.
        reason: String,
    },
    /// The peer sent an extension command we don't recognize.
    Unknown {
        /// Command name.
        name: Bytes,
        /// Raw command body.
        body: Bytes,
    },
}

/// Live status of a connected peer, returned by `Socket::connection_info`.
#[derive(Debug, Clone)]
pub struct ConnectionStatus {
    /// Stable per-socket id for this connection. A socket numbers its
    /// connections upward in the order their transports come up (accepted
    /// or dialed, before the handshake) and never reuses an id.
    pub connection_id: u64,
    /// Endpoint this connection arrived at (bind side) or dialed to.
    pub endpoint: Endpoint,
    /// Identity assigned to this peer (peer-supplied via the READY
    /// `Identity` property, or auto-generated when absent).
    pub identity: Bytes,
    /// `Some` once protocol admission completes; `None` during setup.
    pub peer_info: Option<PeerInfo>,
    /// The transport ended. The socket lists the connection until it has
    /// queued the connection's last messages for the application; it routes
    /// nothing, and a later connection can hold its identity.
    pub ended: bool,
}

/// One ready PUB or XPUB peer and its registered subscriptions, returned by
/// `Socket::monitor_with_subscriptions`.
#[derive(Debug, Clone)]
pub struct PeerSubscriptions {
    /// Peer metadata, as in `MonitorEvent::HandshakeSucceeded`.
    pub peer: PeerInfo,
    /// Admitted prefixes, sorted. A prefix appears once, also when the peer
    /// subscribed to it several times: one `UnsubscribeReceived` ends it.
    pub prefixes: Vec<Bytes>,
}

/// Why a connection was closed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DisconnectReason {
    /// Peer closed the TCP/IPC/inproc stream.
    PeerClosed,
    /// We canceled (e.g. on socket close or reconnect).
    LocalClose,
    /// Timeout, protocol violation, or I/O error.
    Error(String),
    /// The peer sent a fatal ERROR during the security handshake.
    HandshakeRefused(Arc<HandshakeRefusal>),
    /// Local authentication refused the connection.
    AuthenticationFailed {
        /// Authentication service result.
        status: crate::AuthenticationStatus,
        /// Human-readable failure reason.
        reason: String,
    },
    /// A new connection claimed the same routing identity.
    Handover,
}

/// Peer admission snapshot, also carried by monitor events.
/// Authentication is separate from transport diagnostics and peer claims.
/// Heavy fields are reference-counted.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    /// Locally verified facts; use these for application authorization.
    pub authentication: Arc<crate::PeerAuthentication>,
    /// Transport observations for diagnostics, not application identity.
    pub diagnostics: crate::PeerDiagnostics,
    /// Diagnostic only: stable per-socket id for this connection.
    pub connection_id: u64,
    /// Diagnostic only: `SocketAddr` for IP peers; `None` for IPC / inproc.
    pub peer_address: Option<SocketAddr>,
    /// Untrusted routing identity declared via READY; absent for generated identities.
    pub peer_identity: Option<Bytes>,
    /// READY property bag, including untrusted peer claims. Use `authentication`
    /// for authorization; presence here does not establish provenance.
    pub peer_properties: Arc<PeerProperties>,
    /// Diagnostic only: negotiated ZMTP version (`(3, 0)` or `(3, 1)`). `(0, 0)` for DART,
    /// whose version is the `DART-Version` READY property.
    pub zmtp_version: (u8, u8),
}

/// Error returned while waiting for a monitor event.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MonitorRecvError {
    /// Monitor event stream closed.
    #[error("socket closed")]
    Closed,
    /// Monitor receiver missed events due to bounded channel capacity.
    #[error("monitor lagged behind; missed {0} events")]
    Lagged(u64),
}

/// Error returned by nonblocking monitor receive.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MonitorTryRecvError {
    /// No monitor events are ready.
    #[error("no events ready")]
    Empty,
    /// Monitor event stream closed.
    #[error("socket closed")]
    Closed,
    /// Monitor receiver missed events due to bounded channel capacity.
    #[error("monitor lagged behind; missed {0} events")]
    Lagged(u64),
}
