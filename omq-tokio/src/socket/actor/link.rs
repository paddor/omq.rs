//! What the socket handle shares with its actor: commands, the handle
//! link, and the actor's environment.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::Duration;

use futures::channel::oneshot;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{
    ConnectionStatus, Endpoint, MonitorPublisher, MonitorStream, PeerInfo, PeerSubscriptions,
    Result,
};

/// Settings one bind or connect replaces in the options its endpoint
/// captures. A setting that only some transports use belongs here, so it
/// passes the handle, command and capture steps without its own argument.
#[derive(Debug, Default)]
pub(crate) struct EndpointOverrides {
    /// Take the place of the socket's options, except for those that all of
    /// its endpoints share.
    pub(crate) options: Option<Box<omq_proto::Options>>,
    pub(crate) compression: Option<Box<omq_proto::CompressionOptions>>,
    /// Identity and policy for one Iroh endpoint.
    #[cfg(feature = "iroh")]
    pub(crate) iroh: Option<Box<omq_proto::Options>>,
    /// Server key of one CURVE connect.
    #[cfg(feature = "curve")]
    pub(crate) curve_server_key: Option<Box<omq_proto::CurvePublicKey>>,
    /// Leave the host name of a TCP connect to its dialer, which looks it up
    /// until it resolves. Otherwise the first failure is the caller's.
    pub(crate) resolve_later: bool,
}

#[cfg(feature = "curve")]
impl From<omq_proto::CurvePublicKey> for EndpointOverrides {
    fn from(server_public: omq_proto::CurvePublicKey) -> Self {
        Self {
            curve_server_key: Some(Box::new(server_public)),
            ..Self::default()
        }
    }
}

#[cfg(feature = "iroh")]
impl From<omq_proto::Options> for EndpointOverrides {
    fn from(iroh: omq_proto::Options) -> Self {
        Self {
            iroh: Some(Box::new(iroh)),
            ..Self::default()
        }
    }
}

impl EndpointOverrides {
    pub(crate) fn with_options(options: omq_proto::Options) -> Self {
        Self {
            options: Some(Box::new(options)),
            ..Self::default()
        }
    }
}

impl From<omq_proto::CompressionOptions> for EndpointOverrides {
    fn from(compression: omq_proto::CompressionOptions) -> Self {
        Self {
            compression: Some(Box::new(compression)),
            ..Self::default()
        }
    }
}

/// Requests from the socket handle to its actor.
#[derive(Debug)]
pub(crate) enum SocketCommand {
    Bind {
        endpoint: Endpoint,
        overrides: EndpointOverrides,
        ack: oneshot::Sender<Result<Endpoint>>,
    },
    /// Bind to a socket that already listens.
    BindListener {
        listener: crate::transport::StdListener,
        ack: oneshot::Sender<Result<Endpoint>>,
    },
    Connect {
        endpoint: Endpoint,
        overrides: EndpointOverrides,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Replace the IP allowlist that later binds capture.
    SetIpAllowlist {
        allowlist: Option<omq_proto::IpAllowlist>,
        ack: oneshot::Sender<Result<()>>,
    },
    Subscribe {
        prefix: bytes::Bytes,
        ack: oneshot::Sender<Result<()>>,
    },
    Unsubscribe {
        prefix: bytes::Bytes,
        ack: oneshot::Sender<Result<()>>,
    },
    Join {
        group: bytes::Bytes,
        ack: oneshot::Sender<Result<()>>,
    },
    Leave {
        group: bytes::Bytes,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Subscribe, cancel, join or leave if every peer has room for the change.
    /// Otherwise nothing changes, and the reply holds the lanes without room.
    TryChangeTopics {
        change: omq_proto::proto::Command,
        ack: oneshot::Sender<Result<super::subscriptions::Backlog>>,
    },
    /// XSUB: send a message that is no subscription to every publisher.
    SendUpstream(omq_proto::Message),
    /// Tear down a previously-established listener for `endpoint`.
    Unbind {
        endpoint: Endpoint,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Tear down all listeners.
    UnbindAll { ack: oneshot::Sender<()> },
    /// Tear down a previously-started dialer for `endpoint`.
    Disconnect {
        endpoint: Endpoint,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Close one live or pending peer keyed by `connection_id`.
    DisconnectPeer {
        connection_id: u64,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Snapshot the live status of one peer keyed by `connection_id`.
    QueryConnection {
        connection_id: u64,
        ack: oneshot::Sender<Option<ConnectionStatus>>,
    },
    /// Snapshot one SERVER peer keyed by its message routing id.
    QueryPeerInfo {
        routing_id: u32,
        ack: oneshot::Sender<Option<PeerInfo>>,
    },
    /// Snapshot every currently-connected peer.
    QueryConnections {
        ack: oneshot::Sender<Vec<ConnectionStatus>>,
    },
    /// Subscribe a monitor stream and snapshot every ready peer's
    /// subscriptions in the same actor step.
    MonitorWithSubscriptions {
        ack: oneshot::Sender<(MonitorStream, Vec<PeerSubscriptions>)>,
    },
    QueryStreamRoutingId {
        ack: oneshot::Sender<Option<bytes::Bytes>>,
    },
    /// Replace the options that only the C library sets.
    SetLibzmqOptions {
        options: Box<omq_proto::options::LibzmqOptions>,
        ack: oneshot::Sender<()>,
    },
    /// Count the distinct prefixes that this socket or its peers subscribed to.
    QueryTopicsCount { ack: oneshot::Sender<usize> },
    Close {
        ack: Option<oneshot::Sender<Result<()>>>,
        linger: CloseLinger,
    },
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum CloseLinger {
    Configured,
    Override(Option<Duration>),
}

impl CloseLinger {
    /// The linger this close uses, given the socket's configured one.
    pub(crate) fn resolve(self, configured: Option<Duration>) -> Option<Duration> {
        match self {
            Self::Configured => configured,
            Self::Override(value) => value,
        }
    }
}

/// Actor-side ends of what a socket handle shares with its actor.
pub(crate) struct HandleLink {
    pub(crate) cmd_rx: mpsc::Receiver<SocketCommand>,
    pub(crate) recv_tx: Arc<crate::socket::recv::SharedRecvPipe>,
    pub(crate) cancel: CancellationToken,
    pub(crate) monitor: MonitorPublisher,
    pub(crate) spsc: crate::socket::recv::SpscHandles,
    /// Producer side of native PEER receive routes.
    pub(crate) peer_recv_routes: Option<crate::socket::peer_recv::PeerRecvRoutes>,
    pub(crate) shared: HandleShared,
}

/// State the socket handle reads or updates without an actor hop.
#[derive(Clone, Debug)]
pub(crate) struct HandleShared {
    /// REQ alternation flag for lock-free send/recv on REQ. The actor resets
    /// it on peer disconnect.
    pub(crate) req_awaiting_reply: Arc<crate::socket::handle::ReqAwaitingReply>,
    pub(crate) subscribe_count: Arc<AtomicU64>,
    pub(crate) ready_peers: Arc<crate::socket::handle::ReadyPeers>,
    /// Live peers and UDP dialers with a driver, which make sends spend
    /// their bytes from the send budget.
    pub(crate) wire_routes: Arc<crate::socket::send_budget::WireRoutes>,
    /// Set by [`Socket::queue_only_for_connections`](crate::Socket).
    pub(crate) connections_only: Arc<AtomicBool>,
    pub(crate) late_options: Arc<crate::socket::late_options::LateOptions>,
    /// What the last refused subscription change waits for.
    pub(crate) refused_topics: Arc<std::sync::Mutex<super::subscriptions::Backlog>>,
}

impl HandleShared {
    pub(crate) fn new() -> Self {
        Self {
            req_awaiting_reply: Arc::default(),
            subscribe_count: Arc::new(AtomicU64::new(0)),
            ready_peers: Arc::default(),
            wire_routes: Arc::default(),
            connections_only: Arc::default(),
            late_options: Arc::default(),
            refused_topics: Arc::default(),
        }
    }
}

/// Where the actor runs, plus an optional caller-provided receive sink and
/// the socket's native or libzmq semantics.
pub(crate) struct DriverEnv {
    pub(crate) io_pool: crate::context::IoPoolHandle,
    pub(crate) inproc_registry: Arc<crate::transport::inproc::InprocRegistry>,
    #[cfg(feature = "iroh")]
    pub(crate) iroh_registry: Arc<crate::transport::iroh::Registry>,
    pub(crate) recv_sink_config: Option<Arc<crate::engine::RecvSinkConfig>>,
    pub(crate) compatibility: crate::routing::Compatibility,
}
