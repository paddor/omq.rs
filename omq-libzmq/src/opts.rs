//! Socket options overlay and `zmq_setsockopt` / `zmq_getsockopt`.
//!
//! Both entry points dispatch through per-category handlers. The match
//! arms inside them are intentionally repetitive: each option is
//! self-contained and easy to audit. Extracting duration-conversion
//! helpers was considered and rejected as not worth the indirection.
#![expect(clippy::cast_possible_wrap)]

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::MechanismSetup;
use omq_tokio::options::{
    DEFAULT_BACKLOG, KeepAlive, LibzmqOptions, MAX_QUEUE_CAPACITY, OnMute, ReconnectPolicy,
    WorkloadProfile,
};

use crate::socket::DEFAULT_HWM;

#[cfg(feature = "quic")]
mod quic;

mod access;
mod check;
mod codes;
mod get;
mod live;
mod pubsub;
mod raw;
mod set;
mod set_security;

use codes::DEFAULT_HANDSHAKE_IVL_MS;
pub use get::zmq_getsockopt;
pub(crate) use live::connected;
pub(crate) use raw::OptOut;
pub(crate) use set::apply_req_rules;
pub use set::zmq_setsockopt;
pub use set_security::{OmqPlainCredential, omq_socket_set_plain_server_credentials};

/// Default `OMQ_MAX_MESSAGE_PARTS`. libzmq has no part limit, so this is far
/// above the omq-tokio default.
const DEFAULT_MAX_MESSAGE_PARTS: i32 = 65_536;

/// Default `OMQ_MAX_PEER_SUBSCRIPTIONS`, above the omq-tokio default for the
/// same reason.
const DEFAULT_MAX_PEER_SUBSCRIPTIONS: i32 = 1 << 20;

/// Lock the socket's overlay, or `ETERM` when the lock is poisoned.
fn overlay(
    sock: &crate::socket::OmqSocket,
) -> Result<std::sync::MutexGuard<'_, SocketOverlay>, std::ffi::c_int> {
    sock.overlay.lock().map_err(|_| crate::error::ETERM)
}

#[derive(Clone, Debug)]
#[expect(clippy::struct_excessive_bools)]
pub(crate) struct SocketOverlay {
    /// `ZMQ_SNDHWM` as set; [`hwm_bound`] gives the bound it applies.
    pub send_hwm: Option<u32>,
    /// `ZMQ_RCVHWM` as set; [`hwm_bound`] gives the bound it applies.
    pub recv_hwm: Option<u32>,
    pub linger: LingerSetting,
    pub identity: Bytes,
    pub router_mandatory: bool,
    pub router_handover: bool,
    pub reconnect: ReconnectOverlay,
    pub heartbeat: HeartbeatOverlay,
    pub max_message_size: Option<usize>,
    pub arena_threshold: Option<usize>,
    pub conflate: bool,
    pub tcp: TcpOverlay,
    pub mechanism: MechanismOverlay,
    pub credentials: CredentialsOverlay,
    pub zap: ZapOverlay,
    pub access: access::AccessOverlay,
    pub sndbuf: Option<usize>,
    pub rcvbuf: Option<usize>,
    pub xpub_verbose: bool,
    pub xpub_verboser: bool,
    pub on_mute: OnMute,
    pub compression: CompressionOverlay,
    pub workload_profile: Option<WorkloadProfile>,
    pub ipv6: bool,
    /// `zmq_connect` fails for a host name that does not resolve.
    pub connect_resolve: bool,
    pub backlog: i32,
    pub immediate: bool,
    pub probe_router: bool,
    pub req_correlate: bool,
    pub req_relaxed: bool,
    pub xpub_nodrop: bool,
    pub limits: PeerLimitsOverlay,
    pub ws: WsOverlay,
    pub wss: WssOverlay,
    pub libzmq: LibzmqOptions,
    #[cfg(feature = "quic")]
    pub quic: QuicOverlay,
}

/// Reconnect, connect, and handshake timing.
#[derive(Clone, Debug)]
pub(crate) struct ReconnectOverlay {
    pub ivl: Option<Duration>,
    pub ivl_max: Option<Duration>,
    /// `ZMQ_RECONNECT_STOP` flags.
    pub stop: i32,
    pub handshake_ivl: Option<Duration>,
    /// `ZMQ_CONNECT_TIMEOUT` in milliseconds; 0 or less is unset.
    pub connect_timeout: i32,
}

impl Default for ReconnectOverlay {
    fn default() -> Self {
        Self {
            ivl: Some(Duration::from_millis(100)),
            ivl_max: None,
            stop: 0,
            handshake_ivl: None,
            connect_timeout: 0,
        }
    }
}

impl ReconnectOverlay {
    fn policy(&self) -> ReconnectPolicy {
        match (self.ivl, self.ivl_max) {
            (None, _) => ReconnectPolicy::Disabled,
            (Some(min), None) => ReconnectPolicy::Fixed(min),
            (Some(min), Some(max)) => ReconnectPolicy::Exponential { min, max },
        }
    }

    /// A positive `ZMQ_CONNECT_TIMEOUT` also caps the handshake; the shorter limit wins.
    fn handshake_timeout(&self) -> Option<Duration> {
        match (self.handshake_ivl, self.connect_timeout) {
            (Some(h), t) if t > 0 => Some(h.min(Duration::from_millis(t as u64))),
            (None, t) if t > 0 => Some(Duration::from_millis(t as u64)),
            (None, _) => Some(Duration::from_millis(DEFAULT_HANDSHAKE_IVL_MS as u64)),
            (h, _) => h,
        }
    }
}

/// ZMTP heartbeat timing.
#[derive(Clone, Debug, Default)]
pub(crate) struct HeartbeatOverlay {
    pub ivl: Option<Duration>,
    pub ttl: Option<Duration>,
    pub timeout: Option<Duration>,
}

/// TCP keepalive and retransmit timeout.
#[derive(Clone, Debug, Default)]
pub(crate) struct TcpOverlay {
    /// `ZMQ_TCP_KEEPALIVE`: 1 on, 0 off, else the system default.
    pub keepalive: i32,
    pub cnt: Option<u32>,
    pub idle: Option<Duration>,
    pub intvl: Option<Duration>,
    /// `ZMQ_TCP_MAXRT` in milliseconds; 0 keeps the system default.
    pub maxrt: i32,
}

impl TcpOverlay {
    fn keepalive_options(&self) -> KeepAlive {
        match self.keepalive {
            1 => KeepAlive::Enabled {
                idle: self.idle,
                intvl: self.intvl,
                cnt: self.cnt,
            },
            0 => KeepAlive::Disabled,
            _ => KeepAlive::Default,
        }
    }

    fn user_timeout(&self) -> Option<Duration> {
        u64::try_from(self.maxrt)
            .ok()
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis)
    }
}

/// OMQ compression settings for `lz4+tcp://` and `zstd+tcp://`.
#[derive(Clone, Debug, Default)]
pub(crate) struct CompressionOverlay {
    pub level: Option<i32>,
    pub dict: Option<Bytes>,
    pub auto_train: bool,
}

/// ZAP domain and `ZMQ_ZAP_ENFORCE_DOMAIN`.
#[derive(Clone, Debug, Default)]
pub(crate) struct ZapOverlay {
    pub domain: String,
    pub enforce: bool,
}

/// `OMQ_MAX_MESSAGE_PARTS` and `OMQ_MAX_PEER_SUBSCRIPTIONS` as set: a
/// positive limit, or -1 for no limit.
#[derive(Clone, Debug)]
pub(crate) struct PeerLimitsOverlay {
    pub max_message_parts: i32,
    pub max_peer_subscriptions: i32,
}

impl Default for PeerLimitsOverlay {
    fn default() -> Self {
        Self {
            max_message_parts: DEFAULT_MAX_MESSAGE_PARTS,
            max_peer_subscriptions: DEFAULT_MAX_PEER_SUBSCRIPTIONS,
        }
    }
}

impl PeerLimitsOverlay {
    /// The backend limit for a stored value. -1 does not convert, so it is
    /// `None`: no limit.
    fn limit(value: i32) -> Option<usize> {
        usize::try_from(value).ok()
    }
}

/// WebSocket origin policy and peer limit.
#[derive(Clone, Debug)]
pub(crate) struct WsOverlay {
    pub allowed_origins: Vec<String>,
    pub max_ready_peers: i32,
}

impl Default for WsOverlay {
    fn default() -> Self {
        Self {
            allowed_origins: Vec::new(),
            max_ready_peers: 1024,
        }
    }
}

impl WsOverlay {
    fn options(&self) -> omq_tokio::options::WsOptions {
        omq_tokio::options::WsOptions {
            allowed_origins: self.allowed_origins.clone(),
            max_ready_peers: usize::try_from(self.max_ready_peers)
                .expect("validated WS peer limit"),
        }
    }
}

/// WebSocket TLS material.
#[derive(Clone, Debug)]
pub(crate) struct WssOverlay {
    pub key_pem: Option<SecretBytes>,
    pub cert_pem: Option<Vec<u8>>,
    pub trust_pem: Option<Vec<u8>>,
    pub hostname: Option<String>,
    pub trust_system: bool,
}

impl Default for WssOverlay {
    fn default() -> Self {
        Self {
            key_pem: None,
            cert_pem: None,
            trust_pem: None,
            hostname: None,
            trust_system: true,
        }
    }
}

impl WssOverlay {
    fn tls(&self) -> omq_tokio::options::WssTls {
        omq_tokio::options::WssTls {
            server_cert_pem: self.cert_pem.clone(),
            server_key_pem: self.key_pem.as_ref().map(|key| key.0.clone()),
            trust_pem: self.trust_pem.clone(),
            hostname: self.hostname.clone(),
            trust_system: self.trust_system,
            accept_invalid_certs: false,
        }
    }
}

/// Keep the overlay's derived Debug without exposing a WSS private key.
#[derive(Clone)]
pub(crate) struct SecretBytes(Vec<u8>);

impl std::fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// `OMQ_QUIC_*` settings; fixed when the backend socket materializes.
#[cfg(feature = "quic")]
#[derive(Clone)]
pub(crate) struct QuicOverlay {
    pub cert_pem: Option<Vec<u8>>,
    pub key_pem: Option<Vec<u8>>,
    pub trust_pem: Option<Vec<u8>>,
    pub server_name: Option<String>,
    pub trust_system: bool,
    pub stream_window: i32,
    #[cfg(feature = "webtransport")]
    pub allowed_origins: Vec<String>,
    #[cfg(feature = "webtransport")]
    pub webtransport_path: String,
    pub max_ready_peers: i32,
}

#[cfg(feature = "quic")]
impl std::fmt::Debug for QuicOverlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("QuicOverlay");
        debug.field("cert_pem", &self.cert_pem);
        debug.field("key_pem", &self.key_pem.as_ref().map(|_| "<redacted>"));
        debug.field("trust_pem", &self.trust_pem);
        debug.field("server_name", &self.server_name);
        debug.field("trust_system", &self.trust_system);
        debug.field("stream_window", &self.stream_window);
        #[cfg(feature = "webtransport")]
        debug.field("allowed_origins", &self.allowed_origins);
        #[cfg(feature = "webtransport")]
        debug.field("webtransport_path", &self.webtransport_path);
        debug.field("max_ready_peers", &self.max_ready_peers);

        debug.finish()
    }
}

#[cfg(feature = "quic")]
impl Default for QuicOverlay {
    fn default() -> Self {
        let defaults = omq_tokio::options::QuicOptions::default();
        Self {
            cert_pem: None,
            key_pem: None,
            trust_pem: None,
            server_name: None,
            trust_system: true,
            stream_window: i32::try_from(defaults.stream_window).unwrap_or(i32::MAX),
            #[cfg(feature = "webtransport")]
            allowed_origins: Vec::new(),
            #[cfg(feature = "webtransport")]
            webtransport_path: defaults.webtransport_path,
            max_ready_peers: i32::try_from(defaults.max_ready_peers).unwrap_or(i32::MAX),
        }
    }
}

#[cfg(feature = "quic")]
impl QuicOverlay {
    fn options(&self) -> omq_tokio::options::QuicOptions {
        omq_tokio::options::QuicOptions {
            server_cert_pem: self.cert_pem.clone(),
            server_key_pem: self.key_pem.clone(),
            trust_pem: self.trust_pem.clone(),
            trust_system: self.trust_system,
            server_name: self.server_name.clone(),
            stream_window: u32::try_from(self.stream_window).expect("validated window"),
            max_ready_peers: usize::try_from(self.max_ready_peers).expect("validated limit"),
            #[cfg(feature = "webtransport")]
            allowed_origins: self.allowed_origins.clone(),
            #[cfg(feature = "webtransport")]
            webtransport_path: self.webtransport_path.clone(),
            ..omq_tokio::options::QuicOptions::default()
        }
    }
}

impl Default for SocketOverlay {
    fn default() -> Self {
        Self {
            send_hwm: None,
            recv_hwm: None,
            linger: LingerSetting::Unset,
            identity: Bytes::new(),
            router_mandatory: false,
            router_handover: true,
            reconnect: ReconnectOverlay::default(),
            heartbeat: HeartbeatOverlay::default(),
            max_message_size: None,
            arena_threshold: None,
            conflate: false,
            tcp: TcpOverlay::default(),
            mechanism: MechanismOverlay::Null,
            credentials: CredentialsOverlay::default(),
            zap: ZapOverlay::default(),
            access: access::AccessOverlay::default(),
            sndbuf: None,
            rcvbuf: None,
            xpub_verbose: false,
            xpub_verboser: false,
            on_mute: OnMute::Block,
            compression: CompressionOverlay::default(),
            workload_profile: None,
            ipv6: false,
            connect_resolve: false,
            backlog: i32::try_from(DEFAULT_BACKLOG).unwrap_or(i32::MAX),
            immediate: false,
            probe_router: false,
            req_correlate: false,
            req_relaxed: false,
            xpub_nodrop: false,
            limits: PeerLimitsOverlay::default(),
            ws: WsOverlay::default(),
            wss: WssOverlay::default(),
            libzmq: LibzmqOptions {
                xpub_unknown_cancels: true,
                limits_each_frame: true,
                ..LibzmqOptions::default()
            },
            #[cfg(feature = "quic")]
            quic: QuicOverlay::default(),
        }
    }
}

/// The mechanism and the role in it. A client and a CURVE server take what they
/// need from [`CredentialsOverlay`].
#[derive(Clone, Default)]
pub(crate) enum MechanismOverlay {
    #[default]
    Null,
    PlainServer,
    PlainServerCredentials {
        credentials: Vec<(String, String)>,
    },
    PlainClient,
    CurveServer,
    CurveClient,
}

impl std::fmt::Debug for MechanismOverlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => f.write_str("Null"),
            Self::PlainServer => f.write_str("PlainServer"),
            Self::PlainServerCredentials { credentials } => f
                .debug_struct("PlainServerCredentials")
                .field("count", &credentials.len())
                .finish(),
            Self::PlainClient => f.write_str("PlainClient"),
            Self::CurveServer => f.write_str("CurveServer"),
            Self::CurveClient => f.write_str("CurveClient"),
        }
    }
}

/// The login and the CURVE keys of the socket. As in libzmq, they stay when
/// another mechanism takes over, and apply again with their own.
#[derive(Clone, Default)]
pub(crate) struct CredentialsOverlay {
    pub username: String,
    pub password: String,
    pub public_key: [u8; 32],
    pub secret_key: [u8; 32],
    /// Of the server that a CURVE client connects to.
    pub server_key: [u8; 32],
}

impl std::fmt::Debug for CredentialsOverlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialsOverlay")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("public_key", &self.public_key)
            .field("secret_key", &"<redacted>")
            .field("server_key", &self.server_key)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum LingerSetting {
    #[default]
    Unset,
    Forever,
    Finite(Duration),
}

impl SocketOverlay {
    pub(crate) fn effective_linger(&self) -> Option<Duration> {
        match self.linger {
            LingerSetting::Unset | LingerSetting::Forever => None,
            LingerSetting::Finite(d) => Some(d),
        }
    }

    fn linger_ms(&self) -> i32 {
        match self.linger {
            LingerSetting::Unset | LingerSetting::Forever => -1,
            LingerSetting::Finite(d) => d.as_millis() as i32,
        }
    }

    pub(crate) fn to_options(&self) -> omq_tokio::Options {
        let mut options = omq_tokio::Options {
            send_hwm: hwm_bound(self.send_hwm),
            recv_hwm: hwm_bound(self.recv_hwm),
            linger: self.effective_linger(),
            identity: self.identity.clone(),
            max_message_size: self.max_message_size,
            max_message_parts: PeerLimitsOverlay::limit(self.limits.max_message_parts),
            max_peer_subscriptions: PeerLimitsOverlay::limit(self.limits.max_peer_subscriptions),
            arena_threshold: self.arena_threshold,
            router_mandatory: self.router_mandatory,
            probe_router: self.probe_router,
            router_handover: if self.router_handover {
                omq_tokio::RouterHandover::SamePrincipal
            } else {
                omq_tokio::RouterHandover::Reject
            },
            heartbeat_interval: self.heartbeat.ivl,
            heartbeat_ttl: self.heartbeat.ttl,
            heartbeat_timeout: self.heartbeat.timeout,
            handshake_timeout: self.reconnect.handshake_timeout(),
            conflate: self.conflate,
            tcp_keepalive: self.tcp.keepalive_options(),
            tcp_user_timeout: self.tcp.user_timeout(),
            reconnect: self.reconnect.policy(),
            send_buffer_size: self.sndbuf,
            backlog: u32::try_from(self.backlog).unwrap_or(DEFAULT_BACKLOG),
            recv_buffer_size: self.rcvbuf,
            mechanism: self.mechanism_setup(),
            on_mute: self.on_mute,
            compression_level: self.compression.level,
            compression_dict: self.compression.dict.clone(),
            compression_auto_train: self.compression.auto_train,
            workload_profile: self.workload_profile,
            xpub_nodrop: self.xpub_nodrop,
            xpub_verbose: self.xpub_verbose,
            xpub_verboser: self.xpub_verboser,
            reconnect_stop_conn_refused: (self.reconnect.stop & 1) != 0,
            reconnect_stop_handshake_failed: (self.reconnect.stop & 2) != 0,
            ws: self.ws.options(),
            wss_tls: self.wss.tls(),
            libzmq: self.libzmq.clone(),
            #[cfg(feature = "quic")]
            quic: self.quic.options(),
            ..Default::default()
        };
        self.access.apply(&mut options);
        options
    }

    fn mechanism_setup(&self) -> MechanismSetup {
        let credentials = &self.credentials;
        match &self.mechanism {
            MechanismOverlay::Null => MechanismSetup::Null,
            MechanismOverlay::PlainServer => MechanismSetup::PlainServer {
                // Replaced with the context's ZAP authenticator during socket
                // materialization. Keep detached overlays fail-closed.
                authenticator: omq_tokio::Authenticator::new(|_| false),
            },
            MechanismOverlay::PlainServerCredentials { credentials } => {
                MechanismSetup::PlainServer {
                    authenticator: omq_tokio::Authenticator::plain_credentials(credentials.clone()),
                }
            }
            MechanismOverlay::PlainClient => MechanismSetup::PlainClient {
                username: credentials.username.clone(),
                password: credentials.password.clone(),
            },
            MechanismOverlay::CurveServer => curve_server_setup(&credentials.secret_key),
            MechanismOverlay::CurveClient => MechanismSetup::CurveClient {
                our_keypair: omq_tokio::CurveKeypair {
                    secret: omq_tokio::CurveSecretKey::from_bytes(credentials.secret_key),
                    public: omq_tokio::CurvePublicKey::from_bytes(credentials.public_key),
                },
                server_public: omq_tokio::CurvePublicKey::from_bytes(credentials.server_key),
            },
        }
    }
}

/// The message bound of an HWM option. libzmq reads 0 as no limit; OMQ
/// bounds every queue, so 0 selects the largest bound it supports.
const fn hwm_bound(hwm: Option<u32>) -> u32 {
    match hwm {
        None => DEFAULT_HWM as u32,
        Some(0) => MAX_QUEUE_CAPACITY as u32,
        Some(n) => n,
    }
}

/// libzmq stores only the CURVE server secret key; derive the public half from it.
fn curve_server_setup(secret_key: &[u8; 32]) -> MechanismSetup {
    let sec = omq_tokio::CurveSecretKey::from_bytes(*secret_key);
    let pubk = sec.derive_public();

    MechanismSetup::CurveServer {
        our_keypair: omq_tokio::CurveKeypair {
            secret: sec,
            public: pubk,
        },
        options: omq_tokio::CurveServerOptions::default(),
    }
}

#[cfg(test)]
mod tests;
