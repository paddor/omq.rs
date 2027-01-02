//! omq-tokio - tokio-runtime backend for omq.
//!
//! Wire-compatible with libzmq. Supports 20 socket types, TCP / IPC /
//! inproc / UDP transports, Linux SHM for all but STREAM sockets,
//! NULL / PLAIN / CURVE / CRYPT mechanisms, and the
//! lz4+tcp / zstd+tcp compression transports.
//!
//! The codec, message types, mechanism handshakes, and routing
//! algorithms live in the runtime-agnostic `omq-proto` crate.
//! This crate provides the tokio glue: per-connection drivers,
//! transport implementations, and the public `Socket` actor.
//!
//! # Compatibility warnings
//!
//! Native `Options::linger` defaults to zero, unlike libzmq's forever linger
//! default. Native `Options::send_hwm` counts messages, not bytes, and is not
//! an exact total queue cap. Bound no-peer round-robin sends mute like libzmq.
//! Connected no-peer round-robin sends queue in a connect-side pre-ready pipe
//! unless `omq-libzmq` has `ZMQ_IMMEDIATE=1`.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod blocking;
pub mod context;
#[cfg(feature = "dart")]
pub mod diagnostics;
pub mod engine;
pub mod exclusive;
mod network_limit;
pub mod proxy;
pub(crate) mod routing;
pub mod socket;
pub mod transport;

// Re-export the sans-I/O surface so downstream callers don't have
// to depend on omq-proto explicitly. Identical surface to the
// pre-split crate.
pub use omq_proto::{
    AuthenticationRequest, AuthenticationResult, AuthenticationStatus, Authenticator,
    MechanismPeerInfo,
};
pub use omq_proto::{
    CompressionKind, CompressionOptions, Endpoint, EndpointRole, EndpointSpec, Error, Frame,
    FrameFlags, HandshakeRefusal, IntoPayloads, IpAllowlist, KeepAlive, MechanismConfig,
    MechanismSetup, Message, MessageIter, MessagePool, MonitorFailure, OnMute, Options,
    PartCountError, Payload, PayloadMut, ReconnectPolicy, Result, RouterHandover, SocketType,
    TrySendError, is_compatible,
};
#[cfg(feature = "crypt")]
pub use omq_proto::{
    CryptClientOptions, CryptServerOptions, CryptSuite, XWingKeypair, XWingPublicKey,
    XWingSecretKey,
};
#[cfg(feature = "curve")]
pub use omq_proto::{CurveKeypair, CurvePublicKey, CurveSecretKey, CurveServerOptions};
#[cfg(feature = "dart")]
pub use omq_proto::{DartCongestion, DartEcn, DartOptions};
pub use omq_proto::{Identity, IpcPath, PeerAuthentication, PeerDiagnostics, PeerPublicKey};
pub use omq_proto::{PayloadBuffer, PayloadLengthError, PayloadPool};
pub use omq_proto::{SubscriptionAdmission, SubscriptionRequest};
/// Preallocate shared-memory storage in an ordinary `PayloadPool` (Linux).
#[cfg(target_os = "linux")]
pub use omq_shm::payload_pool as shm_payload_pool;
pub use transport::StdListener;
#[cfg(feature = "dart")]
pub use transport::dart::{DartCapabilities, DartStats};

// Sub-modules of omq_proto are re-exported under their original
// paths so downstream `use omq_tokio::endpoint::Host` style imports keep
// working.
pub use omq_proto::endpoint;
pub use omq_proto::error;
pub use omq_proto::flow;
pub use omq_proto::message;
pub use omq_proto::options;
pub use omq_proto::proto;

pub use context::{Context, ContextConfig, ContextCore};
pub use network_limit::{ByteRateLimit, NetworkRateLimits};
pub use proxy::{Proxy, ProxyExit};
pub use socket::{
    ConnectionStatus, DisconnectReason, IdentitySocket, MonitorEvent, MonitorRecvError,
    MonitorStream, MonitorTryRecvError, PeerCommandKind, PeerIdent, PeerInfo, PeerSubscriptions,
    ReceiveLane, ReceiveReceipt, Socket, SocketPools, UnshiftError,
};

#[cfg(not(target_has_atomic = "64"))]
compile_error!("omq-tokio requires target_has_atomic = \"64\"");

/// Helpers shared by unit tests.
#[cfg(test)]
mod test_util;

#[cfg(feature = "iroh")]
pub use omq_proto::{IrohAddress, IrohDiscovery, IrohDiscoveryMode, IrohOptions, IrohRelayMode};
