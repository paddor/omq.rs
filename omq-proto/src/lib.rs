//! Sans-I/O core for omq.
//!
//! ZMTP codec, message + payload types, frame parsing, mechanism
//! handshakes (NULL / PLAIN / CURVE / CRYPT), compression transforms
//! (lz4), endpoint parsing, options, and the prefix-
//! subscription matcher. None of this depends on a runtime.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

// The `loom` feature takes effect only together with `--cfg loom` and `dart`.
#[cfg(all(
    feature = "loom",
    not(all(loom, feature = "dart")),
    target_pointer_width = "64"
))]
use loom as _;

pub mod backoff;
pub mod copy_stats;
#[cfg(feature = "dart")]
pub mod dart;
pub mod endpoint;
pub mod error;
pub mod fan_out_frame;
pub mod flow;
/// Encoded frame queue with arena storage and external payload entries.
pub mod frame_buffer;
pub mod handle_frame;
pub mod identity;
pub mod inproc;
pub mod message;
pub mod monitor;
pub mod options;
pub mod payload_pool;
#[doc(hidden)]
pub mod peer_text;
pub mod proto;
pub mod routing;
/// Runtime-independent async socket interface.
pub mod socket_api;
pub mod socket_ref;
pub mod subscription;
pub mod type_state;

pub use endpoint::IpcPath;
#[cfg(feature = "iroh")]
pub use endpoint::IrohAddress;
pub use endpoint::{Endpoint, EndpointRole, EndpointSpec};
pub use error::{Error, HandshakeRefusal, Result, TrySendError};
pub use identity::{Identity, PeerAuthentication, PeerDiagnostics, PeerPublicKey};
pub use message::{
    Frame, FrameFlags, IntoPayloads, Message, MessageIter, MessagePool, PartCountError, Payload,
    PayloadMut, generated_identity, is_generated_identity,
};
pub use monitor::{
    ConnectionStatus, DisconnectReason, MonitorEvent, MonitorFailure, MonitorRecvError,
    MonitorTryRecvError, PeerCommandKind, PeerIdent, PeerInfo, PeerSubscriptions,
};
#[cfg(feature = "quic")]
pub use options::QuicOptions;
pub use options::{
    CompressionOptions, IpAllowlist, KeepAlive, MechanismConfig, MessageRateLimit, OnMute, Options,
    ReconnectPolicy, RouterHandover, WorkloadProfile,
};
#[cfg(feature = "dart")]
pub use options::{DartCongestion, DartEcn, DartOptions};
#[cfg(feature = "iroh")]
pub use options::{IrohDiscovery, IrohDiscoveryMode, IrohOptions, IrohRelayMode};
pub use payload_pool::{PayloadBuffer, PayloadLengthError, PayloadPool};
pub use proto::mechanism::MechanismSetup;
pub use proto::mechanism::{
    AuthenticationRequest, AuthenticationResult, AuthenticationStatus, Authenticator,
    MechanismPeerInfo,
};
#[cfg(feature = "crypt")]
pub use proto::mechanism::{
    CryptClientOptions, CryptServerOptions, CryptSuite, XWingKeypair, XWingPublicKey,
    XWingSecretKey,
};
#[cfg(feature = "curve")]
pub use proto::mechanism::{CurveKeypair, CurvePublicKey, CurveSecretKey, CurveServerOptions};
pub use proto::transform::CompressionKind;
pub use proto::{SocketType, is_compatible};
pub use subscription::{SubscriptionAdmission, SubscriptionRequest};
