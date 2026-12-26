//! Socket: the public handle and its backing actor.
//!
//! The [`Socket`] handle is `Clone + Send + Sync` and wraps an `Arc<Inner>`.
//! All mutation lives in a single driver task that owns per-socket state
//! (listeners, connected peers, recv queue, options). The handle talks to
//! the driver via an MPSC command inbox + an MPMC recv channel; no shared
//! mutexes on the hot path.

pub(crate) mod actor;
pub(crate) mod direct_writer;
pub(crate) mod dispatch;
pub(crate) mod fanin;
pub mod handle;
pub mod identity;
pub(crate) mod late_options;
pub mod monitor;
pub(crate) mod peer_recv;
pub(crate) mod pools;
pub(crate) mod recv;
mod recv_budget;
mod recv_stream;
mod send_budget;
mod send_sink;
pub(crate) mod udp;

pub use handle::Socket;
pub use identity::IdentitySocket;
pub use monitor::{
    ConnectionStatus, DisconnectReason, MonitorEvent, MonitorRecvError, MonitorStream,
    MonitorTryRecvError, PeerCommandKind, PeerIdent, PeerInfo, PeerSubscriptions,
};
pub use peer_recv::{ReceiveLane, ReceiveReceipt, UnshiftError};
pub use pools::SocketPools;

pub(crate) fn deadline_after(timeout: std::time::Duration) -> Option<std::time::Instant> {
    std::time::Instant::now().checked_add(timeout)
}

/// Workload profile after socket-type defaults: REQ and REP default to
/// latency, every other type to throughput.
pub(crate) fn effective_workload(
    socket_type: omq_proto::SocketType,
    options: &omq_proto::Options,
) -> omq_proto::WorkloadProfile {
    use omq_proto::{SocketType, WorkloadProfile};
    options.workload_profile.unwrap_or(match socket_type {
        SocketType::Req | SocketType::Rep => WorkloadProfile::Latency,
        _ => WorkloadProfile::Throughput,
    })
}

/// Latency workload on a mechanism without a frame transform.
pub(crate) fn latency_profile(
    socket_type: omq_proto::SocketType,
    options: &omq_proto::Options,
) -> bool {
    effective_workload(socket_type, options) == omq_proto::WorkloadProfile::Latency
        && !options.mechanism.has_frame_transform()
}
