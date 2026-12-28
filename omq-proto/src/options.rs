//! Socket options: typed builder.
//!
//! Defaults differ from libzmq in a few places. Native OMQ linger defaults to
//! zero, while libzmq `ZMQ_LINGER` defaults to forever. Native OMQ
//! `send_hwm`/`recv_hwm` are message-count caps, not byte caps. Native OMQ
//! applies `send_hwm` per outbound pipe; it is not a single socket-wide byte
//! or message budget.
//! Setup defaults to 10 seconds in Rust and all bindings, compared with libzmq's
//! 30-second `ZMQ_HANDSHAKE_IVL`.

mod accept_filter;
mod buffers;
mod compression;
mod connection;
mod ip_allowlist;
#[cfg(feature = "iroh")]
mod iroh;
#[cfg(feature = "iroh")]
pub use iroh::{IrohDiscovery, IrohDiscoveryMode, IrohOptions, IrohRelayMode};
mod libzmq;
mod queue;
mod receive;
#[cfg(any(feature = "plain", feature = "curve"))]
mod security;
mod tcp;
#[cfg(any(feature = "dart", feature = "quic", feature = "ws"))]
mod transport;
mod validate;

use std::time::Duration;

use bytes::Bytes;

use crate::proto::mechanism::MechanismSetup;
use crate::subscription::{SubscriptionAdmission, SubscriptionRequest};

#[doc(hidden)]
pub use accept_filter::{AcceptFilter, AcceptedPeer};
pub use compression::CompressionOptions;
pub use connection::ReconnectPolicy;
pub use ip_allowlist::IpAllowlist;
#[doc(hidden)]
pub use libzmq::LibzmqOptions;
pub use queue::{OnMute, queue_capacity};
pub use receive::MessageRateLimit;
pub use tcp::KeepAlive;
#[cfg(feature = "quic")]
pub use transport::QuicOptions;
#[cfg(feature = "dart")]
pub use transport::{DartCongestion, DartEcn, DartOptions};
#[cfg(feature = "ws")]
pub use transport::{WsOptions, WssTls};

/// Default cap for byte-stream peers that are accepted but have not
/// completed the ZMTP handshake.
pub const DEFAULT_MAX_PENDING_HANDSHAKES: usize = 128;

/// Default deadline for one connection setup attempt, from DNS through READY.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default per-`FrameBuffer` arena threshold.
pub const DEFAULT_ARENA_THRESHOLD: usize = crate::frame_buffer::ARENA_THRESHOLD;

/// Default socket-wide cap for automatically allocated outbound SHM regions.
pub const DEFAULT_SHM_MAX_MEMORY: usize = 64 * 1024 * 1024;

/// Default PEER per-connection queue byte budget and single-message limit.
pub const DEFAULT_PEER_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Default limit on the parts of one received message.
pub const DEFAULT_MAX_MESSAGE_PARTS: usize = 1024;

/// Default limit on the prefixes or groups one peer may hold.
pub const DEFAULT_MAX_PEER_SUBSCRIPTIONS: usize = 65_536;

/// Default listen backlog of stream listeners.
pub const DEFAULT_BACKLOG: u32 = 1024;

/// Default per-socket monitor event queue capacity.
pub const DEFAULT_MONITOR_CAPACITY: usize = 256;

/// Largest message queue for one HWM. Every queue has a bound, so larger HWM
/// values behave as this limit.
pub const MAX_QUEUE_CAPACITY: usize = 1 << 20;

/// Policy for a new ROUTER connection claiming a live routing identity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RouterHandover {
    /// Keep the existing connection and reject the duplicate.
    Reject,
    /// Replace when principals match, including two unauthenticated peers.
    #[default]
    SamePrincipal,
    /// Replace the existing connection after normal authentication succeeds.
    Replace,
}

/// Per-socket configuration.
///
/// # Compatibility warnings
///
/// Native OMQ does not copy every libzmq socket default or HWM detail:
///
/// - `linger` defaults to zero. libzmq `ZMQ_LINGER` defaults to forever.
/// - `send_hwm` and `recv_hwm` count complete messages, not bytes.
/// - Native `send_hwm` is not an exact total queued-message cap. Connect-side
///   pre-ready pipes, per-peer pipes, fan-out lane rings, and transmit slots
///   are separate buffers.
/// - Native round-robin sends (`PUSH`, `DEALER`, `REQ`, `CLIENT`, `SCATTER`)
///   with a bound endpoint and no ready pipe mute like libzmq: blocking
///   `send()` waits and `try_send()` returns `Full`.
/// - The same socket types with a `connect()` endpoint allocate a pre-ready
///   pipe at `connect()` time. Sends may queue there before the peer reaches
///   READY. Native OMQ has no `ZMQ_IMMEDIATE` option to disable that queue.

// Keep `Options` flat. It is the public option set that users, bindings and
// omq-libzmq set field by field. Do not group fields into sub-structs, even
// though it exceeds the ~12-field guideline in AGENTS.md. `libzmq` is not part
// of that set.
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct Options {
    /// Scheduling profile for this socket.
    ///
    /// `None` selects the socket-type default: REQ and REP use the
    /// latency profile; all other socket types use the throughput profile.
    /// For ping-pong SERVER/CLIENT or ROUTER/DEALER workloads, set this
    /// explicitly on both endpoints.
    /// With the latency profile, a send can wait once 64 messages of a socket
    /// clone are queued for a connected peer, even if [`Self::send_hwm`] is
    /// higher. A REP, and a ROUTER without [`Self::router_mandatory`], drop what
    /// does not fit, so they queue up to `send_hwm`.
    /// On owned runtimes, IPC and SHM latency drivers briefly keep the reactor
    /// polling after traffic, consuming additional IO CPU. Blocking receives
    /// spin only when [`Self::recv_spin`] is enabled.
    pub workload_profile: Option<WorkloadProfile>,

    /// Send-side high-water mark as a message count.
    ///
    /// This is not a byte cap. One 16-byte message and one 16-MiB message
    /// each consume one HWM slot. Native OMQ applies this per outbound pipe:
    /// connect-side pre-ready pipes, materialized peer pipes, and fan-out lane
    /// rings each have their own HWM. Effective socket-wide queued capacity
    /// can therefore exceed this value when multiple pipes or transmit slots
    /// exist. `omq-libzmq` exposes this as `ZMQ_SNDHWM`.
    pub send_hwm: u32,

    /// Receive-side high-water mark as a message count.
    pub recv_hwm: u32,

    /// Native PEER queue capacity per sending handle and destination. Default 1024.
    /// Uses the smaller of this and [`Self::send_hwm`] (at least one), rounded
    /// up to a power of two. The shared per-connection `send_hwm` still applies.
    /// Must be positive and at most `1 << (usize::BITS - 2)`.
    pub peer_send_queue_capacity: usize,

    /// Native PEER maximum sending handles per destination. Default 64.
    /// Retired queues count until drained; sends wait for registration capacity.
    /// Must be positive and less than `usize::MAX`.
    pub peer_max_senders: usize,

    /// Native PEER maximum receive peers per socket. Default 128.
    /// A departed peer counts until its queue is drained. New peers are rejected
    /// while full; existing connections remain usable, and a peer that connects
    /// again keeps its place. Must be positive and less than `usize::MAX`.
    ///
    /// Also limits how many replaced connections deliver what their peers had
    /// sent, besides one per identity. Further connections of these peers wait.
    pub peer_max_peers: usize,

    /// Native PEER retained messages per sending peer. Default 8192.
    /// Includes a held message, and a claimed one while its connection lasts,
    /// independently of [`Self::recv_hwm`]. Must be positive. Like `recv_hwm`,
    /// it counts what earlier connections of the peer's identity left unread. A
    /// full budget pauses the receive path of the peer's connection.
    pub peer_recv_max_messages: usize,

    /// Native PEER outbound queue byte budget per connection, shared by clones.
    /// Counts payload bytes and one payload slot per part, excluding identity.
    /// `None` uses the larger of 16 MiB and [`Self::max_message_size`], but
    /// admits a message to a nonempty queue only within 1 MiB. An explicit
    /// nonzero budget is used exactly; oversized sends are rejected.
    /// Driver buffers and messages already dequeued for transmission are excluded.
    pub peer_send_max_bytes: Option<usize>,

    /// Native PEER receive queue byte budget per sending peer. Includes the same
    /// messages as [`Self::peer_recv_max_messages`]. Counts retained backing
    /// allocations and frame tables; small payloads share copy slabs and count
    /// their own length.
    /// `None` uses the larger of 16 MiB and [`Self::max_message_size`]. An
    /// explicit nonzero budget is used exactly; an oversized message closes
    /// that connection. Decoder storage and one pending message are excluded.
    /// This is independent of the single-message limit [`Self::max_message_size`].
    pub peer_recv_max_bytes: Option<usize>,

    /// Maximum busy-wait time before each park in native blocking receives.
    ///
    /// Defaults to zero for every socket type, independently of
    /// [`Self::workload_profile`]. Applies to single-message receives and the
    /// first message of a bulk receive, including timeout and cancelable calls.
    /// Timeouts and cancellation stop the spin early. Async and nonblocking
    /// receives do not spin.
    /// [`Duration::MAX`] polls continuously until delivery, close, cancellation,
    /// or timeout. This consumes an application CPU even while idle.
    ///
    /// Spinning can reduce wakeup latency when application and IO threads have
    /// separate CPU resources, but consumes CPU and can worsen latency when
    /// those threads compete for a CPU. For example, opt in with
    /// `Options::default().recv_spin(Duration::from_micros(50))`.
    pub recv_spin: Duration,

    /// Allow receive batching to relax cross-connection message ordering.
    ///
    /// Defaults to false. Currently applies to bulk receives on PULL, GATHER,
    /// SUB, and XSUB; single-message receives are unchanged. Bursts are bounded
    /// internally, but their size and scheduling are implementation details.
    /// Per-connection FIFO and multipart atomicity are preserved. This does
    /// not wait for additional messages to fill a batch.
    pub recv_batching: bool,

    /// Optional native byte-stream multipart frame-table cache. Shared across
    /// this socket's connections; payload bytes and in-flight messages are not
    /// bounded by this cache. Exhaustion allocates normally. Default: disabled.
    pub recv_message_pool: Option<crate::message::MessagePool>,

    /// Optional application-selected receive payload storage. Shared across
    /// connections; supplies destinations without copying decoded bodies.
    /// Inline parts skip checkout and exhaustion uses owned storage.
    /// Default: disabled. Frozen before the first bind/connect.
    pub recv_payload_pool: Option<crate::PayloadPool>,

    /// Per-connection receive token bucket. `None` disables it.
    ///
    /// The tokio byte-stream backend counts complete application messages
    /// after decoding. Exceeding the burst closes that peer connection. Inproc
    /// and UDP transports do not use this limit.
    pub recv_rate_limit: Option<MessageRateLimit>,

    /// Aggregate receive token bucket per remote IP. `None` disables it.
    ///
    /// Buckets are shared by every TCP/WS connection owned by this socket,
    /// including connections on different endpoints. IPC, inproc, and UDP
    /// peers have no remote TCP/WS IP and are not charged against this limit.
    pub recv_ip_rate_limit: Option<MessageRateLimit>,

    /// Time to wait on close for the send queue to drain.
    ///
    /// Native OMQ defaults to `Some(Duration::ZERO)`: close/drop discard
    /// unsent queued messages immediately. This intentionally differs from
    /// libzmq, where `ZMQ_LINGER` defaults to `-1` (forever). `omq-libzmq`
    /// maps its C default back to forever for compatibility.
    ///
    /// `None` waits until everything is written, for ever if need be, and then
    /// up to 10 seconds for a peer to read it. `Some(Duration::ZERO)` drops
    /// immediately.
    /// Finite non-zero values keep bind/connect endpoints alive until queued
    /// sends drain or the deadline expires.
    pub linger: Option<Duration>,

    /// Identity used for ROUTER / DEALER / SERVER / PEER routing. Empty = auto.
    pub identity: Bytes,

    /// Reconnection policy after a lost connection. A peer's fatal handshake
    /// ERROR stops automatic retries regardless of this policy.
    pub reconnect: ReconnectPolicy,

    /// ZMTP PING interval. `None` = heartbeats disabled.
    pub heartbeat_interval: Option<Duration>,

    /// TTL announced in PING (peer's how-long-to-wait hint). `None` = omit.
    /// A received TTL closes a silent connection: after its PING, and while
    /// a local PING waits behind unsent output.
    pub heartbeat_ttl: Option<Duration>,

    /// Close the connection if no traffic received within this window.
    /// Defaults to three `heartbeat_interval`s when unset.
    pub heartbeat_timeout: Option<Duration>,

    /// Max time for one connection setup attempt. Default 10 seconds. One
    /// deadline covers DNS, dialing, TLS/HTTP when applicable, and ZMTP
    /// authentication through READY. Reconnect attempts each get a fresh budget.
    ///
    /// Encrypted mechanisms and WS/WSS require a finite timeout. QUIC and Iroh use
    /// the default when unset. Longer values
    /// give slow peers more time to finish authentication, but also let malicious
    /// peers hold pending-handshake slots longer.
    pub handshake_timeout: Option<Duration>,

    /// Maximum pending byte-stream handshakes per socket, counted separately
    /// for inbound peers (accepted TCP/IPC connections, WS/WSS before
    /// TLS/HTTP) and outbound attempts, so inbound load cannot stall
    /// reconnects. One remote host (an IPv4 address or IPv6 /64, loopback
    /// exempt) may hold at most an eighth of the inbound slots.
    /// The tokio backend reserves admission before spawning a peer driver,
    /// including before DNS for named outbound connections. WS/WSS also
    /// allows at most 32 pending peers per listener. Named bind/connect API
    /// operations have a separate 128-job cap while awaiting DNS/admission.
    ///
    /// Lower values reduce memory/task pressure from unauthenticated peers,
    /// but can reject legitimate connection bursts while the cap is full.
    /// Higher values admit larger bursts, at the cost of more pre-auth
    /// resource use. Completed handshakes leave this pool immediately, except
    /// those that wait because of [`Self::peer_max_peers`]; timed out or failed
    /// handshakes release their slot when the peer is closed.
    pub max_pending_handshakes: usize,

    /// Remote IP addresses that bound endpoints admit. `None` (the default)
    /// admits every peer; an empty list admits none.
    ///
    /// TCP (including STREAM and compressed TCP), WS/WSS, QUIC, and DART
    /// listeners check the kernel-reported source address once per
    /// connection, before carrier setup, the ZMTP greeting, or a
    /// pending-handshake slot. UDP DISH drops datagrams from other
    /// addresses. Outbound connects, IPC, SHM, and inproc are unaffected.
    /// Iroh cannot apply the list, so an Iroh bind with one set requires an
    /// Iroh authenticator.
    pub ip_allowlist: Option<IpAllowlist>,

    /// Admission of libzmq's `ZMQ_TCP_ACCEPT_FILTER` and `ZMQ_IPC_FILTER_*`,
    /// for omq-libzmq. WS peers and UDP datagrams pass, as in libzmq.
    #[doc(hidden)]
    pub accept_filter: Option<AcceptFilter>,

    /// Network interface for TCP, WS and UDP sockets: libzmq's
    /// `ZMQ_BINDTODEVICE`, for omq-libzmq. Linux only.
    #[doc(hidden)]
    pub bind_device: Option<Bytes>,

    /// Reject incoming messages larger than this. Accounting includes payload
    /// bytes plus one internal payload slot per part. `None` = no limit,
    /// except native PEER sockets which default to 16 MiB.
    /// For compression transports this is the decoded size. Framing has a
    /// separate finite allowance for codec overhead and dictionary setup;
    /// command limits and dictionary protocol ceilings remain independent.
    /// Count HWM and assembly limits do not bound aggregate retained bytes;
    /// there is no separate WS message-size default or socket byte ledger.
    /// On `tcp://` and `ipc://` without a limit, a body over 8 MiB grows as it
    /// arrives, so a declared size alone cannot reserve memory. With a limit,
    /// each accepted body is allocated once at its declared size.
    pub max_message_size: Option<usize>,

    /// Reject incoming messages with more parts than this. Defaults to 1024.
    /// `None` = no limit. An empty part costs a peer two wire bytes and holds
    /// one payload slot here, so this bounds that overhead per message.
    /// Applies to ZMTP framing and compression arenas on every wire
    /// transport. WebSocket connections never accept more than 65,536
    /// parts; SHM multipart records keep their own cap of 256. Inproc
    /// peers are not limited. Must not be `Some(0)`.
    pub max_message_parts: Option<usize>,

    /// Maximum automatic outbound SHM mapping bytes across this socket's peers
    /// and fan-out lanes, including headers and alignment padding. Defaults to 64 MiB.
    /// `None` disables this cap; `Some(0)` uses the shared carrier for ordinary
    /// bodies without allocating automatic SHM payload storage.
    ///
    /// Unavailable storage uses carrier delivery rather than failing or waiting
    /// forever for a body larger than the cap. Explicit producer pools, imported
    /// mappings, completion/carrier tables, and ordinary heap queues are excluded.
    /// Retained owners and leases keep their automatic region bytes charged.
    /// Ignored by other transports.
    pub shm_max_memory: Option<usize>,

    /// Conflate: keep only the latest message, for peers that want the
    /// current value rather than every one. See
    /// [`supports_conflate`](crate::routing::supports_conflate) for the socket
    /// types; building another one with it panics.
    ///
    /// On the sending side, one message per peer waits in the socket, and the
    /// next one replaces it. PUB, XPUB, and RADIO replace it only by a message
    /// that matches the peer's subscriptions or groups. As with
    /// `ZMQ_CONFLATE`, topics are not kept apart: a peer subscribed to two
    /// topics can miss the latest message of one of them. Messages that the
    /// connection has already taken still arrive before the latest one. A slow
    /// peer never makes a send wait or fail, so `send_hwm`, `on_mute`, and
    /// `xpub_nodrop` have no effect for it.
    ///
    /// Over `udp://` and `dart://`, a RADIO does not know the groups of a DISH,
    /// so it keeps the latest message of each group, for up to 1000 groups per
    /// peer. Beyond that, the oldest of them is dropped.
    ///
    /// On the receiving side, the latest message of each peer waits in the
    /// socket. Receives return one per call, and the peers take turns, so a
    /// busy one does not hide the others. The message of a peer that has left
    /// still arrives. An endpoint that the socket connects to stays the same
    /// peer when it reconnects: its next message replaces the unread one. A
    /// UDP DISH tells senders apart by address and port, and keeps the messages
    /// of at most 1024 of them, without those that wait the longest.
    pub conflate: bool,

    /// ROUTER: fail `send` with `Error::Unroutable` for unknown identities.
    /// Full destination queues apply send backpressure; `try_send` returns
    /// `TrySendError::Full`. With this disabled, unknown destinations and
    /// full destination queues silently drop complete messages.
    pub router_mandatory: bool,

    /// REQ, DEALER, ROUTER: send an empty message when a connection becomes ready.
    pub probe_router: bool,
    /// Duplicate identity admission. Native OMQ defaults to `SamePrincipal`.
    pub router_handover: RouterHandover,

    /// Behavior when the socket's send HWM is reached.
    ///
    /// Fan-out sockets (`PUB`, `XPUB`, `RADIO`) are always lossy on mute:
    /// this setting is ignored and they drop newest unless `xpub_nodrop`
    /// is set.
    ///
    /// Native bound no-peer round-robin sends mute immediately. Connected
    /// no-peer round-robin sends queue into their connect-side pre-ready pipe
    /// until that pipe reaches `send_hwm`, then this policy applies.
    pub on_mute: OnMute,

    /// TCP keepalive policy. Applied to every accepted / dialed TCP
    /// stream after connect. Ignored on non-TCP transports
    /// (`inproc://`, `ipc://`, `udp://`).
    pub tcp_keepalive: KeepAlive,

    /// `TCP_USER_TIMEOUT` for TCP streams on Linux and Android: how long sent
    /// data may stay unacknowledged, or queued data unsent, before the kernel
    /// drops the connection. Off by default.
    ///
    /// Heartbeats cannot time out a peer while our own writes are stalled,
    /// so without this a dead host behind a full send buffer is dropped only
    /// at the kernel retry limit (about 15 minutes). This timeout also drops
    /// a live peer that stops reading for this long, losing the data in the
    /// kernel send buffer. The connection then reconnects like any other
    /// peer loss. `None` or zero keeps the system default. Ignored on other
    /// platforms and non-TCP transports. libzmq: `ZMQ_TCP_MAXRT`.
    pub tcp_user_timeout: Option<Duration>,

    /// `SO_RCVBUF` size in bytes. Applied to every TCP/IPC stream, for TCP
    /// before its handshake. `None` leaves the OS default. Larger values
    /// reduce the number of kernel-to-userspace round-trips for large
    /// messages.
    ///
    /// QUIC applies it to UDP sockets, which carry many connections: a
    /// listener's socket at bind, and the connector socket each IO thread
    /// shares, which keeps the largest size its connections requested.
    /// Loopback or LAN bursts from many QUIC peers can overflow the OS
    /// default and cause packet loss.
    ///
    /// Best effort: Linux caps the size at `net.core.rmem_max`; macOS and
    /// BSDs reject sizes above `kern.ipc.maxsockbuf` and keep the old size.
    pub recv_buffer_size: Option<usize>,

    /// `SO_SNDBUF` size in bytes. Applied to every TCP/IPC stream and to QUIC
    /// UDP sockets, like `recv_buffer_size`.
    /// `None` leaves the OS default. Linux caps the size at
    /// `net.core.wmem_max`.
    pub send_buffer_size: Option<usize>,

    /// Listen backlog of TCP, WebSocket and IPC listeners: connections
    /// the OS queues before OMQ accepts them. The OS caps it, at
    /// `net.core.somaxconn` on Linux.
    pub backlog: u32,

    /// Active security mechanism. Defaults to `Null` (no encryption).
    pub mechanism: MechanismSetup,

    /// Outbound compression dictionary. Used by compression transports;
    /// ignored on plain transports. The dict is shipped to the peer once per
    /// connection; subsequent parts are compressed against it.
    /// Must be 1..=8192 bytes.
    pub compression_dict: Option<Bytes>,

    /// Auto-trained dictionaries. Defaults to off.
    /// When no `compression_dict` is configured on a compression
    /// connection, the encoder feeds outbound message parts to a
    /// dict trainer until it saturates, then trains a dict (capacity controlled by
    /// `compression_dict_capacity`, default 2 KiB) and ships it.
    /// After that the per-part compression threshold drops from
    /// 512 B to 64 B and small messages ride the dict.
    /// Setting `compression_dict` overrides: auto-train is silently
    /// disabled when a static dict is supplied.
    /// Default: `false`. Enable for workloads with small structured
    /// records (JSON, protobuf) where dictionary compression can
    /// achieve 8-24x compression ratios on sub-1 KiB messages.
    /// A trained dict holds byte strings copied from its samples. Fan-out
    /// sockets train one dict for all peers with the same codec settings,
    /// so a peer can receive a dict built from messages that only other
    /// peers were sent.
    pub compression_auto_train: bool,

    /// Minimum part size (bytes) before compression is attempted, or aggregate
    /// frame bytes for a compression arena. Smaller compression units are sent raw.
    /// `None` uses defaults that depend on the codec and dictionary presence.
    pub compression_threshold: Option<usize>,

    /// Fixed compression level for `zstd+tcp://`. `None` adapts the level
    /// within `compression_level_range`. Supported zrip levels are -7..=4;
    /// level 0 maps to zrip's library default (currently level 1). Ignored by
    /// `lz4+tcp://`.
    pub compression_level: Option<i32>,

    /// Adaptive level range for `zstd+tcp://` when `compression_level` is
    /// unset. `None` adapts within -7..=4. Each connection raises the level
    /// while the transport limits throughput or input is idle, and lowers it
    /// while compression limits throughput. Ignored by `lz4+tcp://`.
    pub compression_level_range: Option<(i32, i32)>,

    /// Auto-train dict capacity in bytes. Controls the maximum size of
    /// the dictionary produced by auto-training. Default: 2048.
    /// Ignored when `compression_dict` is set.
    pub compression_dict_capacity: Option<usize>,

    /// Maximum dictionary size (bytes) accepted from an `lz4+tcp://` peer.
    /// Dicts larger than this are rejected. Default: 8192. `zstd+tcp://`
    /// always accepts dicts up to 8192 bytes, as its RFC requires.
    pub max_recv_dict_size: Option<usize>,

    /// Minimum message size (bytes) before compression is offloaded to
    /// a background thread (tokio backend only). Smaller messages, and
    /// the last large message of a batch, are compressed inline on the
    /// driver task. `None` disables offloading entirely. Default:
    /// `Some(8192)`.
    pub compression_offload_threshold: Option<usize>,

    /// Switch the recv path to a sized one-shot read for any inbound
    /// frame whose wire payload is at least this many bytes.
    ///
    /// On `omq-tokio` this threshold triggers a fast path that reads
    /// large payloads into a single pre-sized buffer instead of
    /// accumulating fixed-size reads through the codec. Medium-large
    /// payloads may use bounded pooled buffers; larger payloads use
    /// one-shot owned buffers. Explicit receive pools also supply destinations
    /// for incomplete smaller bodies when this path is enabled.
    pub large_message_threshold: Option<usize>,

    /// Payload size at which the encoder switches from contiguous arena
    /// copies to zero-copy gather-write. Messages smaller than this are
    /// appended into a shared arena buffer (one iovec per batch); larger
    /// messages produce per-frame iovecs referencing the original `Bytes`
    /// payload.
    ///
    /// `None` uses the default (`ARENA_THRESHOLD`, 4 KiB). Raise this
    /// when payloads are owned by an external runtime (e.g. Python
    /// refcounted objects) where the gather path's per-chunk refcount
    /// traffic is more expensive than a flat memcpy.
    pub arena_threshold: Option<usize>,

    /// Encoded bytes a per-peer transmit slot queues before the peer is
    /// full. `None` uses the default (512 KiB), or no byte cap for fan-out
    /// that drops. Larger values allow more batching at the cost of memory
    /// per peer.
    pub transmit_slot_cap: Option<usize>,

    /// `XPUB_NODROP`: when true, PUB/XPUB `try_send` returns `Full`
    /// instead of silently dropping the message when any subscriber's
    /// transmit slot is at capacity.
    pub xpub_nodrop: bool,

    /// `XPUB_VERBOSE`: XPUB reports every SUBSCRIBE. By default it reports
    /// only the first subscription to a prefix among its peers.
    pub xpub_verbose: bool,

    /// `XPUB_VERBOSER`: XPUB reports every SUBSCRIBE and CANCEL, and each
    /// prefix a lost peer held. By default it reports a cancel only once
    /// no peer holds the prefix.
    pub xpub_verboser: bool,

    /// Stop reconnecting on `ECONNREFUSED` (`ZMQ_RECONNECT_STOP`).
    pub reconnect_stop_conn_refused: bool,
    /// Stop reconnecting if transport or ZMTP setup fails before READY.
    pub reconnect_stop_handshake_failed: bool,
    /// Wait this long, then reconnect, after a peer refused the handshake
    /// with an ERROR. By default a refusal stops the reconnects: the peer
    /// would decide the same again. No effect with
    /// [`ReconnectPolicy::Disabled`]. Default `None`.
    pub reconnect_after_refusal: Option<Duration>,

    /// Monitor event queue capacity, shared by all monitors of this socket.
    /// Default 256. A monitor that falls further behind observes `Lagged`
    /// and resumes at the oldest retained event. Slots are allocated on the
    /// first `monitor()` call and keep their last event alive until
    /// overwritten. Must be in `1..=MAX_QUEUE_CAPACITY`.
    pub monitor_capacity: usize,

    /// PUB/XPUB: admission callback for each SUBSCRIBE from a peer. `None`
    /// admits every subscription. Ignored by other socket types.
    /// See [`SubscriptionAdmission`] for what a rejection skips.
    pub subscription_admission: Option<SubscriptionAdmission>,

    /// PUB/XPUB/RADIO: most distinct prefixes or groups one peer may hold.
    /// Defaults to 65,536. `None` = no limit. Their bytes are bounded too,
    /// at 64 per permitted entry on average. A SUBSCRIBE or JOIN over the
    /// limit is not registered and the peer is not told; monitors see
    /// `SubscribeRejected` or `JoinRejected`. A prefix or group the peer
    /// already holds is always accepted.
    pub max_peer_subscriptions: Option<usize>,

    /// TLS configuration for `wss://` endpoints. Ignored for non-WSS
    /// transports. Requires the `ws` feature.
    #[cfg(feature = "ws")]
    pub wss_tls: WssTls,

    /// Browser-origin policy for WS/WSS listeners. Requires the `ws` feature.
    #[cfg(feature = "ws")]
    pub ws: WsOptions,

    /// TLS and transport settings for `quic://` endpoints. Requires the
    /// `quic` feature.
    #[cfg(feature = "quic")]
    pub quic: QuicOptions,

    /// Iroh identity, discovery and relay settings, captured per endpoint.
    #[cfg(feature = "iroh")]
    pub iroh: IrohOptions,

    /// Bounded datagram transport settings. Requires the `dart` feature.
    #[cfg(feature = "dart")]
    pub dart: DartOptions,

    #[doc(hidden)]
    pub libzmq: LibzmqOptions,
}

/// Backward-compatible alias. [`MechanismSetup`] is the canonical type.
pub type MechanismConfig = MechanismSetup;

impl Default for Options {
    #[expect(clippy::too_many_lines, reason = "one line per flat Options field")]
    fn default() -> Self {
        Self {
            workload_profile: None,
            send_hwm: 1000,
            recv_hwm: 1000,
            peer_send_queue_capacity: 1024,
            peer_max_senders: 64,
            peer_max_peers: 128,
            peer_recv_max_messages: 8192,
            peer_send_max_bytes: None,
            peer_recv_max_bytes: None,
            recv_spin: Duration::ZERO,
            recv_batching: false,
            recv_message_pool: None,
            recv_payload_pool: None,
            recv_rate_limit: None,
            recv_ip_rate_limit: None,
            linger: Some(Duration::ZERO),
            identity: Bytes::new(),
            reconnect: ReconnectPolicy::default(),
            heartbeat_interval: None,
            heartbeat_ttl: None,
            heartbeat_timeout: None,
            handshake_timeout: Some(DEFAULT_HANDSHAKE_TIMEOUT),
            max_pending_handshakes: DEFAULT_MAX_PENDING_HANDSHAKES,
            ip_allowlist: None,
            accept_filter: None,
            bind_device: None,
            max_message_size: None,
            max_message_parts: Some(DEFAULT_MAX_MESSAGE_PARTS),
            shm_max_memory: Some(DEFAULT_SHM_MAX_MEMORY),
            conflate: false,
            router_mandatory: false,
            probe_router: false,
            router_handover: RouterHandover::default(),
            on_mute: OnMute::Block,
            tcp_keepalive: KeepAlive::default(),
            tcp_user_timeout: None,
            recv_buffer_size: None,
            send_buffer_size: None,
            backlog: DEFAULT_BACKLOG,
            mechanism: MechanismSetup::Null,
            compression_dict: None,
            compression_auto_train: false,
            compression_threshold: None,
            compression_level: None,
            compression_level_range: None,
            compression_dict_capacity: None,
            max_recv_dict_size: None,
            compression_offload_threshold: Some(8192),
            large_message_threshold: Some(128 * 1024),
            arena_threshold: None,
            transmit_slot_cap: None,
            xpub_nodrop: false,
            xpub_verbose: false,
            xpub_verboser: false,
            reconnect_stop_conn_refused: false,
            reconnect_stop_handshake_failed: false,
            reconnect_after_refusal: None,
            monitor_capacity: DEFAULT_MONITOR_CAPACITY,
            subscription_admission: None,
            max_peer_subscriptions: Some(DEFAULT_MAX_PEER_SUBSCRIPTIONS),
            #[cfg(feature = "quic")]
            quic: QuicOptions::default(),
            #[cfg(feature = "iroh")]
            iroh: IrohOptions::default(),
            #[cfg(feature = "dart")]
            dart: DartOptions::default(),
            #[cfg(feature = "ws")]
            wss_tls: WssTls::default(),
            #[cfg(feature = "ws")]
            ws: WsOptions::default(),
            libzmq: LibzmqOptions::default(),
        }
    }
}

impl Options {
    /// Create options with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Select the scheduling profile used by this socket's I/O driver.
    #[must_use]
    pub fn workload_profile(mut self, profile: WorkloadProfile) -> Self {
        self.workload_profile = Some(profile);
        self
    }

    #[must_use]
    /// Require ROUTER sends to target a known peer.
    pub fn router_mandatory(mut self, m: bool) -> Self {
        self.router_mandatory = m;
        self
    }

    /// Report every SUBSCRIBE on XPUB. See [`Self::xpub_verbose`].
    #[must_use]
    pub fn xpub_verbose(mut self, verbose: bool) -> Self {
        self.xpub_verbose = verbose;
        self
    }

    /// Report every SUBSCRIBE and CANCEL on XPUB. See
    /// [`Self::xpub_verboser`].
    #[must_use]
    pub fn xpub_verboser(mut self, verboser: bool) -> Self {
        self.xpub_verboser = verboser;
        self
    }

    /// Set the monitor event queue capacity. See [`Self::monitor_capacity`].
    #[must_use]
    pub fn monitor_capacity(mut self, events: usize) -> Self {
        self.monitor_capacity = events;
        self
    }

    /// Set the most prefixes or groups one peer may hold. `None` removes
    /// the limit. See [`Self::max_peer_subscriptions`].
    #[must_use]
    pub fn max_peer_subscriptions(mut self, entries: Option<usize>) -> Self {
        self.max_peer_subscriptions = entries;
        self
    }

    /// Admit or reject each SUBSCRIBE a PUB/XPUB socket receives.
    /// See [`Self::subscription_admission`].
    #[must_use]
    pub fn subscription_admission<F>(mut self, f: F) -> Self
    where
        F: Fn(&SubscriptionRequest<'_>) -> bool + Send + Sync + 'static,
    {
        self.subscription_admission = Some(SubscriptionAdmission::new(f));
        self
    }
}

/// Scheduling tradeoff for a socket's I/O driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkloadProfile {
    /// Prefer batching and throughput.
    Throughput,
    /// Prefer promptly handing messages to the application.
    Latency,
}

impl From<Bytes> for Options {
    /// Convenience: build options with a given identity, defaults for the rest.
    fn from(identity: Bytes) -> Self {
        Self::default().identity(identity)
    }
}

#[cfg(test)]
mod tests;
