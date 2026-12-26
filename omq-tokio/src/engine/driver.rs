//! Per-connection driver: one tokio task per live peer connection.
//!
//! Queue-space and event-mailbox waits remain under the main select alongside
//! local control, reverse writes, cancellation, and deadlines. Large payload
//! reads retain their destination but read at most 64 KiB per selected operation.
//! Control drains stop at 64 commands or 64 KiB and poll writes before another
//! turn; receive backpressure suspends heartbeat silence accounting.
//!
//! Drain carries the socket's original linger deadline through accepted batches,
//! offloads, arenas, slots, partial writes, WS CLOSE 1000, and writer/TLS shutdown.
//! A missing CLOSE reply cannot restart that clock. Unlimited linger may wait
//! indefinitely; peer-initiated WS close gets a ten-second reply-flush ceiling,
//! tightened by a later socket close. Transport completion does not acknowledge
//! remote application delivery.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use omq_proto::MessageRateLimit;
use omq_proto::message::Message;
use omq_proto::proto::transform::{MessageDecoder, MessageEncoder};
use omq_proto::proto::{Command, Connection, Event};

use super::actor_output::PeerOutput;
use super::compression_pool::CompressionPool;
use super::connection_messages::ConnectionMessages;
use super::peer_completion::CompletionProgress;
use super::rate_limit::SharedIpRateLimiter;
use super::send_pipe::{SendPipeLease, SendPipeProducerHandle};
use super::transmit_slot::PeerTransmitSlot;

mod builder;
mod control;
mod outbound;
mod output;
mod read;
mod receive;
mod run;
mod shm;
mod stream;
mod write;

pub(crate) use builder::ActorLink;
pub(crate) use control::{PEER_CLOSE_TIMEOUT, heartbeat_timeout, sleep_until_opt, ttl_deciseconds};
pub(crate) use read::RecvBufPool;
pub(crate) use receive::ReceiveProfile;
pub use stream::{ChunkWrite, DriverStream, DriverWrite};
pub(crate) use write::check_written;

pub use super::recv_sink::{
    AuthenticatedRecvItem, AuthenticatedRecvSink, PeerRings, RecvSink, RecvSinkConfig, RepRecvSink,
    ServerRecvSink, YringSink,
};

const OUTBOUND_BATCH_TIME: Duration = Duration::from_millis(1);
const BATCH_TIME_CHECK_MSGS: usize = 32;
const IPC_LATENCY_POLL_WINDOW: Duration = Duration::from_micros(50);

/// Time a driver keeps its IO thread with output ready before it pauses
/// output for one turn. Timers and input get polled then, and tasks sharing
/// its IO thread, such as other drivers and Quinn's connection drivers, run.
const WRITE_PAUSE_TIME: Duration = Duration::from_millis(1);

/// Output between two reads of the pause clock.
const PAUSE_CHECK_BYTES: usize = 64 * 1024;

/// Driver-level timing configuration: handshake deadline, heartbeat
/// cadence, idle-close timeout.
#[derive(Debug, Clone, Copy, Default)]
pub struct PeerDriverConfig {
    /// Send one empty routing probe after handshake admission, before application data.
    pub probe_router: bool,
    /// Close the connection if the ZMTP handshake doesn't finish within
    /// this window. `None` = no deadline.
    pub handshake_timeout: Option<Duration>,
    /// PING cadence. `None` disables heartbeat.
    pub heartbeat_interval: Option<Duration>,
    /// Close the connection if nothing has been received for this long.
    /// Defaults to `heartbeat_interval` when unset and heartbeat is on.
    pub heartbeat_timeout: Option<Duration>,
    /// `TTL` field of outgoing PING (peer-hint for when to assume dead).
    pub heartbeat_ttl: Option<Duration>,
    /// Recv frames whose payload exceeds this threshold directly into
    /// an owned buffer, bypassing the fixed
    /// `read_buf` -> `Connection` buffering path. `0` disables.
    pub large_message_threshold: usize,
    /// Hard per-connection receive message rate limit.
    pub recv_rate_limit: Option<MessageRateLimit>,
}

/// Commands accepted by a running [`ConnectionDriver`].
#[derive(Debug)]
pub enum PeerDriverCommand {
    /// Allow application messages to flow after the socket actor has accepted
    /// this peer as ready.
    ActivateDataPlane,
    /// Install a socket-selected receive sink before activating application
    /// traffic. Used for PEER receive queues after handshake.
    /// Boxed: it is sent once per peer and would set the size of every slot.
    ActivateWithRecvSink(Box<RecvSink>),
    /// Queue a ZMTP command for send (SUBSCRIBE, CANCEL, JOIN, LEAVE, ...).
    SendCommand(Command),
    /// Inproc: send a settle mark behind the queued commands. For other
    /// drivers: the socket is closed now.
    Settle(u64),
    /// Finish accepted output before shutting down the transport. The deadline
    /// belongs to the socket close operation and must not restart per stage.
    DrainAndClose {
        /// Absolute linger deadline; `None` waits indefinitely.
        deadline: Option<Instant>,
    },
    /// Stop immediately, including any staged output.
    Close,
}

/// Data-plane work accepted by a running [`ConnectionDriver`].
#[derive(Debug)]
pub enum PeerDriverData {
    /// Queue an application message for send.
    SendMessage(Message),
    /// Pre-encoded wire bytes. Pushed directly into the transmit buffer,
    /// skipping per-message encoding for callers that already have shared
    /// wire chunks.
    SendEncoded(std::sync::Arc<smallvec::SmallVec<[bytes::Bytes; 4]>>),
}

/// Handle returned to callers after spawning a driver. `inbox` delivers
/// commands into the driver; `cancel` requests early teardown.
#[derive(Debug, Clone)]
pub struct PeerDriverHandle {
    /// Control-plane commands. Never carries application data.
    pub inbox: mpsc::Sender<PeerDriverCommand>,
    /// Fallback data plane for peers without a send pipe or transmit slot.
    pub data_inbox: mpsc::Sender<PeerDriverData>,
    /// Request immediate driver teardown.
    pub cancel: CancellationToken,
    pub(crate) routes: DirectRoutes,
}

#[derive(Debug, Clone)]
pub(crate) struct ActorPeerDriverHandle {
    /// Control-plane commands. Never carries application data.
    pub inbox: super::control_inbox::Sender,
    /// Fallback data plane for peers without a send pipe or transmit slot.
    pub data_inbox: super::data_inbox::Sender,
    pub cancel: CancellationToken,
    pub(crate) routes: DirectRoutes,
}

/// Send routes that bypass the driver's `data_inbox`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DirectRoutes {
    pub(crate) transmit_slot: Option<Arc<PeerTransmitSlot>>,
    pub(crate) direct_tcp_writer: Option<Arc<crate::socket::direct_writer::DirectTcpWriter>>,
    pub(crate) send_pipe: Option<SendPipeProducerHandle>,
    /// Direct route into an inproc peer's receive queue.
    pub(crate) inproc: Option<crate::transport::inproc::InprocSender>,
}

impl ActorPeerDriverHandle {
    /// A handle with no direct route: data goes through `data_inbox`.
    pub(crate) fn new(
        inbox: super::control_inbox::Sender,
        data_inbox: super::data_inbox::Sender,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            inbox,
            data_inbox,
            cancel,
            routes: DirectRoutes::default(),
        }
    }
}

impl From<PeerDriverHandle> for ActorPeerDriverHandle {
    fn from(handle: PeerDriverHandle) -> Self {
        Self {
            inbox: handle.inbox.into(),
            data_inbox: super::data_inbox::Sender::Legacy(handle.data_inbox),
            cancel: handle.cancel,
            routes: handle.routes,
        }
    }
}

/// Parsed ZMTP events and the final closure signal for standalone drivers.
/// Socket-owned drivers reserve a separate lifecycle slot and publish protocol
/// events independently of their bounded application-data lane.
#[derive(Debug)]
pub enum PeerEvent {
    /// A decoded protocol event.
    Event(Event),
    /// Inproc only: the partner's commands before this settle mark were
    /// forwarded. Handling it frees the partner's waiters.
    Settled(u64),
    /// The driver terminated.
    Closed {
        /// Failure description, or `None` for orderly shutdown.
        error: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverStep {
    Continue,
    Yield,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreActivationStep {
    Continue,
    Activate,
    Close,
}

/// A single-connection driver: reads bytes from the stream, feeds the
/// `Connection` state machine, forwards events out, accepts commands in,
/// writes bytes produced by the connection.
#[derive(Debug)]
pub struct ConnectionDriver<T>
where
    T: DriverStream,
{
    stream: T,
    network: crate::network_limit::Lane,
    connection: Connection,
    inbox: super::control_inbox::Receiver,
    output: OutputSetup,
    /// Application-data output: one socket-owned fanring producer, or the
    /// caller's combined Tokio queue for a standalone driver.
    peer_out: PeerOutput,
    /// Peer SUBSCRIBE admission and XPUB receive notifications.
    subscriptions: super::peer_events::SubscriptionGate,
    /// Socket-owned drivers publish codec protocol events independently of
    /// the bounded application-data mailbox. Standalone drivers keep their
    /// supplied combined channel and its event ordering.
    peer_control: Option<mpsc::Sender<(u64, PeerEvent)>>,
    completion: CompletionProgress,
    peer_id: u64,
    cancel: CancellationToken,
    config: PeerDriverConfig,
    messages: ConnectionMessages,
    setup_deadline: Option<Instant>,
    setup_cancel: Option<CancellationToken>,
    /// Direct recv channel. When set, inbound `Event::Message` frames are
    /// pushed straight into the user-facing recv channel without going through
    /// the `SocketDriver` actor's event loop. Only set for socket types where
    /// the recv path is a plain fair-queue delivery with no per-type
    /// post-processing (no `TypeState::post_recv`, no identity-prefix).
    recv_direct: Option<RecvSink>,
    /// Per-peer encode slot: the socket handle encodes ZMTP frames into
    /// this slot's `FrameBuffer`, and the driver flushes them to the
    /// wire.
    transmit_slot: Option<Arc<PeerTransmitSlot>>,
    /// Keep owned IPC latency drivers runnable briefly after wire progress.
    latency_polling: bool,
    socket_close_state: Option<Arc<crate::socket::recv::SharedRecvPipe>>,
    /// Counts the socket handles that may receive.
    receive_handles: std::sync::Weak<()>,
    redials: bool,
    receive: ReceiveSetup,
}

/// Receive-side settings, moved into the run's receive path.
#[derive(Debug)]
struct ReceiveSetup {
    /// Receive-side message decoder (`lz4+tcp://`).
    decoder: Option<MessageDecoder>,
    /// Exact part count of every valid message, if the socket type fixes it.
    parts: Option<usize>,
    profile: ReceiveProfile,
    /// Large-body buffers the socket's connections share. Without them,
    /// each large body gets an allocation its receiver owns alone.
    recv_buf_pool: Option<Arc<RecvBufPool>>,
    /// Output storage for decompressed payloads.
    payload_pool: Option<omq_proto::PayloadPool>,
    ip_rate_limiter: Option<(Arc<SharedIpRateLimiter>, IpAddr)>,
    shm: Option<crate::engine::shm_state::ShmState>,
}

impl Default for ReceiveSetup {
    fn default() -> Self {
        Self {
            decoder: None,
            parts: None,
            profile: ReceiveProfile::Throughput,
            recv_buf_pool: None,
            payload_pool: None,
            ip_rate_limiter: None,
            shm: None,
        }
    }
}

/// Send-side settings, moved into the run's queued output.
#[derive(Debug)]
struct OutputSetup {
    /// Send-side message encoder (`lz4+tcp://`).
    encoder: Option<MessageEncoder>,
    /// Shared pool of raw compression contexts for offloading large-message
    /// compression to blocking threads.
    compression_pool: Option<Arc<CompressionPool>>,
    /// Minimum message `byte_len` to trigger compression offloading.
    offload_threshold: usize,
    send_pipe_rx: SendPipeLease,
    data_inbox: Option<super::data_inbox::Receiver>,
    arena_threshold: usize,
    arena_cap: usize,
}

impl Default for OutputSetup {
    fn default() -> Self {
        Self {
            encoder: None,
            compression_pool: None,
            offload_threshold: 0,
            send_pipe_rx: SendPipeLease::default(),
            data_inbox: None,
            arena_threshold: omq_proto::frame_buffer::ARENA_THRESHOLD,
            arena_cap: omq_proto::frame_buffer::ARENA_INITIAL_CAP,
        }
    }
}

#[cfg(test)]
mod tests;
