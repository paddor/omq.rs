//! Connection configuration before the driver is spawned.

use super::{
    ConnectionDriver, DriverStream, OutputSetup, PeerDriverCommand, PeerDriverConfig,
    PeerDriverData, PeerEvent, ReceiveProfile, ReceiveSetup, RecvSink,
};
use crate::engine::{
    actor_output::{DataSender, PeerOutput},
    compression_pool::CompressionPool,
    connection_messages::ConnectionMessages,
    peer_completion::CompletionProgress,
    peer_events::SubscriptionGate,
    rate_limit::SharedIpRateLimiter,
    send_pipe::{SendPipeConsumer, SendPipeLease},
    transmit_slot::PeerTransmitSlot,
};
use omq_proto::proto::{
    Connection,
    transform::{MessageDecoder, MessageEncoder},
};
use std::{io, net::IpAddr, sync::Arc, time::Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Control mailbox, event output, and identity shared by every constructor.
struct DriverLink {
    inbox: crate::engine::control_inbox::Receiver,
    peer_out: PeerOutput,
    peer_id: u64,
    cancel: CancellationToken,
}

/// Mailbox, actor event output, and identity for a socket-owned driver.
pub(crate) struct ActorLink {
    pub(crate) inbox: crate::engine::control_inbox::Receiver,
    pub(crate) peer_out: DataSender,
    pub(crate) peer_id: u64,
    pub(crate) cancel: CancellationToken,
}

impl<T> ConnectionDriver<T>
where
    T: DriverStream,
{
    /// Create a standalone driver with default configuration.
    #[expect(clippy::too_many_arguments, reason = "public constructor API")]
    pub fn new(
        stream: T,
        connection: Connection,
        inbox: mpsc::Receiver<PeerDriverCommand>,
        peer_out: mpsc::Sender<(u64, PeerEvent)>,
        peer_id: u64,
        cancel: CancellationToken,
    ) -> Self {
        let link = DriverLink {
            inbox: inbox.into(),
            peer_out: peer_out.into(),
            peer_id,
            cancel,
        };

        Self::with_output_config(stream, connection, link, PeerDriverConfig::default())
    }

    /// Replace the default limits and receive configuration.
    #[must_use]
    pub fn with_driver_config(mut self, config: PeerDriverConfig) -> Self {
        self.config = config;
        self
    }

    pub(crate) fn with_actor_config(
        stream: T,
        connection: Connection,
        link: ActorLink,
        config: PeerDriverConfig,
    ) -> Self {
        let link = DriverLink {
            inbox: link.inbox,
            peer_out: PeerOutput::actor(link.peer_out),
            peer_id: link.peer_id,
            cancel: link.cancel,
        };

        Self::with_output_config(stream, connection, link, config)
    }

    fn with_output_config(
        stream: T,
        mut connection: Connection,
        link: DriverLink,
        config: PeerDriverConfig,
    ) -> Self {
        let DriverLink {
            inbox,
            peer_out,
            peer_id,
            cancel,
        } = link;
        connection.set_input_budget(true);

        Self {
            stream,
            network: crate::network_limit::Lane::default(),
            connection,
            inbox,
            output: OutputSetup::default(),
            peer_out,
            peer_id,
            cancel,
            config,
            messages: ConnectionMessages::default(),
            completion: CompletionProgress::default(),
            peer_control: None,
            subscriptions: SubscriptionGate::default(),
            setup_deadline: None,
            setup_cancel: None,
            recv_direct: None,
            transmit_slot: None,
            latency_polling: false,
            socket_close_state: None,
            receive_handles: std::sync::Weak::new(),
            redials: false,
            receive: ReceiveSetup::default(),
        }
    }

    /// Reserve lifecycle publication independently of the actor's data mailbox.
    pub(crate) fn with_completion(mut self, completion: CompletionProgress) -> Self {
        self.completion = completion;
        self
    }

    pub(crate) fn with_actor_control(
        mut self,
        control: mpsc::Sender<(u64, PeerEvent)>,
        subscriptions: SubscriptionGate,
    ) -> Self {
        self.subscriptions = subscriptions;
        self.peer_control = Some(control);
        self
    }

    pub(crate) fn with_messages(mut self, messages: ConnectionMessages) -> Self {
        self.messages = messages;
        self
    }

    pub(crate) fn with_network(mut self, network: crate::network_limit::Lane) -> Self {
        self.network = network;
        self
    }

    /// Carry a transport's original deadline and pre-ready cancellation into ZMTP.
    pub(crate) fn with_setup_deadline(
        mut self,
        deadline: Option<Instant>,
        cancel: Option<CancellationToken>,
    ) -> Self {
        self.setup_deadline = deadline;
        self.setup_cancel = cancel;
        self
    }

    /// Install the send-side encoder. Used by compression transports.
    #[must_use]
    pub fn with_encoder(mut self, encoder: MessageEncoder) -> Self {
        self.output.encoder = Some(encoder);
        self
    }

    /// Install the receive-side decoder. Used by compression transports.
    #[must_use]
    pub fn with_decoder(mut self, decoder: MessageDecoder) -> Self {
        self.receive.decoder = Some(decoder);
        self
    }

    /// Select output storage before decompressing a message transform.
    #[must_use]
    pub(crate) fn with_decoded_payload_pool(
        mut self,
        pool: Option<omq_proto::PayloadPool>,
    ) -> Self {
        self.receive.payload_pool = pool;
        self
    }

    /// Install the compression offload pool and threshold.
    #[must_use]
    pub(crate) fn with_compression_pool(
        mut self,
        pool: Arc<CompressionPool>,
        threshold: usize,
    ) -> Self {
        self.output.compression_pool = Some(pool);
        self.output.offload_threshold = threshold;
        self
    }

    /// Install a direct recv channel. When set, inbound `Event::Message`
    /// frames are pushed straight into the user-facing recv channel, bypassing
    /// the `SocketDriver` actor's event loop. Only valid for socket types
    /// whose recv path is a plain fair-queue delivery with no per-type
    /// post-processing.
    #[must_use]
    pub(crate) fn with_recv_direct(
        mut self,
        pipe: Arc<crate::socket::recv::SharedRecvPipe>,
    ) -> Self {
        self.recv_direct = Some(RecvSink::Channel(pipe));
        self
    }

    /// Install a custom recv sink. The driver pushes decoded messages
    /// into this sink instead of the internal `async_channel`.
    #[must_use]
    pub fn with_recv_sink(mut self, sink: RecvSink) -> Self {
        self.recv_direct = Some(sink);
        self
    }

    /// Install a per-peer encode slot. The socket handle encodes ZMTP
    /// frames into this slot, and the driver flushes them to the wire
    /// via the `data_signal` select arm.
    #[must_use]
    pub(crate) fn with_transmit_slot(mut self, slot: Arc<PeerTransmitSlot>) -> Self {
        self.transmit_slot = Some(slot);
        self
    }

    pub(crate) fn with_shm(mut self, state: Option<crate::engine::shm_state::ShmState>) -> Self {
        self.receive.shm = state;
        self
    }

    pub(crate) fn uses_shm(&self) -> bool {
        self.receive.shm.is_some()
    }

    pub(crate) fn with_recv_parts(mut self, parts: Option<usize>) -> Self {
        self.receive.parts = parts;
        self
    }

    /// Install a per-peer send pipe. The public socket handle pushes raw
    /// messages into the sender; this driver drains and encodes locally.
    #[must_use]
    pub(crate) fn with_send_pipe(self, rx: SendPipeConsumer) -> Self {
        self.with_send_pipe_lease(SendPipeLease::owned(rx))
    }

    /// Install a connect route's send pipe. The driver gives it back to the
    /// route when it ends.
    #[must_use]
    pub(crate) fn with_send_pipe_lease(mut self, lease: SendPipeLease) -> Self {
        self.output.send_pipe_rx = lease;
        self
    }

    pub(crate) fn with_latency_polling(mut self, enabled: bool) -> Self {
        self.latency_polling = enabled;
        self
    }

    /// Install the fallback data-plane inbox. Kept separate from control so a
    /// full or stalled outbound path cannot hide lifecycle commands.
    #[must_use]
    pub fn with_data_inbox(mut self, rx: mpsc::Receiver<PeerDriverData>) -> Self {
        self.output.data_inbox = Some(crate::engine::data_inbox::Receiver::Legacy(rx));
        self
    }

    pub(crate) fn with_actor_data_inbox(mut self, rx: crate::engine::data_inbox::Receiver) -> Self {
        self.output.data_inbox = Some(rx);
        self
    }

    #[must_use]
    pub(crate) fn with_arena_threshold(mut self, threshold: usize) -> Self {
        self.output.arena_threshold = threshold;
        self
    }

    #[must_use]
    pub(crate) fn with_arena_cap(mut self, cap: usize) -> Self {
        self.output.arena_cap = cap;
        self
    }

    pub(crate) fn with_receive_profile(mut self, profile: ReceiveProfile) -> Self {
        self.receive.profile = profile;
        self
    }

    pub(crate) fn with_recv_buf_pool(mut self, pool: Option<Arc<super::RecvBufPool>>) -> Self {
        self.receive.recv_buf_pool = pool;
        self
    }

    pub(crate) fn with_socket_close_state(
        mut self,
        state: Arc<crate::socket::recv::SharedRecvPipe>,
        receive_handles: std::sync::Weak<()>,
    ) -> Self {
        self.socket_close_state = Some(state);
        self.receive_handles = receive_handles;
        self
    }

    /// Whether the endpoint is dialed again after this connection.
    pub(crate) fn with_redials(mut self, redials: bool) -> Self {
        self.redials = redials;
        self
    }

    #[must_use]
    pub(crate) fn with_ip_rate_limiter(
        mut self,
        limiter: Arc<SharedIpRateLimiter>,
        ip: IpAddr,
    ) -> Self {
        self.receive.ip_rate_limiter = Some((limiter, ip));
        self
    }

    /// Re-register the stream with the current thread's reactor. Call
    /// at the top of a future spawned on the target IO thread so the
    /// fd is polled by that thread, not the one that accepted/connected.
    pub(crate) fn migrate_stream(mut self) -> io::Result<Self>
    where
        T: crate::socket::dispatch::Migratable,
    {
        self.stream = self.stream.migrate()?;
        Ok(self)
    }
}
