//! Connection lifecycle and ordered service of the driver's selected waits.

use super::{
    ConnectionDriver, DriverStep, DriverStream, DriverWrite, IPC_LATENCY_POLL_WINDOW, OutputSetup,
    PeerDriverConfig, PeerEvent, PreActivationStep, ReceiveProfile, ReceiveSetup, RecvSink,
    control::{ControlState, Heartbeat, close_error_reason},
    outbound::OutboundState,
    output::QueuedOutput,
    read::StreamRead,
    receive::{
        DecodeInput, MessageDelivery, ReceiveRateLimiters, decoded_messages_waiting,
        discard_received_messages, drain_decoded_messages,
    },
    shm,
    write::{TransmitSlotLifetime, enable_transmit_slot_after_handshake, mark_peer_dead},
};
use crate::engine::{
    actor_output::PeerOutlet,
    compression_pool::EncoderLoan,
    connection_messages::ConnectionMessages,
    control_inbox,
    peer_completion::CompletionProgress,
    peer_events::{EventRoute, PeerEventDispatch},
    rate_limit::{SharedIpRateLimiter, TokenBucket},
    reserve_authenticated,
    signal::{WakeGate, WokenGate},
    transmit_slot::PeerTransmitSlot,
};
use omq_proto::{
    DisconnectReason, Message, PayloadPool,
    error::{Error, Result},
    frame_buffer::FrameBuffer,
    proto::{
        Connection,
        transform::{MessageDecoder, TransformedOut},
    },
};
use std::{future::Future, net::IpAddr, pin::Pin, sync::Arc, time::Instant};
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

mod activation;
mod closing;
mod farewell;
mod full_queue;
mod paced_io;
mod replaced;
mod wait;

use activation::{Activation, ControlCredit, ControlPermit};
use closing::ClosedSocket;
use full_queue::FullQueue;
use paced_io::{PacedIo, end_output};

/// Outcome of reserving one slot on the authenticated receive queue.
type AuthenticatedPermit<'a> =
    std::result::Result<crate::engine::AuthenticatedPermit<'a>, mpsc::error::SendError<()>>;

/// Result of one compression offload: the borrowed pool encoder and its frames.
type OffloadResult = (Option<EncoderLoan>, Result<TransformedOut>);

/// What the driver loop does after one step of a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
    /// Go on with this turn, or start the next one.
    Next,
    /// Yield to the runtime, then start a new turn.
    Again,
    /// Stop the driver cleanly.
    Exit,
}

impl Flow {
    fn exit_unless(proceed: bool) -> Self {
        if proceed { Self::Next } else { Self::Exit }
    }
}

/// Driver pieces that live outside `Session`: borrowed by pinned waits, or
/// consumed when the data plane starts.
struct Wiring<R, W> {
    reader: R,
    writer: W,
    network: crate::network_limit::Lane,
    peer_control: Option<mpsc::Sender<(u64, PeerEvent)>>,
    setup_cancel: Option<CancellationToken>,
}

/// Pinned waits and event routes that borrow locals of `run_inner_body`.
struct Waits<'w, D, F, G, A, H, S> {
    shm_peer_death: Pin<&'w mut D>,
    /// Registered once per driver, polled only after cancellation woke it.
    cancelled: WokenGate<Pin<&'w mut WaitForCancellationFutureOwned>>,
    /// Polls the control inbox only after a command or close woke it.
    inbox_gate: WakeGate,
    slot: SlotWait<'w, S>,
    control: ControlCredit<'w, F, G>,
    authenticated: ControlCredit<'w, A, H>,
    event_out: &'w mpsc::Sender<(u64, PeerEvent)>,
    /// Socket-owned drivers publish codec events on their own mailbox.
    separate_control: bool,
    /// Decoded messages wait for a reserved authenticated-queue permit.
    reserved_admission: bool,
}

/// Transmit-slot wakeup that stays registered across turns, plus the function
/// that re-arms it after it fires. The future type cannot be named.
struct SlotWait<'p, S> {
    ready: WokenGate<Pin<&'p mut S>>,
    arm: fn(Option<Arc<PeerTransmitSlot>>) -> S,
    slot: Option<Arc<PeerTransmitSlot>>,
}

impl<'p, S> SlotWait<'p, S> {
    fn new(
        ready: Pin<&'p mut S>,
        arm: fn(Option<Arc<PeerTransmitSlot>>) -> S,
        slot: Option<Arc<PeerTransmitSlot>>,
    ) -> Self {
        Self {
            ready: WokenGate::new(ready),
            arm,
            slot,
        }
    }

    fn rearm(&mut self) {
        self.ready.set((self.arm)(self.slot.clone()));
    }
}

/// Transmit-slot wakeup. Pending forever without a slot.
async fn slot_ready(slot: Option<Arc<PeerTransmitSlot>>) {
    match slot {
        Some(slot) => slot.data_signal.ready().await,
        None => std::future::pending().await,
    }
}

/// Run `future` and report whether it returned Pending, so the task gave the
/// thread back at least once.
async fn parked<T>(future: impl Future<Output = T>) -> (T, bool) {
    let mut future = std::pin::pin!(future);
    let mut polls = 0_u32;
    let output = std::future::poll_fn(|cx| {
        polls = polls.saturating_add(1);
        future.as_mut().poll(cx)
    })
    .await;

    (output, polls > 1)
}

/// Inbound decode and delivery settings.
struct ReceivePath {
    rate_limiter: Option<TokenBucket>,
    shm: Option<crate::engine::shm_state::ShmState>,
    ip_rate_limiter: Option<(Arc<SharedIpRateLimiter>, IpAddr)>,
    payload_pool: Option<PayloadPool>,
    profile: ReceiveProfile,
    parts: Option<usize>,
    decoder: Option<MessageDecoder>,
}

impl ReceivePath {
    fn new(setup: ReceiveSetup, config: &PeerDriverConfig) -> Self {
        Self {
            rate_limiter: config
                .recv_rate_limit
                .map(|limit| TokenBucket::new(limit, Instant::now())),
            shm: setup.shm,
            ip_rate_limiter: setup.ip_rate_limiter,
            payload_pool: setup.payload_pool,
            profile: setup.profile,
            parts: setup.parts,
            decoder: setup.decoder,
        }
    }
}

impl OutputSetup {
    /// Build the run's queued output. `owned_chunks` says whether the writer
    /// takes owned chunks.
    fn into_queued(
        self,
        shm: Option<crate::engine::shm_state::ShmState>,
        owned_chunks: bool,
    ) -> QueuedOutput {
        let encoding = OutboundState::new(
            self.encoder,
            self.compression_pool,
            self.offload_threshold,
            shm,
        );

        QueuedOutput::new(
            encoding,
            FrameBuffer::with_config_lazy(self.arena_threshold, self.arena_cap),
            self.send_pipe_rx,
            self.data_inbox,
            owned_chunks,
        )
    }
}

/// Latency workload settings and the IPC busy-poll window.
struct LatencyPolling {
    /// Stage the latency-routed transmit slot and poll it before reads.
    profile: bool,
    /// Keep owned IPC latency drivers runnable briefly after wire progress.
    enabled: bool,
    until: Option<Instant>,
}

impl LatencyPolling {
    fn new(profile: bool, enabled: bool) -> Self {
        Self {
            profile,
            enabled,
            until: None,
        }
    }

    /// Wire progress reopens the poll window.
    fn note_progress(&mut self) {
        if self.enabled {
            self.until = Instant::now().checked_add(IPC_LATENCY_POLL_WINDOW);
        }
    }
}

/// Decoded messages on their way to the socket.
struct Delivery {
    /// A decoded message waiting for receive space or an actor permit.
    pending: Option<Message>,
    /// Discarding input for a closed receive side left more to discard.
    discard_pending: bool,
    /// The user receive pipe; once closed, input is discarded.
    close_state: Option<Arc<crate::socket::recv::SharedRecvPipe>>,
    full_queue: FullQueue,
    closed_socket: ClosedSocket,
    sink: Option<RecvSink>,
}

impl Delivery {
    fn new(
        sink: Option<RecvSink>,
        close_state: Option<Arc<crate::socket::recv::SharedRecvPipe>>,
        full_queue: FullQueue,
    ) -> Self {
        Self {
            pending: None,
            discard_pending: false,
            close_state,
            full_queue,
            closed_socket: ClosedSocket::default(),
            sink,
        }
    }

    /// A decoded message waits for space on the receive path.
    fn message_blocked(&self) -> bool {
        self.pending.is_some() || self.sink.as_ref().is_some_and(RecvSink::peer_blocked)
    }

    fn receive_closed(&self) -> bool {
        self.close_state
            .as_ref()
            .is_some_and(|state| state.is_closed())
    }

    /// Ready once the sink has space, unless a permit admits messages, once
    /// nobody reads the queue any more, or once a closed socket drops it.
    async fn queue_changed(&mut self, reserved_admission: bool, turn: &Turn) {
        let sink = self.sink.as_mut();
        let sink = sink.filter(|_| turn.message_blocked && !reserved_admission);
        let space = async {
            match sink {
                Some(sink) => sink.receive_space_ready().await,
                None => std::future::pending().await,
            }
        };

        if !turn.watch_readers && !turn.watch_closed_socket {
            return space.await;
        }

        let socket = self.close_state.as_deref();
        let space = tokio::select! {
            biased;
            () = space => true,
            () = self.full_queue.changed(socket), if turn.watch_readers => false,
            () = self.closed_socket.changed(socket), if turn.watch_closed_socket => false,
        };
        if space {
            self.full_queue.note_space();
        }
    }
}

/// Gates for one turn's select, computed after all non-blocking work.
#[expect(clippy::struct_excessive_bools, reason = "independent select gates")]
struct Turn {
    control_exhausted: bool,
    data_plane_open: bool,
    shutdown_ready: bool,
    want_write: bool,
    want_read: bool,
    can_accept_data: bool,
    message_blocked: bool,
    /// This driver has something to do once nobody reads the full queue any
    /// more.
    watch_readers: bool,
    /// The socket is closed, and may drop its queues.
    watch_closed_socket: bool,
    /// The socket is closed, and this turn can write messages.
    writes_last_messages: bool,
    /// The socket ends only when the peer takes what waits, or is found dead.
    watch_last_output: bool,
    /// The queue has no room, but heartbeats judge the peer all the same.
    watch_blocked_peer: bool,
    recv_blocked: bool,
    resume_input: bool,
    poll_transport: bool,
    output_paused: bool,
    peer_ttl_deadline: Option<Instant>,
}

impl Turn {
    /// Skip output for this turn, which always yields. Input, control, and
    /// timers get polled, and tasks sharing the IO thread run.
    fn pause_output(&mut self) {
        self.want_write = false;
        self.shutdown_ready = false;
        self.can_accept_data = false;
        self.output_paused = true;
    }
}

/// State of one driver run. Struct fields drop first to last, so this order
/// is the teardown order: turn state, then the slot lifetime guard (marks the
/// slot dead), then queued output, then the driver's own resources.
struct Session<'c> {
    peer_events: PeerEventDispatch,
    latency: LatencyPolling,
    pending_input_error: Option<Error>,
    control: ControlState,
    handshake_deadline: Option<Instant>,
    heartbeat: Heartbeat,
    _slot_lifetime: TransmitSlotLifetime,
    output: QueuedOutput,
    read: StreamRead,
    shm_driver: shm::Driver,
    receive: ReceivePath,
    transmit_slot: Option<Arc<PeerTransmitSlot>>,
    delivery: Delivery,
    config: PeerDriverConfig,
    messages: ConnectionMessages,
    /// The input has ended, so the peer closed this connection.
    input_ended: bool,
    cancel: CancellationToken,
    outlet: PeerOutlet<'c>,
    inbox: control_inbox::Receiver,
    connection: Connection,
}

impl<T> ConnectionDriver<T>
where
    T: DriverStream,
{
    /// Run the driver to completion. Returns:
    /// - `Ok(())` on clean shutdown (peer EOF, canceled, `Close` command,
    ///   inbox dropped).
    /// - `Err(_)` on protocol violations, I/O errors, or connection errors.
    ///
    /// Socket-owned drivers publish into a pre-reserved completion slot.
    /// Standalone drivers send a final `PeerEvent::Closed` on their supplied
    /// channel. Both preserve the earlier admitted event prefix.
    pub async fn run(mut self) -> Result<()> {
        let peer_out = self.peer_out.legacy_sender();
        let peer_id = self.peer_id;
        let mut completion = std::mem::take(&mut self.completion);
        let mut transport = None;
        let result = self.run_inner_body(&mut completion, &mut transport).await;

        let reason =
            result
                .as_ref()
                .err()
                .map_or(DisconnectReason::PeerClosed, |error| match error {
                    Error::HandshakeRefused(refusal) => {
                        DisconnectReason::HandshakeRefused(refusal.clone())
                    }
                    Error::AuthenticationFailed { status, reason } => {
                        DisconnectReason::AuthenticationFailed {
                            status: *status,
                            reason: reason.clone(),
                        }
                    }
                    error => DisconnectReason::Error(close_error_reason(error)),
                });

        let reported = completion.complete(reason);
        // The peer sees this end only now. When it connects again, a socket
        // that takes one peer knows already that this connection is over.
        if let Some(transport) = transport {
            transport.close();
        }

        if reported.is_err() {
            let error = result.as_ref().err().map(close_error_reason);
            let _ = peer_out
                .expect("standalone event output")
                .send((peer_id, PeerEvent::Closed { error }))
                .await;
        }

        result
    }

    /// Leaves an active connection's stream in `transport`, for the caller to
    /// close.
    async fn run_inner_body(
        self,
        completion: &mut CompletionProgress,
        transport: &mut Option<PacedIo<T::Reader, T::Writer>>,
    ) -> Result<()> {
        // The transport is up; what ran out is the handshake's budget, as
        // when the deadline passes during the handshake.
        if self.setup_expired() {
            return Err(Error::HandshakeFailed("handshake timeout".into()));
        }

        let (wiring, mut session) = self.into_session(completion);
        let Wiring {
            mut reader,
            mut writer,
            network,
            peer_control,
            setup_cancel,
        } = wiring;

        let shm_peer_death = shm::peer_death(session.receive.shm.clone());
        tokio::pin!(shm_peer_death);

        // Socket-owned drivers publish codec events on a separate control
        // mailbox. Standalone drivers share the caller's combined channel.
        let legacy_events = session.outlet.output.legacy_sender();
        let event_out = peer_control
            .as_ref()
            .or(legacy_events.as_ref())
            .expect("codec control output");
        let control_credit = event_out.reserve();
        tokio::pin!(control_credit);

        let credit = ControlCredit::new(control_credit.as_mut(), || event_out.reserve());
        let step = session
            .activation(event_out, setup_cancel.as_ref())
            .run(&mut reader, &mut writer, &mut shm_peer_death, credit)
            .await?;

        if step == PreActivationStep::Close {
            return Ok(());
        }

        session.finish_handshake(&mut writer);
        session.start_data_plane()?;
        let mut io = PacedIo::new(reader, writer, &network);

        if session.output.encoding.adapts_level() {
            io.writer.track_stalls();
        }

        let sink = session.delivery.sink.as_ref();
        let authenticated_sender = sink.and_then(RecvSink::authenticated_sender);
        let authenticated_credit = reserve_authenticated(authenticated_sender.as_ref());
        tokio::pin!(authenticated_credit);
        let cancelled = std::pin::pin!(session.cancel.clone().cancelled_owned());
        let slot_wait = std::pin::pin!(slot_ready(session.transmit_slot.clone()));

        let mut waits = Waits {
            shm_peer_death: shm_peer_death.as_mut(),
            cancelled: WokenGate::new(cancelled),
            inbox_gate: WakeGate::new(),
            slot: SlotWait::new(slot_wait, slot_ready, session.transmit_slot.clone()),
            control: ControlCredit::new(control_credit.as_mut(), || event_out.reserve()),
            authenticated: ControlCredit::new(authenticated_credit.as_mut(), || {
                reserve_authenticated(authenticated_sender.as_ref())
            }),
            event_out,
            separate_control: peer_control.is_some(),
            reserved_admission: authenticated_sender.is_some(),
        };

        let result = session.serve_to_the_end(&mut io, &mut waits).await;
        // A wait for a permit would take the space for the farewell.
        waits.authenticated.rearm();
        session.deliver_farewells(&result).await;
        *transport = Some(io);
        result
    }

    fn setup_expired(&self) -> bool {
        self.setup_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// Split the driver into the run's session and the pieces that pinned
    /// waits borrow.
    fn into_session(
        mut self,
        completion: &mut CompletionProgress,
    ) -> (Wiring<T::Reader, T::Writer>, Session<'_>) {
        let recv_buf_pool = self.receive.recv_buf_pool.take();
        let receive = ReceivePath::new(self.receive, &self.config);
        let latency_profile = !matches!(receive.profile, ReceiveProfile::Throughput);
        let (reader, mut writer) = self.stream.split(latency_profile);
        let output = self
            .output
            .into_queued(receive.shm.clone(), writer.chunk_writer().is_some());

        // The transport's own setup deadline wins over the handshake timeout.
        let heartbeat = Heartbeat::new(&self.config);
        let handshake_deadline = self
            .setup_deadline
            .or_else(|| heartbeat.since_last_input(self.config.handshake_timeout));

        let session = Session {
            peer_events: PeerEventDispatch::new(self.subscriptions),
            latency: LatencyPolling::new(latency_profile, self.latency_polling),
            pending_input_error: None,
            control: ControlState::default(),
            handshake_deadline,
            heartbeat,
            _slot_lifetime: TransmitSlotLifetime(self.transmit_slot.clone()),
            output,
            read: StreamRead::new(receive.profile, recv_buf_pool),
            shm_driver: shm::Driver::new(receive.shm.clone()),
            receive,
            transmit_slot: self.transmit_slot,
            delivery: Delivery::new(
                self.recv_direct,
                self.socket_close_state,
                FullQueue::new(self.receive_handles, self.redials),
            ),
            config: self.config,
            messages: self.messages,
            input_ended: false,
            cancel: self.cancel,
            outlet: PeerOutlet::new(self.peer_out, self.peer_id, completion),
            inbox: self.inbox,
            connection: self.connection,
        };

        let wiring = Wiring {
            reader,
            writer,
            network: self.network,
            peer_control: self.peer_control,
            setup_cancel: self.setup_cancel,
        };

        (wiring, session)
    }
}

impl<'c> Session<'c> {
    fn activation<'a, 'events>(
        &'a mut self,
        event_out: &'events mpsc::Sender<(u64, PeerEvent)>,
        setup_cancel: Option<&'a CancellationToken>,
    ) -> Activation<'a, 'c, 'events> {
        Activation {
            session: self,
            event_out,
            setup_cancel,
        }
    }

    /// Close the transmit slot so senders stop queueing to this peer.
    fn mark_slot_dead(&self) {
        mark_peer_dead(self.transmit_slot.as_deref());
    }

    /// Peer EOF: no later write can reach the peer.
    fn close_on_eof(&mut self) {
        self.input_ended = true;
        self.mark_slot_dead();
        self.cancel.cancel();
        self.inbox.close();
    }

    /// Admit the retained codec event into its reserved mailbox slot.
    /// Returns `false` once the actor is gone.
    fn send_control(&mut self, permit: ControlPermit<'_>) -> bool {
        let Ok(permit) = permit else {
            return false;
        };

        self.peer_events.send_reserved(permit, self.outlet.view())
    }

    /// Admit pending codec events. Returns `false` once the actor is gone.
    fn drive_peer_events(
        &mut self,
        event_out: &mpsc::Sender<(u64, PeerEvent)>,
        data_clear: bool,
    ) -> bool {
        let route = EventRoute {
            mailbox: event_out,
            outlet: self.outlet.view(),
        };

        self.peer_events.drive(
            &mut self.connection,
            route,
            self.delivery.sink.as_mut(),
            data_clear,
        )
    }

    fn start_data_plane(&mut self) -> Result<()> {
        debug_assert!(self.output.frames.is_empty());
        let hello = self.messages.hello.take();
        let probe = self
            .config
            .probe_router
            .then(|| Message::single(bytes::Bytes::new()));
        for message in hello.into_iter().chain(probe) {
            // These are data messages and require the same transport framing.
            self.output.encoding.batch_encode(
                &message,
                || None,
                &mut self.connection,
                &mut self.output.frames,
            )?;
        }
        enable_transmit_slot_after_handshake(self.transmit_slot.as_deref(), &self.connection);
        self.heartbeat.activate(&self.connection);
        self.control.socket_closed = self.delivery.receive_closed();
        debug_assert!(self.delivery.pending.is_none());
        self.delivery.pending = self.messages.arrival.take();
        Ok(())
    }

    /// Run turns until the connection closes. A turn services control,
    /// codec events, receives, and queued output without blocking, then
    /// parks in one select over every wait.
    async fn serve<'e, 'x, R, W, D, F, G, A, H, S>(
        &mut self,
        io: &mut PacedIo<R, W>,
        waits: &mut Waits<'_, D, F, G, A, H, S>,
    ) -> Result<()>
    where
        R: tokio::io::AsyncRead + Unpin,
        W: DriverWrite,
        D: Future<Output = Result<()>>,
        F: Future<Output = ControlPermit<'e>>,
        G: Fn() -> F,
        A: Future<Output = AuthenticatedPermit<'x>>,
        H: Fn() -> A,
        S: Future<Output = ()>,
    {
        loop {
            let Some(control_exhausted) = self.service_control().await? else {
                return Ok(());
            };

            let Some(data_plane_open) = self.observe_close()? else {
                return Ok(());
            };

            if !self.dispatch_events(waits.event_out, waits.separate_control)? {
                return Ok(());
            }

            match self.receive_turn(&mut waits.authenticated, waits.reserved_admission)? {
                Flow::Next => {}
                Flow::Again => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Flow::Exit => return Ok(()),
            }
            // This turn may have delivered the last message in front of a
            // parse error. Report it now: nothing else would end the wait.
            if let Some(error) = self.take_input_error() {
                return Err(error);
            }

            if self.stage_output(data_plane_open).await? == Flow::Exit {
                return Ok(());
            }

            self.adapt_compression_level(io);

            let mut turn = self.plan_turn(io, control_exhausted, data_plane_open);

            // Queued output never runs out under load, and a write the
            // transport accepts at once need not spend the Tokio budget.
            // Without a pause, the write arm would starve later arms and
            // other tasks until the transport blocks. Drivers sharing a
            // thread pause after every write, so each writes what its queue
            // gathered meanwhile.
            if self.output.pending.pause.due(turn.want_write) {
                turn.pause_output();
            }

            let (flow, parked) = parked(self.wait(io, waits, &turn)).await;
            if flow? == Flow::Exit {
                io.owes_shutdown = self.control.peer_closed_first();
                return Ok(());
            }

            // An earlier ready arm, such as input, ends a paused turn before
            // its yield arm. The pause still yields.
            if turn.output_paused && !parked {
                tokio::task::yield_now().await;
            }

            if parked || turn.output_paused {
                self.output.pending.pause.restart();
            }
        }
    }

    /// Finish a completed large read, then drain bounded control commands.
    /// Returns whether the control budget ran out, or `None` to exit.
    async fn service_control(&mut self) -> Result<Option<bool>> {
        self.read
            .finish_pending(&mut self.connection, &self.config)?;

        // Preserve any direct short-write prefix before admitting newer output.
        if !self.output.claim_direct(self.transmit_slot.as_deref()) {
            return Ok(None);
        }

        let input_failed = self.pending_input_error.is_some();
        match self
            .control
            .drain(&mut self.inbox, &mut self.connection, input_failed)?
        {
            DriverStep::Continue => Ok(Some(false)),
            DriverStep::Yield => {
                tokio::task::yield_now().await;
                Ok(Some(true))
            }
            DriverStep::Close => Ok(None),
        }
    }

    /// Track graceful close and publish direct-writer idleness. Returns
    /// whether the data plane is open, or `None` once the linger expired.
    fn observe_close(&mut self) -> Result<Option<bool>> {
        self.output.encoding.drain_shm(&mut self.output.frames)?;

        let input_failed = self.pending_input_error.is_some();
        let writer_closed = self.output.writer_closed();
        self.control
            .observe_peer_close(&self.connection, input_failed, self.output.data.as_mut());
        let data_plane_open = !writer_closed && self.control.data_plane_open(input_failed);

        if self.control.drains() {
            self.peer_events.end_subscriptions();
        }

        if self.control.expired() {
            return Ok(None);
        }

        self.output.publish_idle(
            &self.connection,
            self.transmit_slot.as_deref(),
            &self.inbox,
            input_failed || writer_closed,
        );

        Ok(Some(data_plane_open))
    }

    /// Admit codec events. Returns `false` once the actor is gone.
    fn dispatch_events(
        &mut self,
        event_out: &mpsc::Sender<(u64, PeerEvent)>,
        separate_control: bool,
    ) -> Result<bool> {
        // Protocol events on a separate mailbox remain reachable while
        // data waits. Standalone combined mailboxes retain their prefix.
        if separate_control || self.delivery.pending.is_none() {
            let data_clear = self.delivery.pending.is_none();
            if !self.drive_peer_events(event_out, data_clear) {
                return Ok(false);
            }
        }

        if let Some(error) = self.take_input_error() {
            return Err(error);
        }

        self.outlet
            .output
            .set_control_prefix(self.peer_events.control_prefix());

        Ok(true)
    }

    /// The deferred parse error, once every codec event and every message
    /// decoded before it is admitted. A full receive path delays the error,
    /// as it delays the messages, unless a closed socket abandoned it.
    fn take_input_error(&mut self) -> Option<Error> {
        if self.pending_input_error.is_none() || self.peer_events.blocked() {
            return None;
        }
        let undelivered = !self.control.discard_receive
            && !self.delivery.full_queue.abandoned()
            && (self.delivery.pending.is_some()
                || decoded_messages_waiting(&self.connection, self.receive.decoder.as_ref()));
        if undelivered {
            return None;
        }
        self.pending_input_error.take()
    }

    /// Deliver or discard decoded messages. `Again` asks for a yield and a
    /// fresh turn after a budget-limited receive drain.
    fn receive_turn<A, H>(
        &mut self,
        authenticated: &mut ControlCredit<'_, A, H>,
        reserved_admission: bool,
    ) -> Result<Flow>
    where
        H: Fn() -> A,
    {
        if self.peer_events.blocked() {
            // Preserve the codec-event prefix before decoded messages.
            return Ok(Flow::Next);
        }

        if self.control.socket_closed {
            self.observe_closed_socket();
        }

        if self.control.discard_receive {
            // A dropped pending message no longer owns the reserved permit.
            if self.delivery.pending.take().is_some() {
                authenticated.rearm();
            }

            self.delivery.discard_pending =
                discard_received_messages(&mut self.connection, self.receive.shm.as_ref())?;
            return Ok(Flow::Next);
        }

        match self.deliver_received(reserved_admission)? {
            DriverStep::Continue => Ok(Flow::Next),
            DriverStep::Yield => Ok(Flow::Again),
            // Closing the user receive pipe must not discard accepted
            // transmit work before the drain command reaches us.
            DriverStep::Close if self.delivery.receive_closed() => {
                self.control.discard_receive = true;
                Ok(Flow::Next)
            }
            DriverStep::Close => Ok(Flow::Exit),
        }
    }

    fn deliver_received(&mut self, reserved_admission: bool) -> Result<DriverStep> {
        let receive = &mut self.receive;
        let input = DecodeInput {
            connection: &mut self.connection,
            decoder: &mut receive.decoder,
            payload_pool: receive.payload_pool.as_ref(),
            shm: receive.shm.as_ref(),
        };

        let delivery = MessageDelivery {
            sink: &mut self.delivery.sink,
            outlet: self.outlet.view(),
            pending: &mut self.delivery.pending,
            reserved_admission,
            expected_parts: receive.parts,
        };

        let rate_limiters = ReceiveRateLimiters {
            connection: &mut receive.rate_limiter,
            ip: receive.ip_rate_limiter.as_ref(),
        };

        drain_decoded_messages(input, receive.profile, delivery, rate_limiters)
    }

    /// Stage queued application output once the data plane is open.
    async fn stage_output(&mut self, data_plane_open: bool) -> Result<Flow> {
        let slot = self.transmit_slot.as_deref();

        // Preserve any direct short-write prefix before admitting newer output.
        if !self.output.claim_direct(slot) {
            return Ok(Flow::Exit);
        }

        if !data_plane_open {
            return Ok(Flow::Next);
        }

        match self.output.stage_queued(&mut self.connection, slot)? {
            DriverStep::Continue => {}
            DriverStep::Yield => tokio::task::yield_now().await,
            DriverStep::Close => return Ok(Flow::Exit),
        }

        if self.latency.profile {
            self.output.stage_latency_slot(&self.connection, slot);
        }

        Ok(Flow::Next)
    }

    /// Close a due compression-level window with the writer's stalled time.
    fn adapt_compression_level<R, W>(&mut self, io: &mut PacedIo<R, W>) {
        if self.output.encoding.level_window_due() {
            let now = Instant::now();
            let blocked = io.writer.take_stalled(now);
            self.output.encoding.adapt_level(now, blocked);
        }
    }

    /// Compute the select gates for this turn and arm or cancel the waits
    /// that depend on them.
    fn plan_turn<R, W>(
        &mut self,
        io: &mut PacedIo<R, W>,
        control_exhausted: bool,
        data_plane_open: bool,
    ) -> Turn {
        let message_blocked = !self.control.discard_receive && self.delivery.message_blocked();
        self.observe_full_queue(message_blocked);
        let shutdown_ready = self.shutdown_ready(data_plane_open, message_blocked);

        // Staging above can exhaust SHM credit without producing bytes.
        // Arm after every staging path, before parking in the select.
        let slot = self.transmit_slot.as_deref();
        self.shm_driver
            .arm_credit_wait(self.output.encoding.has_pending_shm(), slot);

        // Nothing reaches the peer any more. Drop queued commands and PONG
        // replies, so their backlog doesn't stop reads.
        if self.output.writer_closed() {
            self.connection
                .advance_transmit(self.connection.pending_transmit_size());
        }

        let want_write =
            !self.output.writer_closed() && self.output.has_pending_write(&self.connection);
        let can_accept_data = data_plane_open && self.output.idle(&self.connection);

        let watch_blocked_peer = self.watch_blocked_peer(want_write);
        let read_ahead = watch_blocked_peer && self.delivery.full_queue.may_read_ahead();
        let watch_last_output = self.watch_last_output(data_plane_open);

        // Bound automatic replies without stopping reads for application
        // output: two peers with pending data must still read each other.
        let replies_blocked = self.connection.input_blocked_on_output();
        let recv_blocked = (message_blocked && !watch_blocked_peer)
            || self.peer_events.blocked()
            || replies_blocked;
        let resume_input = !replies_blocked && self.connection.has_pending_input();
        let want_read = self.pending_input_error.is_none()
            && !recv_blocked
            && (!message_blocked || read_ahead)
            && self.connection.accepts_input()
            && !self.delivery.discard_pending
            && !self.connection.is_closed();

        // Release pacing reservations for directions this turn will not use.
        if !want_read {
            io.reader.cancel_wait();
        }

        if !want_write {
            io.writer.cancel_wait();
        }

        let peer_ttl_deadline = self.heartbeat.peer_deadline(
            &self.connection,
            recv_blocked || io.reader.blocked(),
            self.control.is_closing() && !watch_last_output,
        );
        let poll_transport = self.publish_poll_state(recv_blocked);

        Turn {
            control_exhausted,
            data_plane_open,
            shutdown_ready,
            want_write,
            want_read,
            can_accept_data,
            message_blocked,
            watch_readers: message_blocked && self.waits_for_abandoned_queue(),
            watch_closed_socket: self.watches_closed_socket(),
            writes_last_messages: self.control.socket_closed && self.output.writes_messages(),
            watch_last_output,
            watch_blocked_peer,
            recv_blocked,
            resume_input,
            poll_transport,
            output_paused: false,
            peer_ttl_deadline,
        }
    }

    /// Whether heartbeats judge the peer although the receive queue is full.
    /// Local backpressure is no evidence of a dead peer, but nobody will ever
    /// lift that of an abandoned queue, and output waits for the peer.
    fn watch_blocked_peer(&mut self, want_write: bool) -> bool {
        let abandoned = self.delivery.full_queue.abandoned();
        let watch = abandoned && want_write && self.heartbeat.watches(&self.connection);
        self.heartbeat.watch_blocked_peer(&self.connection, watch);

        watch
    }

    /// Publish idleness to a direct writer and decide whether this turn keeps
    /// polling the transport instead of parking.
    fn publish_poll_state(&mut self, recv_blocked: bool) -> bool {
        self.output.publish_idle(
            &self.connection,
            self.transmit_slot.as_deref(),
            &self.inbox,
            self.pending_input_error.is_some() || self.output.writer_closed(),
        );

        // Use the same snapshot for suppressing SHM wakes and yielding.
        // Rechecking the deadline after arming the reader could park with
        // its cross-process wake disabled.
        let closing = self.control.is_closing();
        let poll_transport = self
            .latency
            .until
            .is_some_and(|deadline| !closing && !recv_blocked && Instant::now() < deadline);
        self.shm_driver
            .receive_polling(self.latency.enabled && poll_transport);

        poll_transport
    }

    fn slot_handshake_done(&self) -> bool {
        self.transmit_slot
            .as_ref()
            .is_some_and(|slot| slot.is_handshake_done())
    }
}
