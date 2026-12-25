//! A closed socket with a full receive queue.

use super::*;
use crate::engine::SendPipeProducer;
use crate::socket::recv::{BlockingRecvWaker, ReceiveHandle, SharedRecvPipe, recv_pipe};
use tokio::io::AsyncWriteExt;

pub(super) const DEADLINE: Duration = Duration::from_secs(30);
const QUEUE: usize = 2;
pub(super) const MESSAGES: u8 = 8;

/// A driver whose socket has a two-message receive queue, and a peer that
/// speaks through its codec.
#[cfg_attr(
    not(feature = "ws"),
    expect(dead_code, reason = "some of it is only for the WebSocket tests")
)]
pub(super) struct Peer {
    pub(super) codec: Connection,
    pub(super) wire: DuplexStream,
    socket: Arc<SharedRecvPipe>,
    socket_space: Arc<StateSignal>,
    /// The handle that closes the socket.
    handle: ReceiveHandle,
    queue: yring::Consumer<Message>,
    space: Arc<StateSignal>,
    data: mpsc::Sender<PeerDriverData>,
    pub(super) sends: SendPipeProducer,
    pub(super) task: DriverTask,
    pub(super) commands: mpsc::Sender<PeerDriverCommand>,
    _events: mpsc::Receiver<(u64, PeerEvent)>,
}

impl Peer {
    async fn start(local: ConnectionConfig, config: PeerDriverConfig) -> Self {
        let remote = ConnectionConfig::new(Role::Client, SocketType::Pair);
        Self::start_with(ready_connections(remote, local), config).await
    }

    /// Start with the codecs of the peer and of the driver.
    pub(super) async fn start_with(
        codecs: (Connection, Connection),
        config: PeerDriverConfig,
    ) -> Self {
        Self::start_on_route(codecs, config, false).await
    }

    /// The driver may have to end before its endpoint is dialed again.
    pub(super) async fn start_on_route(
        (codec, connection): (Connection, Connection),
        config: PeerDriverConfig,
        redials: bool,
    ) -> Self {
        let (socket, _, _, socket_space) = recv_pipe(1, BlockingRecvWaker::new());
        socket.notes().start();
        let handle = ReceiveHandle::new(socket_space.clone());
        let (producer, queue) = yring::spsc(QUEUE);
        let space = Arc::new(StateSignal::new());
        let sink = RecvSink::Yring(YringSink {
            producer,
            signal: Box::new(|| {}),
            space: space.clone(),
        });

        let (stream, wire) = tokio::io::duplex(16 * 1024);
        let (commands, inbox) = mpsc::channel(8);
        let (data, data_inbox) = mpsc::channel(8);
        let (sends, send_pipe) = crate::engine::send_pipe(8);
        let (event_out, events) = mpsc::channel(8);
        let activate = PeerDriverCommand::ActivateDataPlane;
        commands.send(activate).await.unwrap();
        let cancel = CancellationToken::new();
        let driver = ConnectionDriver::new(stream, connection, inbox, event_out, 1, cancel)
            .with_driver_config(config)
            .with_data_inbox(data_inbox)
            .with_send_pipe(send_pipe)
            .with_recv_sink(sink)
            .with_socket_close_state(socket.clone(), handle.downgrade())
            .with_redials(redials);

        Self {
            codec,
            wire,
            socket,
            socket_space,
            handle,
            queue,
            space,
            data,
            sends,
            task: tokio::spawn(driver.run()),
            commands,
            _events: events,
        }
    }

    pub(super) fn close(&mut self) {
        self.handle.retire();
        self.socket.close();
    }

    /// The socket has output that the peer does not read, and closes.
    async fn close_with_stuck_output(&mut self) {
        let body = Bytes::from(vec![7; 64 * 1024]);
        let output = PeerDriverData::SendMessage(Message::single(body));
        self.data.send(output).await.unwrap();
        self.close();
        let closed = PeerDriverCommand::Settle(0);
        self.commands.send(closed).await.unwrap();
    }

    /// Whether the driver goes on to discard its input before `time` is over.
    async fn abandons_within(&mut self, time: Duration) -> bool {
        let abandoned = self.socket.abandoned();
        tokio::time::timeout(time, abandoned).await.is_ok()
    }

    pub(super) fn queue_message(&mut self, body: Vec<u8>) {
        self.codec
            .send_message(&Message::single(Bytes::from(body)))
            .unwrap();
    }

    pub(super) async fn write(&mut self) {
        let wire = drain_transmit(&mut self.codec);
        self.wire.write_all(&wire).await.unwrap();
    }

    /// Numbered messages, then one that is larger than the socket allows.
    async fn write_messages_and_an_oversized_one(&mut self) {
        for sequence in 0..MESSAGES {
            self.queue_message(vec![sequence]);
        }

        self.queue_message(vec![0; 2000]);
        self.write().await;
        self.fill_queue().await;
    }

    pub(super) async fn fill_queue(&mut self) {
        let full = async {
            while self.queue.prefetch() < QUEUE {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(DEADLINE, full)
            .await
            .expect("full receive queue");
    }

    /// Read from the socket until its first PING arrived.
    async fn receive_ping(&mut self) {
        let mut input = [0; 1024];
        while !self.codec.has_pending_transmit() {
            let read = tokio::time::timeout(DEADLINE, self.wire.read(&mut input));
            let n = read.await.expect("a PING").unwrap();
            let input = Bytes::copy_from_slice(&input[..n]);
            self.codec.handle_input(input).unwrap();
        }
    }

    /// Take one message as a socket does: a slot comes free only per batch,
    /// here of two, but whoever asks hears of each receive.
    #[cfg(feature = "ws")]
    pub(super) fn receive(&mut self) -> Option<Vec<u8>> {
        self.socket.notes().note(&self.socket_space);
        let message = self.queue.prefetch_and_pop()?;
        if self.queue.is_empty() {
            self.space.notify_changed();
        }

        Some(message.part_slice(0).unwrap().to_vec())
    }

    /// What the queue still holds.
    pub(super) fn read_queue(&mut self) -> Vec<Vec<u8>> {
        let bodies = std::iter::from_fn(|| self.queue.prefetch_and_pop())
            .map(|message| message.part_slice(0).unwrap().to_vec())
            .collect();
        self.space.notify_changed();

        bodies
    }
}

fn limited() -> ConnectionConfig {
    ConnectionConfig::new(Role::Server, SocketType::Pair).max_message_size(1000)
}

fn beating() -> PeerDriverConfig {
    PeerDriverConfig {
        heartbeat_interval: Some(Duration::from_millis(50)),
        heartbeat_timeout: Some(Duration::from_millis(150)),
        ..PeerDriverConfig::default()
    }
}

/// The error waits behind messages that nobody will read. It still has to end
/// the connection, so that the queued sends go to the next peer.
#[tokio::test]
async fn a_closed_socket_acts_on_a_protocol_error_behind_its_full_queue() {
    let mut peer = Peer::start(limited(), PeerDriverConfig::default()).await;
    peer.write_messages_and_an_oversized_one().await;
    peer.close();

    let ended = tokio::time::timeout(DEADLINE, &mut peer.task).await;
    assert!(
        matches!(ended, Ok(Ok(Err(Error::MessageTooLarge { .. })))),
        "{ended:?}"
    );
    assert_eq!(peer.read_queue(), [[0], [1]]);
}

/// The error waits for the other handle, but not once that one is gone too.
#[tokio::test]
async fn a_protocol_error_does_not_wait_for_a_handle_that_goes() {
    let mut peer = Peer::start(limited(), PeerDriverConfig::default()).await;
    let reading = peer.handle.clone();
    peer.write_messages_and_an_oversized_one().await;
    peer.close();
    // Let the driver notice the close and park.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!peer.task.is_finished());

    drop(reading);
    let ended = tokio::time::timeout(Duration::from_secs(8), &mut peer.task).await;
    assert!(
        matches!(ended, Ok(Ok(Err(Error::MessageTooLarge { .. })))),
        "{ended:?}"
    );
}

/// Another handle of a closed socket may read on. It gets every message that
/// came before the error.
#[tokio::test]
async fn a_handle_that_reads_on_gets_every_message_before_a_protocol_error() {
    let mut peer = Peer::start(limited(), PeerDriverConfig::default()).await;
    let _reading = peer.handle.clone();
    peer.write_messages_and_an_oversized_one().await;
    peer.close();

    let mut received = Vec::new();
    let read = async {
        while received.len() < usize::from(MESSAGES) {
            received.extend(peer.read_queue().concat());
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(DEADLINE, read)
        .await
        .expect("messages before the error");
    assert_eq!(received, (0..MESSAGES).collect::<Vec<_>>());

    let ended = tokio::time::timeout(DEADLINE, peer.task).await;
    assert!(
        matches!(ended, Ok(Ok(Err(Error::MessageTooLarge { .. })))),
        "{ended:?}"
    );
}

/// No output is left that could match them. If they waited for the socket, the
/// driver would not notice that the peer is gone.
#[tokio::test(start_paused = true)]
async fn a_draining_publisher_drops_subscriptions() {
    let remote = ConnectionConfig::new(Role::Client, SocketType::Sub);
    let local = ConnectionConfig::new(Role::Server, SocketType::Pub);
    let codecs = ready_connections(remote, local);
    let mut peer = Peer::start_with(codecs, PeerDriverConfig::default()).await;
    let drain = PeerDriverCommand::DrainAndClose { deadline: None };
    peer.commands.send(drain).await.unwrap();
    // More than the mailbox of the socket holds.
    for topic in 0..100_u8 {
        let subscribe = Command::Subscribe(Bytes::from(vec![topic]));
        peer.codec.send_command(&subscribe).unwrap();
    }
    peer.write().await;
    let (_, wire) = tokio::io::duplex(1);
    peer.wire = wire;

    let ended = tokio::time::timeout(Duration::from_secs(1), &mut peer.task).await;
    assert!(matches!(ended, Ok(Ok(Ok(())))), "{ended:?}");
}

/// Neither the full queue nor the messages behind it say that the peer lives.
/// It answers no PING and takes no output.
#[tokio::test]
async fn a_closed_socket_drops_a_silent_peer_behind_its_full_queue() {
    let local = ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut peer = Peer::start(local, beating()).await;
    for sequence in 0..MESSAGES {
        peer.queue_message(vec![sequence]);
    }
    peer.write().await;
    peer.fill_queue().await;
    peer.receive_ping().await;

    let body = Bytes::from(vec![7; 64 * 1024]);
    let output = PeerDriverData::SendMessage(Message::single(body));
    peer.data.send(output).await.unwrap();
    peer.close();

    let ended = tokio::time::timeout(DEADLINE, &mut peer.task).await;
    assert!(matches!(ended, Ok(Ok(Err(Error::Timeout)))), "{ended:?}");
    assert_eq!(peer.read_queue(), [[0], [1]]);
}

/// What a live peer goes on sending belongs to the next socket on the
/// endpoint. The closed one reads a little of it to find a PONG.
#[tokio::test]
async fn a_closed_socket_leaves_most_input_with_its_peer() {
    const FLOOD: usize = 1024 * 1024;

    let local = ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut peer = Peer::start(local, beating()).await;
    peer.receive_ping().await;
    let body = Bytes::from(vec![7; 64 * 1024]);
    let output = PeerDriverData::SendMessage(Message::single(body));
    peer.data.send(output).await.unwrap();
    peer.close();

    for _ in 0..FLOOD / 1000 {
        peer.queue_message(vec![1; 1000]);
    }

    let flood = drain_transmit(&mut peer.codec);
    let mut taken = 0;
    let stalled = Duration::from_millis(500);
    while let Ok(n) = tokio::time::timeout(stalled, peer.wire.write(&flood[taken..])).await {
        taken += n.unwrap();
    }

    assert!(taken < FLOOD / 4, "took {taken} bytes");
    assert!(!peer.task.is_finished());
}

/// The peer may wait for this side to read before it reads itself.
#[tokio::test(start_paused = true)]
async fn a_closed_socket_discards_its_input_once_its_output_is_stuck() {
    let local = ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut peer = Peer::start(local, PeerDriverConfig::default()).await;
    peer.close_with_stuck_output().await;
    for _ in 0..1000 {
        peer.queue_message(vec![1; 1000]);
    }

    let flood = drain_transmit(&mut peer.codec);
    let mut rest = &flood[..];
    let write = peer.wire.write_all_buf(&mut rest);
    let written = tokio::time::timeout(Duration::from_secs(9), write).await;
    assert!(written.is_err(), "the input is for the next socket");
    assert!(peer.abandons_within(Duration::from_secs(2)).await);

    let write = peer.wire.write_all_buf(&mut rest);
    let written = tokio::time::timeout(Duration::from_secs(1), write).await;
    assert!(matches!(written, Ok(Ok(()))), "{written:?}");
    assert!(!peer.task.is_finished(), "the output still waits");
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_takes_output_keeps_its_messages() {
    let local = ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut peer = Peer::start(local, PeerDriverConfig::default()).await;
    peer.close_with_stuck_output().await;

    let mut output = [0; 1000];
    for _ in 0..5 {
        assert!(!peer.abandons_within(Duration::from_secs(9)).await);
        // The driver times its writes by the real clock.
        std::thread::sleep(OUTBOUND_BATCH_TIME);
        peer.wire.read_exact(&mut output).await.unwrap();
    }
    assert!(peer.abandons_within(Duration::from_secs(11)).await);
}

/// Another handle of the closed socket may still receive.
#[tokio::test(start_paused = true)]
async fn a_closed_socket_keeps_its_input_while_a_handle_is_left() {
    let local = ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut peer = Peer::start(local, PeerDriverConfig::default()).await;
    let reading = peer.handle.clone();
    peer.close_with_stuck_output().await;
    assert!(!peer.abandons_within(Duration::from_secs(60)).await);

    drop(reading);
    assert!(!peer.abandons_within(Duration::from_secs(9)).await);
    assert!(peer.abandons_within(Duration::from_secs(2)).await);
}

/// The PING waits behind output. The peer has 10 seconds to take some of it, and
/// each time it does, but only if nothing else ends the socket.
#[tokio::test]
async fn heartbeats_judge_the_peer_of_a_socket_that_lingers_for_ever() {
    let local = || ConnectionConfig::new(Role::Server, SocketType::Pair);
    // The first PING comes after the output.
    let beating = PeerDriverConfig {
        heartbeat_interval: Some(Duration::from_secs(1)),
        ..PeerDriverConfig::default()
    };
    let mut slow = Peer::start(local(), beating).await;
    let mut limited = Peer::start(local(), beating).await;
    slow.socket.linger_forever();
    for peer in [&mut slow, &mut limited] {
        peer.close_with_stuck_output().await;
    }

    let mut output = [0; 1000];
    for _ in 0..3 {
        let ended = tokio::time::timeout(Duration::from_secs(4), &mut slow.task).await;
        assert!(ended.is_err(), "a slow peer was dropped: {ended:?}");
        slow.wire.read_exact(&mut output).await.unwrap();
    }
    let silent = std::time::Instant::now();
    let ended = tokio::time::timeout(DEADLINE, &mut slow.task).await;
    assert!(matches!(ended, Ok(Ok(Err(Error::Timeout)))), "{ended:?}");
    assert!(silent.elapsed() >= Duration::from_secs(9));
    assert!(!limited.task.is_finished(), "its linger is not over");
}

/// The connection has the last output already, and the socket waits only for
/// that. The peer announced how long it is silent at most.
#[tokio::test]
async fn a_silent_peer_does_not_hold_up_the_last_output_for_ever() {
    let local = || ConnectionConfig::new(Role::Server, SocketType::Pair);
    let mut probed = Peer::start(local(), beating()).await;
    let mut announced = Peer::start(local(), PeerDriverConfig::default()).await;
    let ping = Command::Ping {
        ttl_deciseconds: 1,
        context: Bytes::new(),
    };
    announced.codec.send_command(&ping).unwrap();
    announced.write().await;
    for peer in [&mut probed, &mut announced] {
        peer.socket.linger_forever();
        peer.close_with_stuck_output().await;
        let drain = PeerDriverCommand::DrainAndClose { deadline: None };
        peer.commands.send(drain).await.unwrap();
    }

    for peer in [probed, announced] {
        let ended = tokio::time::timeout(DEADLINE, peer.task).await;
        assert!(matches!(ended, Ok(Ok(Err(Error::Timeout)))), "{ended:?}");
    }
}
