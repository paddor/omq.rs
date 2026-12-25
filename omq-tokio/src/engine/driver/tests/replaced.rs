//! A PEER connection whose identity another one takes over.

use super::*;
use crate::engine::receive_cell::ReceiveCell;
use crate::engine::transmit_slot::{PeerTransmitSlot, SlotConfig};
use crate::socket::direct_writer::DirectTcpWriter;
use crate::socket::peer_recv::{PeerReceiver, PeerRecvRoutes, PeerRecvSink};
use crate::socket::recv::{BlockingRecvWaker, SpscHandles};
use std::sync::Mutex;
use tokio::io::AsyncWriteExt;

const QUEUE: usize = 2;
/// More than fits into the queue, so that some messages wait in the driver.
const QUEUED: u8 = 6;
const MESSAGES: u8 = 20;
const DEADLINE: Duration = Duration::from_secs(120);
const CLIENT: Bytes = Bytes::from_static(b"client");

/// When another connection takes over the identity.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    /// The driver waits for input.
    Active,
    /// The driver has not seen its activation yet.
    Activated,
    /// On another thread, while the driver reads its first input.
    Reading,
}

/// What the actor does to hand the identity over.
struct Handover {
    routes: PeerRecvRoutes,
    slot: Arc<PeerTransmitSlot>,
    /// The connection that took over.
    next: Option<PeerRecvSink>,
    during_read: bool,
}

impl Handover {
    fn run(&mut self) {
        let next = self.routes.register(CLIENT, CancellationToken::new());
        self.next = Some(next.unwrap());
        self.slot.mark_dead();
    }
}

/// Runs a [`Handover`] during its first read.
struct HandoverStream(DuplexStream, Arc<Mutex<Handover>>);

struct HandoverReader(tokio::io::ReadHalf<DuplexStream>, Arc<Mutex<Handover>>);

impl DriverStream for HandoverStream {
    type Reader = HandoverReader;
    type Writer = tokio::io::WriteHalf<DuplexStream>;

    fn split(self, _fast_write: bool) -> (Self::Reader, Self::Writer) {
        let (reader, writer) = tokio::io::split(self.0);
        (HandoverReader(reader, self.1), writer)
    }
}

impl AsyncRead for HandoverReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.0).poll_read(cx, buf);
        let mut handover = self.1.lock().unwrap();
        if result.is_ready() && std::mem::take(&mut handover.during_read) {
            handover.run();
        }

        result
    }
}

/// The transmit slot of a `tcp://` connection with the latency profile.
fn latency_slot() -> Arc<PeerTransmitSlot> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let slot = PeerTransmitSlot::with_config(1, SlotConfig::default());
    slot.set_direct_writer(Arc::new(DirectTcpWriter::new(tcp)));
    slot
}

/// For the client and the driver.
fn configs() -> [ConnectionConfig; 2] {
    [
        ConnectionConfig::new(Role::Client, SocketType::Peer).identity(CLIENT),
        ConnectionConfig::new(Role::Server, SocketType::Peer),
    ]
}

/// A driver whose connection is replaced, and its client.
struct Replaced {
    codec: Connection,
    wire: DuplexStream,
    task: DriverTask,
    receiver: Arc<ReceiveCell<PeerReceiver>>,
    handover: Arc<Mutex<Handover>>,
    _commands: mpsc::Sender<PeerDriverCommand>,
    _events: mpsc::Receiver<(u64, PeerEvent)>,
}

impl Replaced {
    async fn start(when: When) -> Self {
        let [client, server] = configs();
        Self::over(ready_connections(client, server), when).await
    }

    /// The codecs of the client and the driver may still have output.
    async fn over((codec, connection): (Connection, Connection), when: When) -> Self {
        let mut handles = SpscHandles::new(BlockingRecvWaker::new(), false);
        let mut routes = handles.init_peer_recv(QUEUE, &omq_proto::Options::default());
        let (stream, wire) = tokio::io::duplex(1024);
        let (commands, inbox) = mpsc::channel(8);
        let (event_out, events) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let sink = RecvSink::Peer(routes.register(CLIENT, cancel.clone()).unwrap());
        let slot = latency_slot();
        let handover = Arc::new(Mutex::new(Handover {
            routes,
            slot: slot.clone(),
            next: None,
            during_read: when == When::Reading,
        }));
        let stream = HandoverStream(stream, handover.clone());
        let driver = ConnectionDriver::new(stream, connection, inbox, event_out, 1, cancel)
            .with_transmit_slot(slot);

        let activation = PeerDriverCommand::ActivateWithRecvSink(Box::new(sink));
        commands.send(activation).await.unwrap();
        if when == When::Activated {
            handover.lock().unwrap().run();
        }
        let task = tokio::spawn(async move { Box::pin(driver.run()).await });
        while commands.capacity() < 8 {
            tokio::task::yield_now().await;
        }
        if when == When::Active {
            handover.lock().unwrap().run();
        }

        Self {
            codec,
            wire,
            task,
            receiver: handles.peer_recv.unwrap(),
            handover,
            _commands: commands,
            _events: events,
        }
    }

    /// The connection that took over.
    fn next(&self) -> PeerRecvSink {
        self.handover.lock().unwrap().next.take().unwrap()
    }

    async fn send(&mut self, body: u8) -> io::Result<()> {
        let message = Message::single(Bytes::from(vec![body; 200]));
        self.codec.send_message(&message).unwrap();
        self.wire.write_all(&drain_transmit(&mut self.codec)).await
    }

    fn try_receive(&self) -> Option<u8> {
        let message = self.receiver.lock().try_recv().ok()?;
        Some(message.part_slice(1).unwrap()[0])
    }

    async fn receive(&self) -> u8 {
        let receive = async {
            loop {
                match self.try_receive() {
                    Some(body) => return body,
                    None => tokio::time::sleep(Duration::from_millis(1)).await,
                }
            }
        };
        tokio::time::timeout(DEADLINE, receive)
            .await
            .expect("a message")
    }

    async fn ended(self) {
        tokio::time::timeout(DEADLINE, self.task)
            .await
            .expect("the driver ends")
            .unwrap()
            .unwrap();
    }
}

/// The client sends more than the queue and the transport hold, and closes.
#[tokio::test(start_paused = true)]
async fn a_replaced_connection_delivers_until_its_client_has_closed() {
    for when in [When::Active, When::Activated] {
        let mut replaced = Replaced::start(when).await;
        let mut next = replaced.next();
        assert!(next.push(Message::from_slice(&[MESSAGES])));

        for body in 0..MESSAGES {
            if body >= QUEUED {
                // The application is slower than any wait for input.
                tokio::time::sleep(Duration::from_secs(60)).await;
                assert_eq!(replaced.receive().await, body - QUEUED);
            }
            replaced.send(body).await.unwrap();
        }
        drop(std::mem::replace(
            &mut replaced.wire,
            tokio::io::duplex(1).0,
        ));

        for body in MESSAGES - QUEUED..MESSAGES {
            assert_eq!(replaced.receive().await, body);
        }
        while next.blocked() {
            next.ready().await;
            assert!(next.retry_pending());
        }
        assert_eq!(replaced.receive().await, MESSAGES);
        replaced.ended().await;
    }
}

/// The driver has read the only input of the client when it finds its transmit
/// slot dead.
#[tokio::test(start_paused = true)]
async fn a_connection_replaced_during_a_read_delivers_that_input() {
    let mut replaced = Replaced::start(When::Reading).await;
    replaced.send(1).await.unwrap();

    assert_eq!(replaced.receive().await, 1);
    replaced.ended().await;
}

/// The driver has not written its READY yet. Without it, the client would not
/// connect until it dials again.
#[tokio::test(start_paused = true)]
async fn a_connection_replaced_during_its_handshake_completes_it() {
    let (mut client, mut server) = configs().map(Connection::new).into();
    let greeting = drain_transmit(&mut server);
    client.handle_input(greeting.into()).unwrap();
    server
        .handle_input(drain_transmit(&mut client).into())
        .unwrap();
    assert!(server.is_ready() && !client.is_ready());

    let mut replaced = Replaced::over((client, server), When::Activated).await;
    let start = tokio::time::Instant::now();
    let mut ready = BytesMut::new();
    replaced.wire.read_buf(&mut ready).await.unwrap();
    replaced.codec.handle_input(ready.freeze()).unwrap();
    assert!(replaced.codec.is_ready());
    assert_eq!(start.elapsed(), Duration::ZERO);

    replaced.send(1).await.unwrap();
    assert_eq!(replaced.receive().await, 1);
    replaced.ended().await;
}

/// The client stays, and goes on sending or not.
#[tokio::test(start_paused = true)]
async fn a_replaced_connection_ends_although_its_client_stays() {
    for sends in [false, true] {
        let mut replaced = Replaced::start(When::Active).await;
        let start = tokio::time::Instant::now();
        while !replaced.task.is_finished() {
            assert!(start.elapsed() < DEADLINE);
            tokio::time::sleep(Duration::from_millis(100)).await;
            if sends {
                let _ = replaced.send(0).await;
            }
            while replaced.try_receive().is_some() {}
        }
        replaced.ended().await;
    }
}

/// Nobody receives any more what a replaced connection waits to deliver.
#[tokio::test(start_paused = true)]
async fn a_replaced_connection_ends_with_its_socket() {
    for full in [false, true] {
        let mut replaced = Replaced::start(When::Active).await;
        for body in 0..if full { QUEUED } else { 1 } {
            replaced.send(body).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!replaced.task.is_finished());

        replaced.handover.lock().unwrap().routes.close_receive();
        let closed = tokio::time::Instant::now();
        replaced.ended().await;
        assert_eq!(closed.elapsed(), Duration::ZERO);
    }
}
