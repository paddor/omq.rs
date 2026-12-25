use std::sync::{Mutex, mpsc};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use omq_proto::proto::connection::{ConnectionConfig, Role};
use omq_proto::proto::{Command, Connection, SocketType};
use omq_proto::{Endpoint, Message, Options};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::ShmStream;
use crate::{MonitorEvent, MonitorStream, Socket};

const DEADLINE: Duration = Duration::from_secs(10);
/// The publisher's driver stops at a subscription to this prefix.
const HOLD: &[u8] = b"hold";

/// A SUB driven by hand, to send its READY and subscriptions in one write.
struct RawSub {
    stream: ShmStream,
    codec: Connection,
    input: BytesMut,
}

impl RawSub {
    async fn connect(path: &str) -> Self {
        let stream = UnixStream::connect(path).await.unwrap();
        let pool = omq_shm::SendPool::new(8, None);
        Self {
            stream: ShmStream::new(stream, &Options::default(), pool).unwrap(),
            codec: Connection::new(ConnectionConfig::new(Role::Client, SocketType::Sub)),
            input: BytesMut::with_capacity(4096),
        }
    }

    async fn flush(&mut self) {
        let output = self.codec.poll_transmit();
        self.stream.write_all(&output).await.unwrap();
        self.codec.advance_transmit(output.len());
    }

    async fn read(&mut self) {
        assert_ne!(self.stream.read_buf(&mut self.input).await.unwrap(), 0);
        self.codec
            .handle_input(self.input.split().freeze())
            .unwrap();
    }

    /// Complete the handshake with `prefixes` right behind READY.
    async fn subscribe(&mut self, prefixes: &[&'static [u8]]) {
        self.flush().await;
        while !self.codec.is_ready() {
            self.read().await;
        }

        for prefix in prefixes {
            self.codec
                .send_command(&Command::Subscribe(Bytes::from_static(prefix)))
                .unwrap();
        }
        self.flush().await;
    }

    async fn recv(&mut self) -> Message {
        loop {
            if let Some(message) = self.codec.poll_message() {
                return self.stream.conn().decode_received(message).unwrap();
            }
            self.read().await;
        }
    }
}

async fn subscribed(monitor: &mut MonitorStream, wanted: &[u8]) {
    loop {
        if let MonitorEvent::SubscribeReceived { prefix, .. } = monitor.recv().await.unwrap()
            && prefix == wanted
        {
            return;
        }
    }
}

/// A subscription can reach the socket before its driver starts the data
/// plane. What the application publishes from then on is for that subscriber.
async fn publish_before_the_driver_is_active(nodrop: bool) {
    let path = format!("/tmp/omq-shm-early-{}-{nodrop}.sock", std::process::id());
    let endpoint: Endpoint = format!("shm://{path}").parse().unwrap();

    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let options = Options {
        xpub_nodrop: nodrop,
        ..Options::default()
    }
    .subscription_admission(move |request| {
        if request.prefix == HOLD {
            tokio::task::block_in_place(|| held.lock().unwrap().recv().unwrap());
        }
        true
    });
    let publisher = Socket::new(SocketType::Pub, options);
    publisher.bind(endpoint.clone()).await.unwrap();

    let witness = Socket::new(SocketType::Sub, Options::default());
    witness.subscribe("").await.unwrap();
    witness.connect(endpoint).await.unwrap();
    publisher.wait_subscribed(1, DEADLINE).await.unwrap();

    let mut monitor = publisher.monitor();
    let mut early = RawSub::connect(&path).await;
    early.subscribe(&[b"news", HOLD]).await;
    subscribed(&mut monitor, b"news").await;

    // Small bodies are copied into the carrier, larger ones are leased.
    let news = [
        Message::from(format!("news {}", "x".repeat(200))),
        Message::from("news"),
    ];
    for message in &news {
        publisher.send(message.clone()).await.unwrap();
        // Peers of one lane get a publication together.
        assert_eq!(&witness.recv().await.unwrap(), message);
    }

    release.send(()).unwrap();
    for message in &news {
        assert_eq!(&early.recv().await, message);
    }

    publisher.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lossy_publications_reach_a_subscriber_before_its_driver_is_active() {
    let test = publish_before_the_driver_is_active(false);
    tokio::time::timeout(DEADLINE, test).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodrop_publications_reach_a_subscriber_before_its_driver_is_active() {
    let test = publish_before_the_driver_is_active(true);
    tokio::time::timeout(DEADLINE, test).await.unwrap();
}
