//! The last handle goes without a close, while received messages wait unread
//! or not. What it has sent still arrives.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TIMEOUT: Duration = Duration::from_secs(20);
/// With the small socket buffers, most of these are still queued at the drop.
const OUTPUT: u32 = 20;
const BODY: usize = 64 * 1024;

fn small_buffers() -> Options {
    Options::default()
        .recv_hwm(4)
        .send_buffer_size(4096)
        .recv_buffer_size(4096)
}

fn partner(kind: SocketType) -> SocketType {
    match kind {
        SocketType::Client => SocketType::Server,
        SocketType::Server => SocketType::Client,
        SocketType::Router | SocketType::Rep => SocketType::Dealer,
        SocketType::XPub => SocketType::XSub,
        same => same,
    }
}

fn numbered(number: u32, size: usize) -> Bytes {
    let mut body = number.to_be_bytes().to_vec();
    body.resize(size, 0);
    body.into()
}

/// A socket that is about to go, and its only peer.
struct Pair {
    kind: SocketType,
    leaving: Socket,
    peer: Socket,
    /// Tells the peer of a CLIENT or a SERVER which connection to use.
    route: Option<u32>,
    /// Size of each message of the output.
    size: usize,
}

impl Pair {
    async fn connect(kind: SocketType, endpoint: Endpoint) -> Self {
        let mut options = Options {
            xpub_nodrop: true,
            ..small_buffers().identity("leaving").linger(TIMEOUT * 2)
        };
        if ROUTED.contains(&kind) {
            options = options.recv_hwm(100_000);
        }
        // A message has to fit into one datagram.
        let size = if endpoint.to_string().starts_with("dart") {
            1000
        } else {
            BODY
        };
        let leaving = Socket::new(kind, options);
        let endpoint = leaving.bind(endpoint).await.unwrap();
        let peer = Socket::new(partner(kind), small_buffers().identity("peer"));
        peer.connect(endpoint).await.unwrap();
        for socket in [&leaving, &peer] {
            socket.wait_connected(1, TIMEOUT).await.unwrap();
        }

        let mut pair = Self {
            kind,
            leaving,
            peer,
            route: None,
            size,
        };
        match kind {
            SocketType::Client => pair.route = learn_route(&pair.leaving, &pair.peer).await,
            SocketType::Server => pair.route = learn_route(&pair.peer, &pair.leaving).await,
            SocketType::XPub => {
                pair.peer.send(Message::single("\x01")).await.unwrap();
                pair.leaving.wait_subscribed(1, TIMEOUT).await.unwrap();
            }
            _ => {}
        }

        pair
    }

    /// What the peer sends to fill the receive queue. It subscribes at an XPUB.
    fn input(&self) -> Message {
        match self.kind {
            SocketType::Client => Message::single("input").with_routing_id(self.route.unwrap()),
            SocketType::Peer => Message::multipart(["leaving", "input"]),
            SocketType::Rep => Message::multipart(["", "input"]),
            _ => Message::single("input"),
        }
    }

    /// The peer sends without end, or subscribes to one topic after the other.
    /// Returns once the full queue holds it up, or after a while if the queue
    /// takes it all.
    async fn flood(&self) -> tokio::task::JoinHandle<()> {
        let sent = Arc::new(AtomicUsize::new(0));
        let (peer, progress) = (self.peer.clone(), sent.clone());
        let input = self.input();
        let subscribes = self.kind == SocketType::XPub;
        let flood = tokio::spawn(async move {
            loop {
                let number = progress.fetch_add(1, Ordering::Relaxed);
                let sent = if subscribes {
                    peer.subscribe(number.to_string()).await
                } else {
                    peer.send(input.clone()).await
                };
                if sent.is_err() {
                    return;
                }
            }
        });

        if ROUTED.contains(&self.kind) {
            tokio::time::sleep(Duration::from_millis(300)).await;
            return flood;
        }

        let stuck = async {
            let mut before = 0;
            while before == 0 || before != sent.load(Ordering::Relaxed) {
                before = sent.load(Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(TIMEOUT, stuck).await.expect("stuck");
        flood
    }

    async fn send_output(&self) {
        for number in 0..OUTPUT {
            let body = numbered(number, self.size);
            let message = match self.kind {
                SocketType::Router | SocketType::Peer => {
                    Message::multipart([Bytes::from_static(b"peer"), body])
                }
                SocketType::Server => Message::single(body).with_routing_id(self.route.unwrap()),
                SocketType::Rep => {
                    self.leaving.recv().await.unwrap();
                    Message::single(body)
                }
                _ => Message::single(body),
            };
            tokio::time::timeout(TIMEOUT, self.leaving.send(message))
                .await
                .unwrap_or_else(|_| panic!("no room for output {number}"))
                .unwrap();
        }
    }
}

/// Sends one message `from` a socket, and returns its route at the other end.
async fn learn_route(from: &Socket, to: &Socket) -> Option<u32> {
    from.send(Message::single("hello")).await.unwrap();
    to.recv().await.unwrap().routing_id()
}

async fn output_survives_a_drop(endpoint: impl Fn() -> Endpoint, kinds: &[SocketType]) {
    for &kind in kinds {
        for flooded in [true, false] {
            // A REP answers only what it receives.
            if kind == SocketType::Rep && !flooded {
                continue;
            }
            let pair = Pair::connect(kind, endpoint()).await;
            let flood = if flooded {
                Some(pair.flood().await)
            } else {
                None
            };
            pair.send_output().await;
            let Pair { leaving, peer, .. } = pair;
            drop(leaving);

            for number in 0..OUTPUT {
                let message = tokio::time::timeout(TIMEOUT, peer.recv()).await;
                let Ok(Ok(message)) = message else {
                    panic!("{kind:?}, flooded {flooded}: {number} of {OUTPUT} arrived");
                };
                let body = message.part_bytes(message.len() - 1).unwrap();
                assert_eq!(body[..4], number.to_be_bytes(), "{kind:?}");
            }
            if let Some(flood) = flood {
                flood.abort();
            }
            peer.close().await.unwrap();
        }
    }
}

/// These receive from the connection directly.
const DIRECT: [SocketType; 4] = [
    SocketType::Dealer,
    SocketType::Pair,
    SocketType::Channel,
    SocketType::Client,
];
const REPLYING: [SocketType; 2] = [SocketType::Rep, SocketType::Server];
/// The socket's actor hands these their messages. It must find the queue gone
/// while the peer still sends, so their queue is a large one.
const ROUTED: [SocketType; 2] = [SocketType::Router, SocketType::XPub];

fn tcp() -> Endpoint {
    super::tcp_ep(0)
}

#[tokio::test]
async fn a_dropped_socket_that_receives_directly_sends_its_output() {
    output_survives_a_drop(tcp, &DIRECT).await;
}

#[tokio::test]
async fn a_dropped_socket_that_replies_sends_its_output() {
    output_survives_a_drop(tcp, &REPLYING).await;
}

#[tokio::test]
async fn a_dropped_peer_socket_sends_its_output() {
    output_survives_a_drop(tcp, &[SocketType::Peer]).await;
}

/// The actor needs a thread of its own to meet the closed queue before it hears
/// that the last handle is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_routing_socket_sends_its_output() {
    output_survives_a_drop(tcp, &ROUTED).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn a_dropped_socket_sends_its_output_over_ws() {
    let endpoint = || "ws://127.0.0.1:0/".parse().unwrap();
    for kinds in [&DIRECT[..], &REPLYING, &[SocketType::Peer], &ROUTED] {
        output_survives_a_drop(endpoint, kinds).await;
    }
}

#[tokio::test]
async fn a_dropped_socket_sends_its_output_over_inproc() {
    for kinds in [&DIRECT[..], &REPLYING, &ROUTED] {
        output_survives_a_drop(|| super::inproc_ep("linger-dropped"), kinds).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_socket_sends_its_output_over_shm() {
    let next = AtomicUsize::new(0);
    let endpoint = || {
        let number = next.fetch_add(1, Ordering::Relaxed);
        let name = format!("shm://@omq-linger-dropped-{number}-{}", std::process::id());
        name.parse().unwrap()
    };
    for kinds in [&DIRECT[..], &REPLYING, &[SocketType::Peer], &ROUTED] {
        output_survives_a_drop(endpoint, kinds).await;
    }
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn a_dropped_socket_sends_its_output_over_dart() {
    let endpoint = || "dart://127.0.0.1:0".parse().unwrap();
    let kinds = [
        SocketType::Client,
        SocketType::Server,
        SocketType::Channel,
        SocketType::Peer,
    ];
    output_survives_a_drop(endpoint, &kinds).await;
}

/// Bytes that the peer sends without end wait unread too.
#[tokio::test]
async fn a_dropped_stream_socket_sends_its_output() {
    let stream = Socket::new(SocketType::Stream, small_buffers().linger(TIMEOUT * 2));
    let Endpoint::Tcp { port, .. } = stream.bind(tcp()).await.unwrap() else {
        unreachable!()
    };
    let peer = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let id = stream.recv().await.unwrap().part_bytes(0).unwrap();
    let (mut reader, mut writer) = peer.into_split();
    let chunk = [7; 10_000];
    let stalled = Duration::from_millis(200);
    while let Ok(written) = tokio::time::timeout(stalled, writer.write(&chunk)).await {
        written.unwrap();
    }

    for number in 0..OUTPUT {
        let message = Message::multipart([id.clone(), numbered(number, BODY)]);
        stream.send(message).await.unwrap();
    }
    drop(stream);

    let mut body = vec![0; BODY];
    for number in 0..OUTPUT {
        let read = tokio::time::timeout(TIMEOUT, reader.read_exact(&mut body)).await;
        assert!(matches!(read, Ok(Ok(_))), "{number} of {OUTPUT}: {read:?}");
        assert_eq!(body[..4], number.to_be_bytes());
    }
}

/// The kernel has all the output, but the peer has read none of it and still
/// sends. A connection that ends with unread input is reset, and the output
/// is gone.
#[tokio::test]
async fn a_closing_stream_socket_leaves_no_input_unread() {
    let options = Options::default()
        .linger(TIMEOUT * 2)
        .recv_buffer_size(4096)
        .send_buffer_size(2 * BODY);
    let stream = Socket::new(SocketType::Stream, options);
    let Endpoint::Tcp { port, .. } = stream.bind(tcp()).await.unwrap() else {
        unreachable!()
    };
    let peer = tokio::net::TcpSocket::new_v4().unwrap();
    peer.set_recv_buffer_size(4096).unwrap();
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let (mut reader, mut writer) = peer.connect(address).await.unwrap().into_split();
    let id = stream.recv().await.unwrap().part_bytes(0).unwrap();
    let flood = tokio::spawn(async move { while writer.write_all(&[7; 10_000]).await.is_ok() {} });

    let message = Message::multipart([id, numbered(1, BODY)]);
    stream.send(message).await.unwrap();
    let closing = tokio::spawn(stream.close());
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut body = Vec::new();
    let read = tokio::time::timeout(TIMEOUT, reader.read_to_end(&mut body)).await;
    assert!(matches!(read, Ok(Ok(BODY))), "{read:?}, {}", body.len());
    flood.abort();
    drop(reader);
    let closed = tokio::time::timeout(TIMEOUT, closing).await;
    closed.expect("the peer is gone").unwrap().unwrap();
}
