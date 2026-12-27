//! Freeing a payload can run code of the application, which may use the same
//! socket: `Bytes::from_owner` drops its owner, and bindings free the buffers
//! of their callers that way. So no socket may drop a message while it holds a
//! lock that a send, a receive or a readiness check needs.

mod test_support;

#[path = "payload_owner/reply.rs"]
mod reply;

use std::fmt::Debug;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use omq_proto::routing::supports_conflate;
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Context, Endpoint, Message, OnMute, Options, Socket, SocketType};
use tokio::sync::mpsc::{Sender, channel};

const DEADLINE: Duration = Duration::from_secs(60);
const MESSAGES: usize = 300;
/// Too long for a message to hold it inline.
const IDENTITY: [u8; 100] = [b'i'; 100];

const KINDS: [(SocketType, SocketType); 14] = [
    (SocketType::Push, SocketType::Pull),
    (SocketType::Dealer, SocketType::Dealer),
    (SocketType::Dealer, SocketType::Router),
    (SocketType::Scatter, SocketType::Gather),
    (SocketType::Pub, SocketType::Sub),
    (SocketType::XPub, SocketType::Sub),
    (SocketType::Radio, SocketType::Dish),
    (SocketType::Router, SocketType::Dealer),
    (SocketType::Peer, SocketType::Peer),
    (SocketType::Client, SocketType::Server),
    (SocketType::Server, SocketType::Client),
    (SocketType::Pair, SocketType::Pair),
    (SocketType::Channel, SocketType::Channel),
    (SocketType::Req, SocketType::Router),
];

/// Uses its sockets when it is dropped.
struct Owner {
    bytes: Vec<u8>,
    sockets: Vec<Socket>,
    /// Ends with the last owner.
    _alive: Sender<()>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        for socket in &self.sockets {
            let _ = socket.send_ready();
            let _ = socket.try_send(message(socket.socket_type(), 10, Bytes::from));
            let _ = socket.try_recv();
        }
    }
}

impl Owner {
    fn payload(bytes: Vec<u8>, sockets: &[Socket], alive: &Sender<()>) -> Bytes {
        Bytes::from_owner(Self {
            bytes,
            sockets: sockets.to_vec(),
            _alive: alive.clone(),
        })
    }
}

/// A message with a body of `len` bytes, in the form that a socket of `kind`
/// sends to its only peer. Each frame of it is made by `frame`.
fn message(kind: SocketType, len: usize, frame: impl Fn(Vec<u8>) -> Bytes) -> Message {
    let body = frame(vec![7; len]);
    match kind {
        SocketType::Router | SocketType::Peer => {
            Message::multipart([frame(IDENTITY.to_vec()), body])
        }
        SocketType::Radio => Message::multipart([Bytes::from_static(b"g"), body]),
        SocketType::Server => Message::single(body).with_routing_id(1),
        _ => Message::single(body),
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Setup {
    Plain,
    DropsOldest,
    #[cfg(feature = "plain")]
    Authenticates,
}

#[derive(Debug, Clone, Copy)]
struct Case {
    scheme: &'static str,
    sender: SocketType,
    receiver: SocketType,
    /// The sender, the receiver.
    conflates: [bool; 2],
    sender_connects: bool,
    latency: bool,
    setup: Setup,
}

/// Every supported pair of sockets, with every combination of conflating ends.
fn cases(scheme: &'static str) -> Vec<Case> {
    let mut cases = Vec::new();
    for (sender, receiver) in KINDS {
        for conflates in [[false, false], [true, false], [false, true], [true, true]] {
            if conflates[0] && !supports_conflate(sender)
                || conflates[1] && !supports_conflate(receiver)
            {
                continue;
            }

            cases.push(Case {
                scheme,
                sender,
                receiver,
                conflates,
                sender_connects: false,
                latency: false,
                setup: Setup::Plain,
            });
        }
    }

    cases
}

/// `cases`, and each of them once more with `change`.
fn also_with(mut cases: Vec<Case>, change: impl Fn(&mut Case)) -> Vec<Case> {
    let mut changed = cases.clone();
    changed.iter_mut().for_each(change);
    cases.extend(changed);
    cases
}

fn new_endpoint(scheme: &str) -> Endpoint {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    match scheme {
        "inproc" => test_support::inproc(&format!("payload-owner-{number}")),
        "ipc" => test_support::ipc_endpoint("payload-owner"),
        "shm" => {
            let name = format!("omq-payload-owner-{}-{number}.sock", std::process::id());
            let path = std::env::temp_dir().join(name);
            format!("shm://{}", path.display()).parse().unwrap()
        }
        scheme => format!("{scheme}://127.0.0.1:0").parse().unwrap(),
    }
}

impl Case {
    fn sender(&self, context: &Context) -> Socket {
        let mut options = Options::default().conflate(self.conflates[0]).send_hwm(10);
        options.xpub_nodrop = true;
        if self.setup == Setup::DropsOldest {
            options.xpub_nodrop = false;
            options = options.on_mute(OnMute::DropOldest);
        }
        if self.latency {
            options.workload_profile = Some(WorkloadProfile::Latency);
        }
        #[cfg(feature = "plain")]
        if self.setup == Setup::Authenticates {
            options = options.plain_client("name", "password");
        }

        context.socket(self.sender, options)
    }

    async fn receiver(&self, context: &Context) -> Socket {
        let options = Options::default()
            .conflate(self.conflates[1])
            .identity(Bytes::from_static(&IDENTITY))
            .recv_hwm(10);
        #[cfg(feature = "plain")]
        let options = if self.setup == Setup::Authenticates {
            options.plain_server(|_| true)
        } else {
            options
        };

        let receiver = context.socket(self.receiver, options);
        match self.receiver {
            SocketType::Sub => receiver.subscribe("").await.unwrap(),
            SocketType::Dish => receiver.join("g").await.unwrap(),
            _ => {}
        }
        receiver
    }

    /// Send to peers that read little and leave in the middle.
    async fn run(self) {
        let context = Context::new();
        let sender = self.sender(&context);
        let (alive, mut last_ended) = channel(1);
        let mut endpoint = None;
        if !self.sender_connects {
            endpoint = Some(sender.bind(new_endpoint(self.scheme)).await.unwrap());
        }

        for round in 0..3 {
            let receiver = self.receiver(&context).await;
            if let Some(endpoint) = &endpoint {
                receiver.connect(endpoint.clone()).await.unwrap();
            } else {
                let bound = receiver.bind(new_endpoint(self.scheme)).await.unwrap();
                sender.connect(bound).await.unwrap();
            }

            sender.wait_connected(1, DEADLINE).await.unwrap();
            self.burst(&sender, receiver, round == 1, &alive).await;
        }

        sender.close().await.unwrap();
        drop(alive);
        assert_eq!(last_ended.recv().await, None);
    }

    /// `use_both`: the payloads use the receiving socket too, as long as it is
    /// open. Otherwise it closes before the last messages.
    async fn burst(&self, sender: &Socket, receiver: Socket, use_both: bool, alive: &Sender<()>) {
        let mut sockets = vec![sender.clone()];
        if use_both {
            sockets.push(receiver.clone());
        }

        for number in 0..MESSAGES {
            let owned = |bytes| Owner::payload(bytes, &sockets, alive);
            let len = [100, 3000, 20_000][number % 3];
            let message = message(self.sender, len, owned);
            if self.setup == Setup::DropsOldest {
                // A `try_send` would leave the message to the caller instead.
                let _ = sender.send(message).await;
            } else {
                let _ = sender.try_send(message);
            }

            if number % 50 == 0 {
                tokio::task::yield_now().await;
                let _ = receiver.try_recv();
            }
            if number == MESSAGES * 2 / 3 && !use_both {
                receiver.clone().close().await.unwrap();
            }
        }

        receiver.close().await.unwrap();
    }
}

fn check(cases: &[Case]) {
    check_each(cases, Case::run);
}

/// Each case has a thread of its own, because a deadlock ends neither the
/// thread nor its runtime.
fn check_each<C, F>(cases: &[C], run: fn(C) -> F)
where
    C: Copy + Debug + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    for cases in cases.chunks(16) {
        let (done, ended) = mpsc::channel();
        for (index, case) in cases.iter().copied().enumerate() {
            let done = done.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(run(case));
                done.send(index).unwrap();
            });
        }

        let deadline = Instant::now() + DEADLINE;
        let mut hanging: Vec<Option<&C>> = cases.iter().map(Some).collect();
        while hanging.iter().any(Option::is_some) {
            let left = deadline.saturating_duration_since(Instant::now());
            let Ok(index) = ended.recv_timeout(left) else {
                let hanging: Vec<_> = hanging.into_iter().flatten().collect();
                panic!("no end, or a panic: {hanging:#?}");
            };
            hanging[index] = None;
        }
    }
}

#[test]
fn a_payload_uses_its_sockets_over_inproc() {
    let cases = also_with(cases("inproc"), |case| case.latency = true);
    check(&also_with(cases, |case| case.sender_connects = true));
}

#[test]
fn a_payload_uses_its_sockets_over_tcp() {
    let cases = also_with(cases("tcp"), |case| case.latency = true);
    check(&also_with(cases, |case| case.sender_connects = true));
}

#[test]
fn a_payload_uses_a_publisher_that_drops_the_oldest_message() {
    let mut cases = [cases("inproc"), cases("tcp")].concat();
    cases.retain(|case| {
        matches!(
            case.sender,
            SocketType::Pub | SocketType::XPub | SocketType::Radio
        )
    });
    for case in &mut cases {
        case.setup = Setup::DropsOldest;
    }
    check(&cases);
}

#[cfg(unix)]
#[test]
fn a_payload_uses_its_sockets_over_ipc() {
    check(&cases("ipc"));
}

#[cfg(target_os = "linux")]
#[test]
fn a_payload_uses_its_sockets_over_shm() {
    check(&cases("shm"));
}

#[cfg(feature = "ws")]
#[test]
fn a_payload_uses_its_sockets_over_ws() {
    check(&cases("ws"));
}

#[cfg(feature = "lz4")]
#[test]
fn a_payload_uses_its_sockets_over_lz4() {
    check(&cases("lz4+tcp"));
}

#[cfg(feature = "dart")]
#[test]
fn a_payload_uses_its_sockets_over_dart() {
    let mut cases = cases("dart");
    cases.retain(|case| {
        omq_proto::dart::supports(case.sender) && omq_proto::dart::supports(case.receiver)
    });
    check(&cases);
}

#[cfg(feature = "plain")]
#[test]
fn a_payload_uses_its_sockets_with_authenticated_peers() {
    let mut cases = cases("tcp");
    for case in &mut cases {
        case.setup = Setup::Authenticates;
    }
    check(&cases);
}
