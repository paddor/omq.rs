//! Sockets that end while neither side receives. Each has output for the other
//! one, and their queues are full in both directions.

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Endpoint, Message, MonitorEvent, MonitorStream, Options, Socket, SocketType};

const TIMEOUT: Duration = Duration::from_secs(20);
/// Well below the 10 seconds after which a close gives up its input.
const AT_ONCE: Duration = Duration::from_secs(7);
const HWM: u32 = 8;

/// How a socket ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    /// Nobody can receive any more, but the input is for the next socket on
    /// the endpoint. That ends when the peer takes no output for a while.
    Close,
    /// The received messages go with the last handle, and so does the input.
    Drop,
}

impl End {
    /// How long the output may take. The peer does not receive meanwhile.
    fn limit(self) -> Duration {
        match self {
            Self::Close => TIMEOUT,
            Self::Drop => AT_ONCE,
        }
    }

    fn end(self, socket: Socket) {
        if self == Self::Close {
            tokio::spawn(socket.close());
        }
    }
}

/// Over `shm://`, a message of this size stays in the memory of its sender
/// until the receiver is done with it.
pub(super) fn numbered(number: u32) -> Message {
    let mut body = number.to_be_bytes().to_vec();
    body.resize(1000, 0);
    Message::single(Bytes::from(body))
}

pub(super) fn number_of(message: &Message) -> u32 {
    let body = message.part_bytes(0).unwrap();
    u32::from_be_bytes(body[..4].try_into().unwrap())
}

fn options() -> Options {
    Options::default()
        .linger_forever()
        .send_hwm(HWM)
        .recv_hwm(HWM)
        .send_buffer_size(4096)
        .recv_buffer_size(4096)
}

/// One endpoint for every kind of connection that has queues of its own, which
/// inproc does not. `test` keeps the names apart.
pub(super) fn endpoints(test: &str) -> Vec<Endpoint> {
    let mut endpoints = vec![super::tcp_ep(0)];
    let local = if cfg!(target_os = "linux") {
        ["ipc", "shm"].as_slice()
    } else {
        &[]
    };
    for scheme in local {
        let name = format!("{scheme}://@omq-{scheme}-{test}-{}", std::process::id());
        endpoints.push(name.parse().unwrap());
    }
    #[cfg(feature = "ws")]
    endpoints.push("ws://127.0.0.1:0/".parse().unwrap());
    #[cfg(feature = "dart")]
    endpoints.push("dart://127.0.0.1:0".parse().unwrap());

    endpoints
}

/// DART takes only types with single-part messages.
fn kind_for(endpoint: &Endpoint) -> SocketType {
    match endpoint.scheme() {
        "dart" => SocketType::Channel,
        _ => SocketType::Dealer,
    }
}

/// Run `test` over all endpoints at the same time.
pub(super) async fn over_each<F>(endpoints: Vec<Endpoint>, test: impl Fn(Endpoint) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let tests: Vec<_> = endpoints
        .into_iter()
        .map(|endpoint| tokio::spawn(test(endpoint)))
        .collect();
    for test in tests {
        test.await.unwrap();
    }
}

async fn connected_pair(endpoint: Endpoint, options: Options) -> (Socket, Socket, Endpoint) {
    let kind = kind_for(&endpoint);
    let bound = Socket::new(kind, options.clone());
    let connected = Socket::new(kind, options);
    let endpoint = bound.bind(endpoint).await.unwrap();
    connected.connect(endpoint.clone()).await.unwrap();
    for socket in [&bound, &connected] {
        socket.wait_connected(1, TIMEOUT).await.unwrap();
    }

    (bound, connected, endpoint)
}

/// Send until the peer has taken nothing for a while.
async fn fill(socket: &Socket) -> u32 {
    let mut sent = 0;
    let stalled = Duration::from_millis(500);
    while let Ok(result) = tokio::time::timeout(stalled, socket.send(numbered(sent))).await {
        result.unwrap();
        sent += 1;
    }

    sent
}

pub(super) async fn ended(monitor: &mut MonitorStream) {
    while !matches!(monitor.recv().await, Ok(MonitorEvent::Closed) | Err(_)) {}
}

/// The dialing socket may keep messages that the other one never read. They
/// are for the next socket on the endpoint.
async fn ended_with_a_next_peer(monitor: &mut MonitorStream, endpoint: Endpoint) {
    let alone = tokio::time::timeout(Duration::from_secs(1), ended(monitor));
    if alone.await.is_ok() {
        return;
    }

    let next = Socket::new(kind_for(&endpoint), Options::default());
    while next.bind(endpoint.clone()).await.is_err() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tokio::select! {
        () = ended(monitor) => {}
        () = async { while next.recv().await.is_ok() {} } => {}
    }
}

async fn both_end(endpoint: Endpoint, options: Options, how: End) {
    let scheme = endpoint.scheme();
    let (bound, connected, endpoint) = connected_pair(endpoint, options).await;
    let (mut first, mut second) = (bound.monitor(), connected.monitor());
    fill(&bound).await;
    fill(&connected).await;
    how.end(bound);
    how.end(connected);

    let waited = tokio::time::timeout(how.limit(), ended(&mut first)).await;
    assert!(waited.is_ok(), "{scheme}, {how:?}: the bound socket");
    let ended = ended_with_a_next_peer(&mut second, endpoint);
    let waited = tokio::time::timeout(TIMEOUT, ended).await;
    assert!(waited.is_ok(), "{scheme}, {how:?}: the dialing socket");
}

/// The peer sends before it receives.
async fn one_ends(endpoint: Endpoint, how: End) {
    let scheme = endpoint.scheme();
    let (leaving, peer, _) = connected_pair(endpoint, options()).await;
    let mut monitor = leaving.monitor();
    let output = fill(&leaving).await;
    let queued = fill(&peer).await;
    how.end(leaving);

    let send = async {
        for number in 0..10 * HWM {
            peer.send(numbered(queued + number)).await.unwrap();
        }
    };
    let waited = tokio::time::timeout(how.limit(), send).await;
    assert!(waited.is_ok(), "{scheme}, {how:?}: the peer cannot send");

    for number in 0..output {
        let message = tokio::time::timeout(TIMEOUT, peer.recv()).await;
        let Ok(Ok(message)) = message else {
            panic!("{scheme}, {how:?}: {number} of {output} arrived");
        };
        assert_eq!(number_of(&message), number, "{scheme}, {how:?}");
    }
    let waited = tokio::time::timeout(TIMEOUT, ended(&mut monitor)).await;
    assert!(waited.is_ok(), "{scheme}, {how:?}: everything is sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_dropped_sockets_do_not_wait_for_each_other() {
    let endpoints = endpoints("linger-two-drops");
    over_each(endpoints, |endpoint| {
        both_end(endpoint, options(), End::Drop)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_socket_does_not_hold_up_its_peer() {
    let endpoints = endpoints("linger-one-drop");
    over_each(endpoints, |endpoint| one_ends(endpoint, End::Drop)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_closes_with_full_queues_do_not_wait_for_each_other() {
    let endpoints = endpoints("linger-two-closes");
    over_each(endpoints, |endpoint| {
        both_end(endpoint, options(), End::Close)
    })
    .await;
}

/// The peer is alive, but its PONGs are no sign that it takes output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_closes_with_heartbeats_do_not_wait_for_each_other() {
    let options = options().heartbeat_interval(Duration::from_millis(100));
    let endpoints = endpoints("linger-two-beating");
    over_each(endpoints, |endpoint| {
        both_end(endpoint, options.clone(), End::Close)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_socket_does_not_hold_up_its_peer_for_ever() {
    let endpoints = endpoints("linger-one-close");
    over_each(endpoints, |endpoint| one_ends(endpoint, End::Close)).await;
}
