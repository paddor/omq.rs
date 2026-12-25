//! Two ROUTER or PEER sockets that connect to each other, and connects whose
//! connection another one with the same identity replaced.

mod test_support;

use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{
    DisconnectReason, Endpoint, Error, Message, MonitorEvent, MonitorStream, Options,
    ReconnectPolicy, RouterHandover, Socket, SocketType,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::Instant;

use test_support::{inproc, ipc_endpoint, tcp_loopback};

const DEADLINE: Duration = Duration::from_secs(60);
const RECONNECT: Duration = Duration::from_millis(20);
/// Longer than any redial takes to start.
const QUIET: Duration = Duration::from_millis(400);
const KINDS: [SocketType; 2] = [SocketType::Router, SocketType::Peer];

fn options(identity: &'static str) -> Options {
    Options::default()
        .identity(Bytes::from_static(identity.as_bytes()))
        .reconnect(ReconnectPolicy::Fixed(RECONNECT))
}

/// Two bound sockets, `a` and `b`, with their endpoints.
async fn bound_pair(
    kind: SocketType,
    configure: impl Fn(Options) -> Options,
) -> [(Socket, Endpoint); 2] {
    let a = Socket::new(kind, configure(options("a")));
    let b = Socket::new(kind, configure(options("b")));
    let to_a = a.bind(tcp_loopback(0)).await.unwrap();
    let to_b = b.bind(tcp_loopback(0)).await.unwrap();

    [(a, to_a), (b, to_b)]
}

/// Send until `to` receives a message. A handover may drop some.
async fn deliver(from: &Socket, to: &Socket, address: &'static str, sender: &str) {
    loop {
        let _ = from.try_send(Message::multipart([address, "ping"]));
        if let Ok(message) = tokio::time::timeout(RECONNECT, to.recv()).await {
            assert_eq!(message.unwrap().part_slice(0), Some(sender.as_bytes()));
            return;
        }
    }
}

/// Wait until `a` and `b` reach each other and neither changes connections.
async fn settle(a: &Socket, b: &Socket) {
    tokio::time::timeout(DEADLINE, async {
        loop {
            deliver(a, b, "b", "a").await;
            deliver(b, a, "a", "b").await;
            let seen = (a.connections_generation(), b.connections_generation());
            tokio::time::sleep(QUIET).await;
            if seen == (a.connections_generation(), b.connections_generation()) {
                break;
            }
        }
    })
    .await
    .expect("the sockets do not stay connected");
}

/// Wait for a handover to another connection.
async fn handover(monitor: &mut MonitorStream) {
    tokio::time::timeout(DEADLINE, async {
        loop {
            if let MonitorEvent::Disconnected {
                reason: DisconnectReason::Handover,
                ..
            } = monitor.recv().await.unwrap()
            {
                break;
            }
        }
    })
    .await
    .expect("no handover");
}

/// Which side's READY a proxy holds back.
#[derive(Clone, Copy, PartialEq)]
enum Held {
    Dialer,
    Listener,
}

/// A TCP proxy to `target` that holds one side's READY until the returned
/// gate is true.
async fn holding_proxy(target: &Endpoint, held: Held) -> (Endpoint, watch::Sender<bool>) {
    let (open, gate) = watch::channel(false);
    let endpoint = proxy(target, move |dialer, address| {
        let gate = |side| (held == side).then(|| gate.clone());
        let gates = [gate(Held::Dialer), gate(Held::Listener)];
        async move {
            let target = TcpStream::connect(address).await?;
            let (from_dialer, to_dialer) = dialer.into_split();
            let (from_target, to_target) = target.into_split();
            let [dialer_gate, listener_gate] = gates;
            tokio::try_join!(
                forward_ready_later(from_dialer, to_target, dialer_gate),
                forward_ready_later(from_target, to_dialer, listener_gate),
            )
        }
    });
    (endpoint.await, open)
}

/// A TCP proxy to `target` that delivers everything `delay` later.
async fn slow_proxy(target: &Endpoint, delay: Duration) -> Endpoint {
    proxy(target, move |dialer, address| async move {
        // SYN, SYN-ACK, and the last ACK along with the dialer's greeting.
        tokio::time::sleep(delay * 3).await;
        let target = TcpStream::connect(address).await?;
        dialer.set_nodelay(true)?;
        target.set_nodelay(true)?;
        let (from_dialer, to_dialer) = dialer.into_split();
        let (from_target, to_target) = target.into_split();
        Ok(tokio::join!(
            forward_slowly(from_dialer, to_target, [Duration::ZERO, delay]),
            forward_slowly(from_target, to_dialer, [delay, delay]),
        ))
    })
    .await
}

async fn proxy<F, T>(target: &Endpoint, relay: F) -> Endpoint
where
    F: Fn(TcpStream, String) -> T + Send + 'static,
    T: Future<Output = std::io::Result<((), ())>> + Send + 'static,
{
    let address = target.to_string().replace("tcp://", "");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((dialer, _)) = listener.accept().await {
            tokio::spawn(relay(dialer, address.clone()));
        }
    });

    tcp_loopback(port)
}

async fn forward_ready_later(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    gate: Option<watch::Receiver<bool>>,
) -> std::io::Result<()> {
    let mut greeting = [0; 64];
    from.read_exact(&mut greeting).await?;
    to.write_all(&greeting).await?;
    if let Some(mut gate) = gate {
        let _ = gate.wait_for(|open| *open).await;
    }

    tokio::io::copy(&mut from, &mut to).await?;
    to.shutdown().await
}

/// `first` delays the first chunk, the greeting. An error ends this direction
/// only: the other one still delivers what is on its way.
async fn forward_slowly(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    [first, delay]: [Duration; 2],
) {
    // An empty chunk is the end.
    let mut chunks = VecDeque::new();
    let mut next_delay = first;
    let mut open = true;
    loop {
        let due = chunks.front().map_or_else(Instant::now, |&(due, _)| due);
        let mut buffer = vec![0; 4096];
        tokio::select! {
            read = from.read(&mut buffer), if open => {
                buffer.truncate(read.unwrap_or(0));
                open = !buffer.is_empty();
                chunks.push_back((Instant::now() + next_delay, buffer));
                next_delay = delay;
            }
            () = tokio::time::sleep_until(due), if !chunks.is_empty() => {
                let (_, chunk) = chunks.pop_front().unwrap();
                if chunk.is_empty() || to.write_all(&chunk).await.is_err() {
                    let _ = to.shutdown().await;
                    return;
                }
            }
        }
    }
}

/// Each side finishes its own connect first, then accepts the other's. That
/// replaces the connection it dialed itself, so both connections end.
async fn check_crossing_connects(kind: SocketType, configure: impl Fn(Options) -> Options) {
    let [(a, to_a), (b, to_b)] = bound_pair(kind, configure).await;
    let (to_b, open_b) = holding_proxy(&to_b, Held::Dialer).await;
    let (to_a, open_a) = holding_proxy(&to_a, Held::Dialer).await;
    let mut monitors = [a.monitor(), b.monitor()];
    a.connect(to_b).await.unwrap();
    b.connect(to_a).await.unwrap();
    a.wait_connected(1, DEADLINE).await.unwrap();
    b.wait_connected(1, DEADLINE).await.unwrap();

    open_a.send(true).unwrap();
    open_b.send(true).unwrap();
    for monitor in &mut monitors {
        handover(monitor).await;
    }
    settle(&a, &b).await;
}

#[tokio::test]
async fn crossing_connects_recover() {
    for kind in KINDS {
        check_crossing_connects(kind, |options| options).await;
    }
}

#[tokio::test]
async fn crossing_connects_recover_when_any_principal_may_take_over() {
    check_crossing_connects(SocketType::Router, |options| Options {
        router_handover: RouterHandover::Replace,
        ..options
    })
    .await;
}

#[tokio::test]
async fn crossing_connects_recover_with_a_stop_on_failed_handshakes() {
    for kind in KINDS {
        check_crossing_connects(kind, |options| Options {
            reconnect_stop_handshake_failed: true,
            ..options
        })
        .await;
    }
}

/// Many pairs at once, so that the connects cross in every order.
async fn check_simultaneous_connects(kind: SocketType, configure: fn(Options) -> Options) {
    let mut pairs = tokio::task::JoinSet::new();
    for _ in 0..30 {
        pairs.spawn(async move {
            let [(a, to_a), (b, to_b)] = bound_pair(kind, configure).await;
            let (to_b, to_a) = tokio::join!(a.connect(to_b), b.connect(to_a));
            to_b.unwrap();
            to_a.unwrap();
            settle(&a, &b).await;
        });
    }
    while let Some(pair) = pairs.join_next().await {
        pair.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_connects_settle_on_one_connection() {
    for kind in KINDS {
        check_simultaneous_connects(kind, |options| options).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_connects_settle_with_the_default_reconnect_policy() {
    check_simultaneous_connects(SocketType::Peer, |options| {
        options.reconnect(ReconnectPolicy::default())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_connects_settle_when_duplicates_are_rejected() {
    check_simultaneous_connects(SocketType::Router, |options| Options {
        router_handover: RouterHandover::Reject,
        ..options
    })
    .await;
}

/// A message here takes longer than the reconnect interval. Redials that start
/// together would cross again and again, for half a minute and more.
async fn check_slow_link(kind: SocketType, configure: fn(Options) -> Options) {
    let mut pairs = tokio::task::JoinSet::new();
    for _ in 0..4 {
        pairs.spawn(async move {
            let [(a, to_a), (b, to_b)] = bound_pair(kind, configure).await;
            let delay = Duration::from_millis(50);
            let to_a = slow_proxy(&to_a, delay).await;
            let to_b = slow_proxy(&to_b, delay).await;
            a.connect(to_b).await.unwrap();
            b.connect(to_a).await.unwrap();
            let settled = tokio::time::timeout(DEADLINE / 4, settle(&a, &b));
            settled.await.expect("the connects keep crossing");
        });
    }
    while let Some(pair) = pairs.join_next().await {
        pair.unwrap();
    }
}

#[tokio::test]
async fn crossing_connects_settle_over_a_slow_link() {
    for kind in KINDS {
        check_slow_link(kind, |options| options).await;
    }
}

#[tokio::test]
async fn crossing_connects_settle_over_a_slow_link_when_duplicates_are_rejected() {
    check_slow_link(SocketType::Router, |options| Options {
        router_handover: RouterHandover::Reject,
        ..options
    })
    .await;
}

/// Two PEER sockets connect to each other, at least one of them over DART.
/// Its worker dials by itself, and only a timeout ends its connections.
#[cfg(feature = "dart")]
async fn check_dart(schemes: [&str; 2]) {
    for later in [Duration::ZERO, QUIET] {
        let [a, b] = ["a", "b"].map(|name| Socket::new(SocketType::Peer, options(name)));
        let [to_a, to_b] = schemes.map(|scheme| format!("{scheme}://127.0.0.1:0"));
        let to_a = a.bind(to_a.as_str()).await.unwrap();
        let to_b = b.bind(to_b.as_str()).await.unwrap();
        a.connect(to_b).await.unwrap();
        tokio::time::sleep(later).await;
        b.connect(to_a).await.unwrap();
        settle(&a, &b).await;
    }
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn mutual_dart_connects_settle() {
    check_dart(["dart", "dart"]).await;
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn mutual_dart_and_tcp_connects_settle() {
    tokio::join!(check_dart(["dart", "tcp"]), check_dart(["tcp", "dart"]));
}

#[tokio::test]
async fn simultaneous_inproc_connects_settle() {
    for kind in KINDS {
        let a = Socket::new(kind, options("a"));
        let b = Socket::new(kind, options("b"));
        let to_a = a.bind(inproc(&format!("mutual-a-{kind:?}"))).await.unwrap();
        let to_b = b.bind(inproc(&format!("mutual-b-{kind:?}"))).await.unwrap();
        let (to_b, to_a) = tokio::join!(a.connect(to_b), b.connect(to_a));
        to_b.unwrap();
        to_a.unwrap();
        settle(&a, &b).await;
    }
}

/// `b` connects back later and disconnects again. `a` still has its connect.
#[tokio::test]
async fn a_connect_outlives_the_connect_that_replaced_it() {
    for kind in KINDS {
        let [(a, to_a), (b, to_b)] = bound_pair(kind, |options| options).await;
        a.connect(to_b).await.unwrap();
        settle(&a, &b).await;

        // `a` finishes the second handshake first and closes the first
        // connection itself.
        let (to_a, open) = holding_proxy(&to_a, Held::Listener).await;
        let mut monitor = a.monitor();
        b.connect(to_a.clone()).await.unwrap();
        handover(&mut monitor).await;
        open.send(true).unwrap();
        settle(&a, &b).await;

        b.disconnect(to_a).await.unwrap();
        settle(&a, &b).await;
    }
}

/// `a` connected to `b`, then `rival` connected to `a` with `b`'s identity.
struct Replaced {
    a: Socket,
    b: Socket,
    rival: Socket,
    to_a: Endpoint,
    to_b: Endpoint,
    /// Events of `a` since the handover.
    monitor: MonitorStream,
}

impl Replaced {
    async fn new(kind: SocketType, configure: impl Fn(Options) -> Options) -> Self {
        let [(a, to_a), (b, to_b)] = bound_pair(kind, configure).await;
        a.connect(to_b.clone()).await.unwrap();
        a.wait_connected(1, DEADLINE).await.unwrap();
        b.wait_connected(1, DEADLINE).await.unwrap();

        let mut monitor = a.monitor();
        let rival = connect_rival(kind, &to_a, &mut monitor).await;
        wait_for_connections(&b, 0).await;

        Self {
            a,
            b,
            rival,
            to_a,
            to_b,
            monitor,
        }
    }
}

/// Connect a socket with `b`'s identity and wait until it replaced the last.
async fn connect_rival(kind: SocketType, to_a: &Endpoint, monitor: &mut MonitorStream) -> Socket {
    let rival = Socket::new(kind, options("b").reconnect(ReconnectPolicy::Disabled));
    rival.connect(to_a.clone()).await.unwrap();
    handover(monitor).await;
    rival.wait_connected(1, DEADLINE).await.unwrap();
    rival
}

async fn wait_for_connections(socket: &Socket, count: usize) {
    test_support::wait_for_connection_count(socket, count, DEADLINE, "connections").await;
}

#[tokio::test]
async fn a_replaced_connect_waits_for_the_connection_that_took_over() {
    for kind in KINDS {
        let mut replaced = Replaced::new(kind, |options| options).await;

        // Dialing now would take the identity back, and so on for ever.
        let early = replaced.b.wait_connected(1, QUIET).await;
        assert!(early.is_err(), "{kind:?} took the identity back");
        while let Ok(event) = replaced.monitor.try_recv() {
            assert!(!matches!(event, MonitorEvent::ConnectDelayed { .. }));
        }
        assert_eq!(replaced.a.connections().await.unwrap().len(), 1);

        replaced.rival.close().await.unwrap();
        settle(&replaced.a, &replaced.b).await;
    }
}

#[tokio::test]
async fn a_replaced_connect_waits_for_the_last_of_several_connections() {
    for kind in KINDS {
        let mut replaced = Replaced::new(kind, |options| options).await;
        let mut rivals = vec![replaced.rival];
        for _ in 0..3 {
            rivals.push(connect_rival(kind, &replaced.to_a, &mut replaced.monitor).await);
        }

        let last = rivals.pop().unwrap();
        for rival in rivals {
            rival.close().await.unwrap();
        }
        let early = replaced.b.wait_connected(1, QUIET).await;
        assert!(early.is_err(), "{kind:?} did not wait for the last one");

        last.close().await.unwrap();
        settle(&replaced.a, &replaced.b).await;
    }
}

/// `disconnect_peer` ends the connection that took over, not the connect.
#[tokio::test]
async fn a_replaced_connect_recovers_after_disconnect_peer() {
    for kind in KINDS {
        let replaced = Replaced::new(kind, |options| options).await;
        let rival = replaced.a.connections().await.unwrap()[0].connection_id;
        replaced.a.disconnect_peer(rival).await.unwrap();
        settle(&replaced.a, &replaced.b).await;
    }
}

/// The application does not receive, so the socket keeps the peer that took
/// over until long after its connection ended.
#[tokio::test]
async fn a_replaced_connect_recovers_while_messages_are_unread() {
    const MESSAGES: usize = 8;
    let configure = |options| Options {
        recv_hwm: 1,
        ..options
    };
    let Replaced { a, b, rival, .. } = Replaced::new(SocketType::Router, configure).await;
    for _ in 0..MESSAGES {
        let message = Message::multipart(["a", "unread"]);
        rival.send(message).await.unwrap();
    }

    rival.close_with_linger(Some(DEADLINE)).await.unwrap();
    b.wait_connected(1, DEADLINE).await.unwrap();
    assert!(a.connections().await.unwrap().iter().any(|peer| peer.ended));
    for _ in 0..MESSAGES {
        let message = tokio::time::timeout(DEADLINE, a.recv()).await.unwrap();
        assert_eq!(message.unwrap().part_slice(1), Some(b"unread".as_slice()));
    }
    settle(&a, &b).await;
}

#[tokio::test]
async fn disconnect_ends_a_replaced_connect() {
    for kind in KINDS {
        let Replaced {
            a, b, rival, to_b, ..
        } = Replaced::new(kind, |options| options).await;

        a.disconnect(to_b.clone()).await.unwrap();
        assert!(matches!(a.disconnect(to_b).await, Err(Error::Unroutable)));
        assert_eq!(a.connections().await.unwrap().len(), 1);

        rival.close().await.unwrap();
        wait_for_connections(&a, 0).await;
        assert!(b.wait_connected(1, QUIET).await.is_err(), "{kind:?} dialed");
    }
}

#[tokio::test]
async fn connect_again_takes_over_from_the_replacing_connection() {
    for kind in KINDS {
        let Replaced {
            a, b, rival, to_b, ..
        } = Replaced::new(kind, |options| options).await;

        a.connect(to_b.clone()).await.unwrap();
        settle(&a, &b).await;
        wait_for_connections(&rival, 0).await;
        assert_eq!(a.connections().await.unwrap().len(), 1);

        // One disconnect ends both connects.
        a.disconnect(to_b).await.unwrap();
        assert!(b.wait_connected(2, QUIET).await.is_err());
        wait_for_connections(&b, 0).await;
    }
}

#[tokio::test]
async fn unbind_keeps_a_replaced_connect() {
    for kind in KINDS {
        let replaced = Replaced::new(kind, |options| options).await;
        replaced.a.unbind(replaced.to_a).await.unwrap();
        replaced.rival.close().await.unwrap();
        settle(&replaced.a, &replaced.b).await;
    }
}

#[tokio::test]
async fn a_replaced_connect_does_not_delay_close() {
    for kind in KINDS {
        for linger in [None, Some(Duration::ZERO), Some(DEADLINE)] {
            let replaced = Replaced::new(kind, |options| options).await;
            replaced
                .a
                .send(Message::multipart(["b", "last"]))
                .await
                .unwrap();
            let close = replaced.a.close_with_linger(linger);
            tokio::time::timeout(DEADLINE / 2, close)
                .await
                .unwrap_or_else(|_| panic!("{kind:?} with {linger:?} does not close"))
                .unwrap();
            if linger != Some(Duration::ZERO) {
                let last = tokio::time::timeout(DEADLINE, replaced.rival.recv()).await;
                let last = last.unwrap().unwrap();
                assert_eq!(last.part_slice(1), Some(b"last".as_slice()));
            }
        }
    }
}

#[tokio::test]
async fn a_replaced_connect_without_reconnects_ends() {
    for kind in KINDS {
        let disabled = |options: Options| options.reconnect(ReconnectPolicy::Disabled);
        let Replaced {
            a, b, rival, to_b, ..
        } = Replaced::new(kind, disabled).await;

        rival.close().await.unwrap();
        wait_for_connections(&a, 0).await;
        assert!(b.wait_connected(1, QUIET).await.is_err(), "{kind:?} dialed");

        a.connect(to_b).await.unwrap();
        settle(&a, &b).await;
    }
}

/// One socket with two connects to the same peer keeps one connection. When
/// that one is disconnected, the other connect takes over.
#[tokio::test]
async fn two_connects_to_one_peer_share_its_identity() {
    for kind in KINDS {
        let [(a, _), (b, first)] = bound_pair(kind, |options| options).await;
        let second = b.bind(ipc_endpoint("two-connects")).await.unwrap();
        let (one, two) = tokio::join!(a.connect(first), a.connect(second));
        one.unwrap();
        two.unwrap();
        settle(&a, &b).await;

        let live = a.connections().await.unwrap()[0].endpoint.clone();
        a.disconnect(live.clone()).await.unwrap();
        settle(&a, &b).await;
        assert_ne!(a.connections().await.unwrap()[0].endpoint, live);
    }
}

/// The peer completes the handshake of the second connect first and closes the
/// first connection. The socket sees that before its own handshake completes.
#[tokio::test]
async fn a_connect_replaced_before_the_handshake_completes_here_stays_replaced() {
    let slow = ReconnectPolicy::Fixed(RECONNECT * 15);
    for kind in KINDS {
        let [(a, _), (b, first)] = bound_pair(kind, |o| o.reconnect(slow)).await;
        let (second, open) = holding_proxy(&first, Held::Listener).await;
        a.connect(first).await.unwrap();
        a.wait_connected(1, DEADLINE).await.unwrap();

        let mut monitors = [a.monitor(), b.monitor()];
        a.connect(second.clone()).await.unwrap();
        handover(&mut monitors[1]).await;
        wait_for_connections(&a, 0).await;
        open.send(true).unwrap();

        settle(&a, &b).await;
        assert_eq!(a.connections().await.unwrap()[0].endpoint, second);
        while let Ok(event) = monitors[1].try_recv() {
            assert!(
                !matches!(event, MonitorEvent::Disconnected { .. }),
                "{event:?}"
            );
        }
    }
}

/// Both connects lose the peer at once. If both dialed at once, one would
/// replace the other's connection, and messages would be lost.
#[tokio::test]
async fn two_connects_to_a_restarted_peer_dial_one_by_one() {
    for kind in KINDS {
        let [(a, first), (b, _)] = bound_pair(kind, |options| options).await;
        let second = a.bind(ipc_endpoint("two-redials")).await.unwrap();
        b.connect(first.clone()).await.unwrap();
        b.connect(second.clone()).await.unwrap();
        settle(&a, &b).await;

        let live = b.connections().await.unwrap()[0].endpoint.clone();
        let mut monitor = b.monitor();
        a.close().await.unwrap();
        for (endpoint, retry_in) in first_redials(&mut monitor).await {
            // The peer does not dial, so its smaller identity does not count.
            let at_once = retry_in < RECONNECT * 2;
            assert_eq!(at_once, endpoint == live, "{endpoint} in {retry_in:?}");
        }

        let a = Socket::new(kind, options("a"));
        a.bind(first).await.unwrap();
        a.bind(second).await.unwrap();
        settle(&a, &b).await;
    }
}

/// `a` refuses the second of two peers with one identity. Once another peer
/// answers there, `a` reaches that one, too.
#[tokio::test]
async fn a_refused_connect_keeps_dialing() {
    let a = Socket::new(
        SocketType::Router,
        Options {
            router_handover: RouterHandover::Reject,
            ..options("a")
        },
    );
    let mut doubles = Vec::new();
    for name in ["double-1", "double-2"] {
        let double = Socket::new(SocketType::Router, options("b"));
        let endpoint = double.bind(ipc_endpoint(name)).await.unwrap();
        a.connect(endpoint.clone()).await.unwrap();
        doubles.push((double, endpoint));
    }

    // The first comes back while the second waits for its next attempt.
    let mut monitor = a.monitor();
    for _ in 0..5 {
        refusal(&mut monitor).await;
        let first = a.connections().await.unwrap()[0].connection_id;
        a.disconnect_peer(first).await.unwrap();
    }
    refusal(&mut monitor).await;

    let first = a.connections().await.unwrap()[0].endpoint.clone();
    let second = doubles.iter().position(|(_, endpoint)| *endpoint != first);
    let (second, endpoint) = doubles.remove(second.unwrap());
    second.close().await.unwrap();
    let c = Socket::new(SocketType::Router, options("c"));
    c.bind(endpoint).await.unwrap();
    let (first, _) = &doubles[0];
    let both = async { tokio::join!(deliver(&a, first, "b", "a"), deliver(&a, &c, "c", "a")) };
    tokio::time::timeout(DEADLINE, both).await.unwrap();
}

/// Wait until a socket fails a handshake.
async fn refusal(monitor: &mut MonitorStream) {
    let refused = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::HandshakeFailed { .. }
        ) {}
    };
    tokio::time::timeout(DEADLINE, refused).await.unwrap();
}

/// `b` keeps the connection it accepted, while `a` takes the new one.
#[tokio::test]
async fn a_connect_back_settles_when_one_side_rejects_duplicates() {
    let a = Socket::new(SocketType::Router, options("a"));
    let reject = Options {
        router_handover: RouterHandover::Reject,
        ..options("b")
    };
    let b = Socket::new(SocketType::Router, reject);
    let to_a = a.bind(tcp_loopback(0)).await.unwrap();
    let to_b = b.bind(tcp_loopback(0)).await.unwrap();
    a.connect(to_b).await.unwrap();
    settle(&a, &b).await;
    b.connect(to_a).await.unwrap();
    settle(&a, &b).await;
}

/// Two endpoints, each with how long the socket waits until it dials again.
async fn first_redials(monitor: &mut MonitorStream) -> [(Endpoint, Duration); 2] {
    let mut next = async || {
        loop {
            if let MonitorEvent::ConnectDelayed {
                endpoint, retry_in, ..
            } = monitor.recv().await.unwrap()
            {
                break (endpoint, retry_in);
            }
        }
    };
    let redials = async {
        let first = next().await;
        loop {
            let second = next().await;
            if second.0 != first.0 {
                break [first, second];
            }
        }
    };
    tokio::time::timeout(DEADLINE, redials).await.unwrap()
}

/// Both ends of the connection have the same identity, so one replaces the
/// other. A list of all nodes of a cluster can contain the node itself.
async fn check_connect_to_itself(kind: SocketType, endpoint: Endpoint) {
    let [(a, to_a), (b, _)] = bound_pair(kind, |options| options).await;
    let mut monitor = a.monitor();
    let itself = a.bind(endpoint).await.unwrap();
    a.connect(itself.clone()).await.unwrap();
    let stopped = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::ConnectStopped { .. }
        ) {}
    };
    tokio::time::timeout(DEADLINE, stopped).await.unwrap();

    b.connect(to_a).await.unwrap();
    settle(&a, &b).await;
    a.disconnect(itself).await.unwrap();
}

#[tokio::test]
async fn a_connect_to_its_own_socket_stops() {
    tokio::join!(
        check_connect_to_itself(SocketType::Router, tcp_loopback(0)),
        check_connect_to_itself(SocketType::Peer, tcp_loopback(0)),
        check_connect_to_itself(SocketType::Router, inproc("itself")),
        check_connect_to_itself(SocketType::Peer, ipc_endpoint("itself")),
    );
}
