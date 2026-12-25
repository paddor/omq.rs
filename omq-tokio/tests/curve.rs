//! CURVE end-to-end integration tests: handshake + per-frame encryption
//! between two omq.rs sockets.

#![cfg(feature = "curve")]

mod test_support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use omq_tokio::endpoint::Host;
use omq_tokio::{
    CurveKeypair, CurvePublicKey, CurveServerOptions, Endpoint, Message, Options, ReconnectPolicy,
    Socket, SocketType,
};

fn tcp_ep(port: u16) -> Endpoint {
    use std::net::{IpAddr, Ipv4Addr};
    Endpoint::Tcp {
        host: Host::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        port,
    }
}

fn url_of(ep: &Endpoint) -> String {
    match ep {
        Endpoint::Tcp { host, port } => format!("{host}:{port}"),
        other => panic!("expected tcp endpoint, got {other:?}"),
    }
}

#[tokio::test]
async fn curve_delivers_messages_at_the_configured_limit() {
    for message in [
        Message::single(Vec::new()),
        Message::single("x"),
        Message::single(vec![42; 4096]),
        Message::multipart([vec![], vec![42; 256]]),
    ] {
        let limit = message.max_message_size_len();
        let keypair = CurveKeypair::generate();
        let public = keypair.public;
        let server = Socket::new(
            SocketType::Pair,
            Options::default()
                .curve_server(keypair)
                .max_message_size(limit),
        );
        let client = Socket::new(
            SocketType::Pair,
            Options::default()
                .curve_client(CurveKeypair::generate(), public)
                .max_message_size(limit),
        );
        let endpoint = server.bind(tcp_ep(0)).await.unwrap();
        client.connect(endpoint).await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            client.send(message.clone()).await.unwrap();
            assert_eq!(server.recv().await.unwrap(), message);
            server.send(message.clone()).await.unwrap();
            assert_eq!(client.recv().await.unwrap(), message);
        })
        .await
        .expect("message at the configured limit was not delivered");

        client.close().await.unwrap();
        server.close().await.unwrap();
    }
}

// Auth tests need a real transport (inproc bypasses the wire codec).
// IPC on Unix, TCP :0 on Windows.
#[cfg(unix)]
fn auth_ep(name: &str) -> Endpoint {
    test_support::ipc_endpoint(&format!("curve-{name}"))
}

#[cfg(not(unix))]
fn auth_ep(_name: &str) -> Endpoint {
    "tcp://127.0.0.1:0".parse().unwrap()
}

#[tokio::test]
async fn curve_refusal_stops_automatic_reconnect() {
    let retry = ReconnectPolicy::Fixed(Duration::from_millis(10));
    check_refusal_ends_connect("refusal-reconnect", Options::default().reconnect(retry)).await;
}

#[tokio::test]
async fn curve_refusal_ends_a_connect_that_never_reconnects() {
    let options = Options::default().reconnect(ReconnectPolicy::Disabled);
    check_refusal_ends_connect("refusal-disabled", options.clone()).await;

    // The policy wins over the option.
    let options = options.reconnect_after_refusal(Duration::from_millis(10));
    check_refusal_ends_connect("refusal-disabled-delay", options).await;
}

/// A refused client with `options` reports the end of its connect, and does
/// not dial again.
async fn check_refusal_ends_connect(name: &str, options: Options) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed = attempts.clone();
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let server = Socket::new(
        SocketType::Router,
        Options::default().curve_server_with_options(
            server_kp,
            CurveServerOptions::default().authenticator(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                false
            }),
        ),
    );

    let endpoint = server.bind(auth_ep(name)).await.unwrap();
    let client = Socket::new(
        SocketType::Dealer,
        options.curve_client(CurveKeypair::generate(), server_pub),
    );
    let mut monitor = client.monitor();
    client.connect(endpoint).await.unwrap();

    let refusal = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let omq_tokio::MonitorEvent::ConnectStopped {
                reason: omq_tokio::DisconnectReason::HandshakeRefused(refusal),
                ..
            } = monitor.recv().await.unwrap()
            {
                break refusal;
            }
        }
    })
    .await
    .expect("no ConnectStopped event");

    assert_eq!(
        refusal.mechanism,
        omq_tokio::proto::greeting::MechanismName::CURVE
    );
    assert_eq!(refusal.status_code(), Some(400));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "refused key retried");
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_key_connects_once_the_server_learns_of_it() {
    let known = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let (allowed, observed) = (known.clone(), attempts.clone());
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let server = Socket::new(
        SocketType::Router,
        Options::default().curve_server_with_options(
            server_kp,
            CurveServerOptions::default().authenticator(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                allowed.load(Ordering::SeqCst)
            }),
        ),
    );
    let endpoint = server.bind(auth_ep("refusal-retry")).await.unwrap();
    // The policy would retry at once: the pause after a refusal is its own.
    let client = Socket::new(
        SocketType::Dealer,
        Options::default()
            .curve_client(CurveKeypair::generate(), server_pub)
            .reconnect(ReconnectPolicy::Fixed(Duration::from_millis(1)))
            .reconnect_after_refusal(Duration::from_millis(200)),
    );
    let mut monitor = client.monitor();
    client.connect(endpoint).await.unwrap();
    client.send(Message::single("queued")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while attempts.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let refused = std::time::Instant::now();
        known.store(true, Ordering::SeqCst);
        let received = server.recv().await.unwrap();
        assert_eq!(received.iter().last().unwrap(), "queued");
        assert!(refused.elapsed() >= Duration::from_millis(100));
    })
    .await
    .unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    while let Ok(Ok(event)) = tokio::time::timeout(Duration::from_millis(10), monitor.recv()).await
    {
        let stopped = matches!(event, omq_tokio::MonitorEvent::ConnectStopped { .. });
        assert!(!stopped, "{event:?}");
    }
    client.close().await.unwrap();
    server.close().await.unwrap();
}

fn handshake_prefix(stream: &[u8]) -> Option<Vec<u8>> {
    let mut off = 64usize;
    for _ in 0..2 {
        let flags = *stream.get(off)?;
        let (hdr, len) = if flags & 0x02 != 0 {
            let raw = stream.get(off + 1..off + 9)?;
            (9usize, u64::from_be_bytes(raw.try_into().ok()?) as usize)
        } else {
            (2usize, *stream.get(off + 1)? as usize)
        };

        off = off.checked_add(hdr)?.checked_add(len)?;
        if stream.len() < off {
            return None;
        }
    }

    Some(stream[..off].to_vec())
}

fn recording_proxy(upstream: String) -> (String, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cap = Arc::new(Mutex::new(Vec::new()));
    let cap_thread = cap.clone();

    std::thread::spawn(move || {
        let (inbound, _) = listener.accept().unwrap();
        let outbound = TcpStream::connect(&upstream).unwrap();
        let (mut c_in, mut s_out) = (inbound.try_clone().unwrap(), outbound.try_clone().unwrap());

        std::thread::spawn(move || {
            let mut buf = [0u8; 8192];
            while let Ok(n) = c_in.read(&mut buf) {
                if n == 0 {
                    break;
                }

                cap_thread.lock().unwrap().extend_from_slice(&buf[..n]);
                if s_out.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
        });

        let (mut s_in, mut c_out) = (outbound, inbound);
        let mut buf = [0u8; 8192];

        while let Ok(n) = s_in.read(&mut buf) {
            if n == 0 || c_out.write_all(&buf[..n]).is_err() {
                break;
            }
        }
    });

    (addr, cap)
}

fn replay(addr: &str, prefix: &[u8]) -> Vec<u8> {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_millis(1500)))
        .unwrap();
    s.write_all(prefix).unwrap();
    let (mut got, mut buf) = (Vec::new(), [0u8; 8192]);
    let deadline = Instant::now() + Duration::from_secs(3);

    while Instant::now() < deadline && got.len() <= 4096 {
        match s.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
        }
    }

    got
}

fn handshake_completed(resp: &[u8]) -> bool {
    resp.len() > 64 + 172 && resp.windows(8).skip(64 + 170).any(|w| w == b"\x07MESSAGE")
}

/// Runs a CURVE PUSH server on its own runtime until `stop_rx` fires.
/// It keeps sending, so any completed handshake yields MESSAGE frames.
fn spawn_curve_push_server(
    server_kp: CurveKeypair,
    stop_rx: mpsc::Receiver<()>,
) -> (std::thread::JoinHandle<()>, String) {
    let (url_tx, url_rx) = mpsc::channel::<String>();
    let server = std::thread::spawn(move || {
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let push =
                    Socket::new(SocketType::Push, Options::default().curve_server(server_kp));
                let ep = push.bind(tcp_ep(0)).await.unwrap();
                url_tx.send(url_of(&ep)).unwrap();

                while stop_rx.try_recv().is_err() {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(100),
                        push.send(Message::single(vec![0xAB; 256])),
                    )
                    .await;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
    });

    (server, url_rx.recv().unwrap())
}

/// Completes one legitimate CURVE handshake through `proxy_addr` and
/// receives one message, so the proxy captures a full HELLO+INITIATE.
fn run_legit_curve_pull(proxy_addr: &str, client_kp: CurveKeypair, server_pub: CurvePublicKey) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let pull = Socket::new(
            SocketType::Pull,
            Options::default().curve_client(client_kp, server_pub),
        );
        let ep: Endpoint = format!("tcp://{proxy_addr}").parse().unwrap();
        pull.connect(ep).await.unwrap();

        tokio::time::timeout(Duration::from_secs(8), pull.recv())
            .await
            .expect("legit handshake timed out")
            .expect("legit handshake failed");
    });
}

/// Controls for the replay harness: a lone greeting, a corrupted INITIATE
/// box, and a corrupted cookie must all fail. Otherwise a rejected verbatim
/// replay would prove nothing.
fn assert_replay_controls_rejected(server_addr: &str, prefix: &[u8]) {
    let greeting_only = replay(server_addr, &prefix[..64]);
    assert!(
        !handshake_completed(&greeting_only),
        "control failed: greeting alone completed handshake"
    );

    // The INITIATE box sits at the end of the prefix.
    let mut bad_box = prefix.to_vec();
    let off = bad_box.len() - 100;
    bad_box[off] ^= 0x01;
    assert!(
        !handshake_completed(&replay(server_addr, &bad_box)),
        "control failed: corrupted INITIATE box was accepted"
    );

    // This offset lands inside the cookie that INITIATE echoes back.
    let mut bad_cookie = prefix.to_vec();
    bad_cookie[268 + 20] ^= 0x01;
    assert!(
        !handshake_completed(&replay(server_addr, &bad_cookie)),
        "control failed: corrupted cookie was accepted"
    );
}

#[test]
fn curve_rejects_captured_hello_initiate_replay() {
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let client_kp = CurveKeypair::generate();

    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let (server, server_addr) = spawn_curve_push_server(server_kp, stop_rx);

    // Record one legitimate handshake through a TCP proxy. The sleep lets
    // the proxy threads copy the last bytes into the capture buffer.
    let (proxy_addr, cap) = recording_proxy(server_addr.clone());
    run_legit_curve_pull(&proxy_addr, client_kp, server_pub);
    std::thread::sleep(Duration::from_millis(200));

    let captured = cap.lock().unwrap().clone();
    let prefix = handshake_prefix(&captured).expect("could not split handshake prefix");
    assert_replay_controls_rejected(&server_addr, &prefix);

    // The replayed INITIATE answers the cookie of an old WELCOME, so the
    // server must refuse it even though every byte was once valid.
    let resp = replay(&server_addr, &prefix);
    let accepted = handshake_completed(&resp);

    let _ = stop_tx.send(());
    let _ = server.join();

    assert!(
        !accepted,
        "verbatim HELLO+INITIATE replay accepted by peer with no key material \
         ({} bytes returned)",
        resp.len()
    );
}

#[tokio::test]
async fn curve_push_pull_roundtrip_over_ipc() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let server = Socket::new(SocketType::Pull, Options::default().curve_server(server_kp));
    let ep = server.bind(auth_ep("push-pull")).await.unwrap();

    let client = Socket::new(
        SocketType::Push,
        Options::default().curve_client(client_kp, server_pub),
    );
    client.connect(ep).await.unwrap();

    client
        .send(Message::single("hello over curve"))
        .await
        .unwrap();
    let m = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.part_bytes(0).unwrap(), &b"hello over curve"[..]);
}

#[tokio::test]
async fn curve_multipart_roundtrip() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let pair_a = Socket::new(SocketType::Pair, Options::default().curve_server(server_kp));
    let ep = pair_a.bind(auth_ep("multipart")).await.unwrap();

    let pair_b = Socket::new(
        SocketType::Pair,
        Options::default().curve_client(client_kp, server_pub),
    );
    pair_b.connect(ep).await.unwrap();

    pair_b
        .send(Message::multipart(["a", "bb", "ccc"]))
        .await
        .unwrap();

    let m = tokio::time::timeout(Duration::from_secs(1), pair_a.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.len(), 3);
    assert_eq!(m.part_bytes(0).unwrap(), &b"a"[..]);
    assert_eq!(m.part_bytes(1).unwrap(), &b"bb"[..]);
    assert_eq!(m.part_bytes(2).unwrap(), &b"ccc"[..]);
}

/// Frames from the large-read threshold up decrypt in the buffer they were
/// read into: pooled bodies, multipart parts, and unbounded bodies past the
/// receive pool's largest buffer.
#[tokio::test]
async fn curve_large_messages_arrive_intact() {
    let body =
        |size: usize, seed: u8| -> Vec<u8> { (0..size).map(|i| (i % 251) as u8 ^ seed).collect() };
    let messages = [
        Message::single(body(256 * 1024, 1)),
        Message::multipart([body(300 * 1024, 2), body(200 * 1024, 3)]),
        Message::single(body(9 * 1024 * 1024, 4)),
        Message::single(body(256 * 1024, 5)),
    ];

    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let pull = Socket::new(SocketType::Pull, Options::default().curve_server(server_kp));
    let ep = pull.bind(tcp_ep(0)).await.unwrap();
    let push = Socket::new(
        SocketType::Push,
        Options::default().curve_client(CurveKeypair::generate(), server_pub),
    );
    push.connect(ep).await.unwrap();

    tokio::time::timeout(Duration::from_secs(30), async {
        for message in &messages {
            push.send(message.clone()).await.unwrap();
            assert_eq!(&pull.recv().await.unwrap(), message);
        }
    })
    .await
    .expect("large CURVE messages were not delivered");

    push.close().await.unwrap();
    pull.close().await.unwrap();
}

#[tokio::test]
async fn curve_wrong_server_key_fails_handshake() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    // Client expects a different server long-term key than what the
    // server actually has -- handshake should fail.
    let wrong_pub = CurveKeypair::generate().public;

    let server = Socket::new(SocketType::Pull, Options::default().curve_server(server_kp));
    let ep = server.bind(auth_ep("wrong-key")).await.unwrap();

    let client = Socket::new(
        SocketType::Push,
        Options::default().curve_client(client_kp, wrong_pub),
    );
    client.connect(ep).await.unwrap();

    // Give the doomed handshake a moment.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // PUSH send blocks waiting for a routable peer that will never
    // arrive (handshake failed); bound it.
    let _ = tokio::time::timeout(
        Duration::from_millis(50),
        client.send(Message::single("ghost")),
    )
    .await;
    let r = tokio::time::timeout(Duration::from_millis(200), server.recv()).await;
    assert!(r.is_err(), "wrong server key must prevent delivery");
}

#[tokio::test]
async fn curve_emits_handshake_succeeded_with_curve_mechanism() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let server = Socket::new(SocketType::Pair, Options::default().curve_server(server_kp));
    let mut mon = server.monitor();
    let ep = server.bind(auth_ep("monitor")).await.unwrap();

    let client = Socket::new(
        SocketType::Pair,
        Options::default().curve_client(client_kp, server_pub),
    );
    client.connect(ep).await.unwrap();

    let mut saw_handshake = false;
    for _ in 0..6 {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(omq_tokio::MonitorEvent::HandshakeSucceeded { peer, .. })) => {
                assert_eq!(peer.zmtp_version, (3, 1));
                saw_handshake = true;
                break;
            }
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    assert!(saw_handshake, "CURVE handshake must complete");
}

#[tokio::test]
async fn curve_authenticator_admits_known_client() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let allowed = client_kp.public.0;

    let saw_callback = Arc::new(AtomicBool::new(false));
    let saw_callback_cb = saw_callback.clone();

    let server = Socket::new(
        SocketType::Pull,
        Options::default().curve_server_with_options(
            server_kp,
            CurveServerOptions::default().authenticator(move |peer| {
                saw_callback_cb.store(true, Ordering::SeqCst);
                peer.public_key == allowed
            }),
        ),
    );

    let ep = server.bind(auth_ep("auth-allow")).await.unwrap();

    let client = Socket::new(
        SocketType::Push,
        Options::default()
            .identity(bytes::Bytes::from_static(b"client-id"))
            .curve_client(client_kp, server_pub),
    );
    client.connect(ep).await.unwrap();

    client.send(Message::single("authed")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.part_bytes(0).unwrap(), &b"authed"[..]);
    assert!(
        saw_callback.load(Ordering::SeqCst),
        "authenticator must run"
    );
}

#[tokio::test]
async fn curve_authenticator_identity_matches_router_message() {
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let auth_identities = Arc::new(Mutex::new(Vec::new()));
    let auth_identities_cb = auth_identities.clone();

    let router = Socket::new(
        SocketType::Router,
        Options::default().curve_server_with_options(
            server_kp,
            CurveServerOptions::default().authenticator(move |peer| {
                if let Some(identity) = &peer.identity {
                    auth_identities_cb.lock().unwrap().push(identity.clone());
                }

                true
            }),
        ),
    );

    let ep = router.bind(auth_ep("auth-router-identity")).await.unwrap();

    let dealer_one = curve_dealer(b"client-one", server_pub);
    dealer_one.connect(ep.clone()).await.unwrap();
    let dealer_two = curve_dealer(b"client-two", server_pub);
    dealer_two.connect(ep).await.unwrap();

    dealer_one.send(Message::single("from-one")).await.unwrap();
    dealer_two.send(Message::single("from-two")).await.unwrap();

    // ROUTER prefixes each message with the peer identity. It must be the
    // same identity the authenticator saw for that peer.
    let mut identities_by_message = Vec::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(Duration::from_secs(1), router.recv())
            .await
            .unwrap()
            .unwrap();
        identities_by_message.push((
            message.part_bytes(1).unwrap().to_vec(),
            message.part_bytes(0).unwrap().to_vec(),
        ));
    }

    identities_by_message.sort_unstable();
    assert_eq!(
        identities_by_message,
        vec![
            (b"from-one".to_vec(), b"client-one".to_vec()),
            (b"from-two".to_vec(), b"client-two".to_vec()),
        ]
    );

    let mut stored_identities = auth_identities.lock().unwrap().clone();
    stored_identities.sort_unstable();
    assert_eq!(
        stored_identities,
        vec![
            bytes::Bytes::from_static(b"client-one"),
            bytes::Bytes::from_static(b"client-two"),
        ]
    );
}

/// CURVE client DEALER with a fresh keypair and a fixed routing identity.
fn curve_dealer(identity: &'static [u8], server_pub: CurvePublicKey) -> Socket {
    Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(identity))
            .curve_client(CurveKeypair::generate(), server_pub),
    )
}

#[tokio::test]
async fn curve_authenticator_rejects_unknown_client() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let server = Socket::new(
        SocketType::Pull,
        Options::default().curve_server_with_options(
            server_kp,
            CurveServerOptions::default().authenticator(|_peer| false),
        ),
    );
    let ep = server.bind(auth_ep("auth-deny")).await.unwrap();

    let client = Socket::new(
        SocketType::Push,
        Options::default().curve_client(client_kp, server_pub),
    );
    client.connect(ep).await.unwrap();

    tokio::time::sleep(Duration::from_millis(200)).await;

    // PUSH send blocks indefinitely without a routable peer; bound it.
    let _ = tokio::time::timeout(
        Duration::from_millis(50),
        client.send(Message::single("denied")),
    )
    .await;
    let r = tokio::time::timeout(Duration::from_millis(200), server.recv()).await;
    assert!(r.is_err(), "rejected client must not deliver any frame");
}

// =====================================================================
// Strategy-bucket coverage: every send strategy must route through a
// CURVE-encrypted connection without surprises. PUSH/PULL covers the
// round-robin bucket above; here: REQ/REP, DEALER/ROUTER (identity),
// PUB/SUB (fan-out subscription-filtered).
// =====================================================================

#[tokio::test]
async fn curve_req_rep() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let rep = Socket::new(SocketType::Rep, Options::default().curve_server(server_kp));
    let ep = rep.bind(auth_ep("req-rep")).await.unwrap();
    let req = Socket::new(
        SocketType::Req,
        Options::default().curve_client(client_kp, server_pub),
    );
    req.connect(ep).await.unwrap();

    req.send(Message::single("q")).await.unwrap();
    let q = tokio::time::timeout(Duration::from_secs(2), rep.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(q.part_bytes(0).unwrap(), &b"q"[..]);
    rep.send(Message::single("a")).await.unwrap();
    let a = tokio::time::timeout(Duration::from_secs(2), req.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.part_bytes(0).unwrap(), &b"a"[..]);
}

/// CURVE REP answers queued requests from several REQ peers in order and
/// keeps empty body parts after the first delimiter.
#[tokio::test]
async fn curve_rep_queued_requests_keep_envelopes_and_empty_parts() {
    const PEERS: usize = 3;
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let rep = Socket::new(SocketType::Rep, Options::default().curve_server(server_kp));
    let ep = rep.bind(tcp_ep(0)).await.unwrap();

    let mut reqs = Vec::with_capacity(PEERS);
    for i in 0..PEERS {
        let req = Socket::new(
            SocketType::Req,
            Options::default().curve_client(CurveKeypair::generate(), server_pub),
        );
        req.connect(ep.clone()).await.unwrap();
        test_support::wait_for_handshake(&req).await;
        req.send(Message::multipart([
            format!("{i}"),
            String::new(),
            "x".into(),
        ]))
        .await
        .unwrap();
        reqs.push(req);
    }

    for _ in 0..PEERS {
        let request = tokio::time::timeout(Duration::from_secs(2), rep.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.len(), 3, "request body {request:?}");
        assert!(request.part_bytes(1).unwrap().is_empty());
        let index = request.part_bytes(0).unwrap();
        rep.send(Message::multipart([index, bytes::Bytes::new()]))
            .await
            .unwrap();
    }

    for (i, req) in reqs.iter().enumerate() {
        let reply = tokio::time::timeout(Duration::from_secs(2), req.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply, Message::multipart([format!("{i}"), String::new()]));
    }
}

#[tokio::test]
async fn curve_dealer_router() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let client_public = *client_kp.public.as_bytes();
    let router = Socket::new(
        SocketType::Router,
        Options::default().curve_server(server_kp),
    );
    let ep = router.bind(auth_ep("dealer-router")).await.unwrap();
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(b"d1"))
            .curve_client(client_kp, server_pub),
    );
    dealer.connect(ep).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    dealer.send(Message::single("hi")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(2), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.part_bytes(0).unwrap(), &b"d1"[..]);
    assert_eq!(m.part_bytes(1).unwrap(), &b"hi"[..]);
    let authentication = &m.sender_identity().unwrap().peer_info().authentication;
    assert_eq!(
        authentication.public_key,
        Some(omq_tokio::PeerPublicKey::Curve(client_public))
    );
    assert!(authentication.user_id.is_none());
    assert_eq!(authentication.metadata, [] as [(String, bytes::Bytes); 0]);
}

#[tokio::test]
async fn curve_pub_sub() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let p = Socket::new(SocketType::Pub, Options::default().curve_server(server_kp));
    let ep = p.bind(auth_ep("pub-sub")).await.unwrap();
    let s = Socket::new(
        SocketType::Sub,
        Options::default().curve_client(client_kp, server_pub),
    );
    s.subscribe("").await.unwrap();
    s.connect(ep).await.unwrap();

    for _ in 0..30 {
        let _ = p.send(Message::single("hello")).await;
        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_millis(50), s.recv()).await {
            assert_eq!(m.part_bytes(0).unwrap(), &b"hello"[..]);
            return;
        }
    }

    panic!("SUB never received over CURVE");
}

#[tokio::test]
async fn curve_pub_keeps_a_burst_below_the_send_hwm() {
    // Lossy fan-out drops only for a subscriber that is send_hwm messages
    // behind, as libzmq does, so a burst below both HWMs arrives whole.
    const BURST: u64 = 5_000;
    const HWM: u32 = 10_000;

    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let p = Socket::new(
        SocketType::Pub,
        Options::default().curve_server(server_kp).send_hwm(HWM),
    );
    let ep = p.bind(tcp_ep(0)).await.unwrap();
    let s = Socket::new(
        SocketType::Sub,
        Options::default()
            .curve_client(CurveKeypair::generate(), server_pub)
            .recv_hwm(HWM),
    );
    s.subscribe("").await.unwrap();
    s.connect(ep).await.unwrap();
    p.wait_subscribed(1, Duration::from_secs(5)).await.unwrap();

    let body = vec![7_u8; 800];
    for seq in 0..BURST {
        let message = Message::multipart([seq.to_be_bytes().to_vec(), body.clone()]);
        p.send(message).await.unwrap();
    }

    for seq in 0..BURST {
        let message = tokio::time::timeout(Duration::from_secs(5), s.recv())
            .await
            .unwrap_or_else(|_| panic!("message {seq} of the burst never arrived"))
            .unwrap();
        assert_eq!(message.part_bytes(0).unwrap(), &seq.to_be_bytes()[..]);
    }
}

#[tokio::test]
async fn curve_pub_drops_for_a_subscriber_that_stopped_reading() {
    // Far more than the HWMs and socket buffers hold: the publisher must
    // drop for the stalled subscriber instead of waiting for it.
    const SENT: usize = 200_000;

    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let p = Socket::new(
        SocketType::Pub,
        Options::default().curve_server(server_kp).send_hwm(100),
    );
    let ep = p.bind(tcp_ep(0)).await.unwrap();
    let s = Socket::new(
        SocketType::Sub,
        Options::default()
            .curve_client(CurveKeypair::generate(), server_pub)
            .recv_hwm(100),
    );
    s.subscribe("").await.unwrap();
    s.connect(ep).await.unwrap();
    p.wait_subscribed(1, Duration::from_secs(5)).await.unwrap();

    let body = vec![7_u8; 1024];
    tokio::time::timeout(Duration::from_secs(30), async {
        for _ in 0..SENT {
            p.send(Message::single(body.clone())).await.unwrap();
        }
    })
    .await
    .expect("PUB waited for a subscriber that stopped reading");
}

#[tokio::test]
async fn curve_reconnects_after_server_restart() {
    // Client holds the server's public key. After the server restarts with
    // the same keypair, the client must re-handshake successfully and
    // resume message delivery.
    use omq_tokio::options::ReconnectPolicy;

    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let server1 = Socket::new(
        SocketType::Pull,
        Options::default().curve_server(server_kp.clone()),
    );
    let ep = server1.bind(tcp_ep(0)).await.unwrap();

    let client = Socket::new(
        SocketType::Push,
        Options {
            reconnect: ReconnectPolicy::Fixed(Duration::from_millis(50)),
            ..Options::default().curve_client(client_kp, server_pub)
        },
    );
    let mut client_mon = client.monitor();
    client.connect(ep.clone()).await.unwrap();
    test_support::wait_for_handshake_on(&mut client_mon).await;

    client.send(Message::single("before")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(2), server1.recv())
        .await
        .expect("first recv timed out")
        .unwrap();
    assert_eq!(&*m.part_bytes(0).unwrap(), b"before");

    // Server restarts with same keypair.
    server1.close().await.unwrap();

    let server2 = Socket::new(SocketType::Pull, Options::default().curve_server(server_kp));
    let mut bound = false;

    for _ in 0..20 {
        if server2.bind(ep.clone()).await.is_ok() {
            bound = true;
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(bound, "server2 failed to bind after server1 closed");

    test_support::wait_for_handshake_on(&mut client_mon).await;
    client.send(Message::single("after")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), server2.recv())
        .await
        .expect("second recv timed out — CURVE reconnect failed")
        .unwrap();
    assert_eq!(&*m.part_bytes(0).unwrap(), b"after");
}
