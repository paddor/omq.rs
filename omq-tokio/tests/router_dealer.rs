//! ROUTER / DEALER integration tests.
//!
//! ROUTER prepends the sender's identity to the received message and
//! routes by looking up the first frame of outgoing messages. DEALER is
//! round-robin over peers (same as Phase 5's PUSH/PULL) and fair-queued
//! on recv.

#[path = "router_dealer/burst.rs"]
mod burst;
#[path = "router_dealer/generated_ids.rs"]
mod generated_ids;
mod test_support;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use omq_tokio::options::WorkloadProfile;
use omq_tokio::{
    DisconnectReason, Endpoint, Error, Message, MonitorEvent, Options, ReconnectPolicy, Socket,
    SocketType,
};

fn inproc_ep(name: &str) -> Endpoint {
    Endpoint::Inproc { name: name.into() }
}

fn record_dealer_round_robin_msg(msg: &Message, seen: &mut HashSet<u32>) {
    assert_eq!(msg.len(), 3);
    assert_eq!(msg.part_bytes(0).unwrap().as_ref(), b"dealer-id");

    let header = msg.part_bytes(1).unwrap();
    let header = std::str::from_utf8(&header).unwrap();
    let seq = header
        .strip_prefix("head-")
        .expect("header prefix")
        .parse::<u32>()
        .expect("header sequence");

    let body = msg.part_bytes(2).unwrap();
    assert_eq!(body.as_ref(), format!("body-{seq}").as_bytes());
    assert!(seen.insert(seq), "duplicate dealer message {seq}");
}

fn drain_dealer_round_robin_msgs(router: &Socket, seen: &mut HashSet<u32>) -> usize {
    let mut count = 0;
    loop {
        match router.try_recv() {
            Ok(msg) => {
                record_dealer_round_robin_msg(&msg, seen);
                count += 1;
            }
            Err(Error::WouldBlock) => return count,
            Err(e) => panic!("router recv failed: {e:?}"),
        }
    }
}

async fn recv_dealer_body_string(dealer: &Socket) -> String {
    let msg = tokio::time::timeout(Duration::from_secs(1), dealer.recv())
        .await
        .expect("DEALER did not receive")
        .unwrap();
    assert_eq!(msg.len(), 1);

    String::from_utf8(msg.part_bytes(0).unwrap().to_vec()).unwrap()
}

fn latency_dealer(identity: &'static [u8]) -> Socket {
    Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(identity))
            .workload_profile(WorkloadProfile::Latency),
    )
}

#[tokio::test]
async fn default_router_drops_full_inproc_messages_without_blocking_other_peers() {
    let endpoint = inproc_ep("router-full-default");
    let router = Socket::new(SocketType::Router, Options::default().send_hwm(1));
    router.bind(endpoint.clone()).await.unwrap();
    let slow = Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(b"slow"))
            .recv_hwm(1),
    );
    let fast = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"fast")),
    );
    slow.connect(endpoint.clone()).await.unwrap();
    fast.connect(endpoint).await.unwrap();
    router
        .wait_connected(2, Duration::from_secs(1))
        .await
        .unwrap();

    for _ in 0..64 {
        router
            .try_send(Message::multipart(["slow", "header", "body"]))
            .expect("default ROUTER must drop messages when a destination is full");
    }

    tokio::time::timeout(
        Duration::from_millis(100),
        router.send(Message::multipart(["slow", "drop"])),
    )
    .await
    .expect("default ROUTER send must not wait for a full destination")
    .unwrap();
    router
        .send(Message::multipart(["fast", "available"]))
        .await
        .unwrap();
    assert_eq!(recv_dealer_body_string(&fast).await, "available");

    let mut received = 0;
    while let Ok(message) = slow.try_recv() {
        assert_eq!(message, Message::multipart(["header", "body"]));
        received += 1;
    }

    assert!(
        received > 0 && received < 64,
        "full queue must drop messages"
    );
    router.close().await.unwrap();
    slow.close().await.unwrap();
    fast.close().await.unwrap();
}

#[tokio::test]
async fn mandatory_router_preserves_full_message_and_resumes_after_drain() {
    use futures::FutureExt;

    let endpoint = inproc_ep("router-full-mandatory");
    let router = Socket::new(
        SocketType::Router,
        Options::default().send_hwm(1).router_mandatory(true),
    );
    router.bind(endpoint.clone()).await.unwrap();
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(b"slow"))
            .recv_hwm(1),
    );
    dealer.connect(endpoint).await.unwrap();
    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .unwrap();
    let message = Message::multipart(["slow", "header", "body"]);
    let mut accepted = 0;

    loop {
        match router.try_send(message.clone()) {
            Ok(()) => {
                accepted += 1;
                assert!(accepted < 64, "bounded destination did not fill");
            }
            Err(omq_tokio::TrySendError::Full(returned)) => {
                assert_eq!(returned, message, "Full must preserve the routing identity");
                break;
            }
            other => panic!("unexpected send result: {other:?}"),
        }
    }

    {
        let waiting = router.send(message);
        tokio::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());

        for _ in 0..accepted {
            assert_eq!(
                dealer.recv().await.unwrap(),
                Message::multipart(["header", "body"])
            );
        }

        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("mandatory ROUTER must resume after its destination drains")
            .unwrap();
    }

    assert_eq!(
        dealer.recv().await.unwrap(),
        Message::multipart(["header", "body"])
    );
    router.close().await.unwrap();
    dealer.close().await.unwrap();
}

#[tokio::test]
async fn router_identity_api_keeps_dealer_body_intact() {
    let endpoint = inproc_ep("router-identity-api");
    let router = Socket::new(
        SocketType::Router,
        Options::default().router_mandatory(true),
    )
    .identity_routing()
    .unwrap();
    router.bind(endpoint.clone()).await.unwrap();
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"dealer-id")),
    );
    dealer.connect(endpoint).await.unwrap();

    dealer
        .send(Message::multipart(["request", "part-2"]))
        .await
        .unwrap();
    let (sender, body) = tokio::time::timeout(Duration::from_secs(1), router.recv_from())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sender.as_ref(), b"dealer-id");
    assert_eq!(body, Message::multipart(["request", "part-2"]));

    router
        .try_send_to(sender, Message::single("reply"))
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), dealer.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, Message::single("reply"));
}

#[tokio::test]
async fn latency_dealer_preserves_multipart_and_large_fallback() {
    let router = Socket::new(SocketType::Router, Options::default());
    let port = test_support::bind_loopback(&router).await;
    let dealer = latency_dealer(b"latency-dealer");
    dealer
        .connect(test_support::tcp_loopback(port))
        .await
        .unwrap();
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .unwrap();

    let large = bytes::Bytes::from(vec![0x5a; 1024 * 1024]);
    dealer
        .send(Message::multipart([
            bytes::Bytes::from_static(b"header"),
            large.clone(),
        ]))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received.len(), 3);
    assert_eq!(received.part_bytes(0).unwrap().as_ref(), b"latency-dealer");
    assert_eq!(received.part_bytes(1).unwrap().as_ref(), b"header");
    assert_eq!(received.part_bytes(2).unwrap(), &large);
}

#[tokio::test]
async fn latency_dealer_round_robins_tcp_peers() {
    let router_a = Socket::new(SocketType::Router, Options::default());
    let router_b = Socket::new(SocketType::Router, Options::default());
    let port_a = test_support::bind_loopback(&router_a).await;
    let port_b = test_support::bind_loopback(&router_b).await;
    let dealer = latency_dealer(b"latency-rr");
    dealer
        .connect(test_support::tcp_loopback(port_a))
        .await
        .unwrap();
    dealer
        .connect(test_support::tcp_loopback(port_b))
        .await
        .unwrap();
    dealer
        .wait_connected(2, Duration::from_secs(1))
        .await
        .unwrap();

    for sequence in 0_u32..20 {
        dealer
            .send(Message::single(sequence.to_le_bytes().to_vec()))
            .await
            .unwrap();
    }

    let mut counts = [0_u32; 2];
    let deadline = Instant::now() + Duration::from_secs(2);

    while counts.iter().sum::<u32>() < 20 {
        counts[0] += drain_count(&router_a);
        counts[1] += drain_count(&router_b);
        assert!(
            Instant::now() < deadline,
            "latency DEALER messages timed out"
        );
        tokio::task::yield_now().await;
    }

    assert_eq!(counts, [10, 10]);
}

/// libzmq peers may declare an identity with a leading zero byte. ROUTER
/// routes by it like any other.
#[tokio::test]
async fn router_routes_a_zero_prefixed_dealer_identity() {
    let router = Socket::new(
        SocketType::Router,
        Options::default().router_mandatory(true),
    );
    let port = test_support::bind_loopback(&router).await;
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"\0\0")),
    );
    dealer
        .connect(test_support::tcp_loopback(port))
        .await
        .unwrap();

    dealer.send(Message::single("ping")).await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), router.recv())
        .await
        .expect("router did not receive the DEALER message")
        .unwrap();
    assert_eq!(request, Message::multipart([&b"\0\0"[..], b"ping"]));

    router
        .send(Message::multipart([&b"\0\0"[..], b"pong"]))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), dealer.recv())
        .await
        .expect("dealer did not receive the ROUTER reply")
        .unwrap();
    assert_eq!(reply, Message::single("pong"));
}

#[tokio::test]
async fn latency_router_can_reply_to_dealer() {
    let router = Socket::new(
        SocketType::Router,
        Options::default().workload_profile(WorkloadProfile::Latency),
    );
    let port = test_support::bind_loopback(&router).await;

    let dealer = latency_dealer(b"latency-router-peer");
    dealer
        .connect(test_support::tcp_loopback(port))
        .await
        .unwrap();
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .unwrap();

    dealer.send(Message::single("ping")).await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), router.recv())
        .await
        .expect("router did not receive latency DEALER message")
        .unwrap();
    assert_eq!(request, Message::multipart(["latency-router-peer", "ping"]));

    router
        .send(Message::multipart(["latency-router-peer", "pong"]))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), dealer.recv())
        .await
        .expect("dealer did not receive latency ROUTER reply")
        .unwrap();
    assert_eq!(reply, Message::single("pong"));
}

fn drain_count(router: &Socket) -> u32 {
    let mut count = 0;
    loop {
        match router.try_recv() {
            Ok(message) => {
                assert_eq!(message.part_bytes(0).unwrap().as_ref(), b"latency-rr");
                count += 1;
            }
            Err(Error::WouldBlock) => return count,
            Err(error) => panic!("latency router receive failed: {error}"),
        }
    }
}

#[tokio::test]
async fn dealer_duplicate_tcp_connect_is_ignored() {
    let router = Socket::new(SocketType::Router, Options::default());
    let port = test_support::bind_loopback(&router).await;
    let ep = test_support::tcp_loopback(port);

    let dealer = Socket::new(SocketType::Dealer, Options::default());
    dealer.connect(ep.clone()).await.unwrap();
    dealer.connect(ep).await.unwrap();

    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see dealer");
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");
    test_support::assert_no_second_connection(&router, "router").await;
    test_support::assert_no_second_connection(&dealer, "dealer").await;

    dealer.send(Message::single("hello")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(1), router.recv())
        .await
        .expect("router did not receive")
        .unwrap();
    assert_eq!(got.part_bytes(1).unwrap(), &b"hello"[..]);
}

#[tokio::test]
async fn tcp_dealer_identity_is_available_on_initial_handshake() {
    let router = Socket::new(SocketType::Router, Options::default());
    let port = test_support::bind_loopback(&router).await;
    let ep = test_support::tcp_loopback(port);

    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default()
            .identity(bytes::Bytes::from_static(b"alice"))
            .reconnect(ReconnectPolicy::Disabled),
    );
    dealer.connect(ep).await.unwrap();

    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see dealer");
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");

    dealer.send(Message::single("hello")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(1), router.recv())
        .await
        .expect("router did not receive")
        .unwrap();
    assert_eq!(got.len(), 2, "DEALER/ROUTER must not add REQ delimiter");
    assert_eq!(got, Message::multipart(["alice", "hello"]));

    router
        .send(Message::multipart(["alice", "pong"]))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), dealer.recv())
        .await
        .expect("dealer did not receive reply")
        .unwrap();
    assert_eq!(reply, Message::single("pong"));
}

fn fixed_identity(identity: &'static [u8]) -> Options {
    Options::default()
        .identity(bytes::Bytes::from_static(identity))
        .reconnect(ReconnectPolicy::Disabled)
}

/// Receives "from-a" and "from-b", in either order, each prefixed with
/// its sender's identity frame and no REQ delimiter.
async fn assert_routed_from_a_and_b(router: &Socket) {
    let mut saw_a = false;
    let mut saw_b = false;

    for _ in 0..2 {
        let msg = tokio::time::timeout(Duration::from_secs(1), router.recv())
            .await
            .expect("router did not receive")
            .unwrap();
        assert_eq!(msg.len(), 2, "DEALER/ROUTER must not add REQ delimiter");

        match (
            msg.part_bytes(0).unwrap().as_ref(),
            msg.part_bytes(1).unwrap().as_ref(),
        ) {
            (b"a", b"from-a") => saw_a = true,
            (b"b", b"from-b") => saw_b = true,
            other => panic!("unexpected routed message: {other:?}"),
        }
    }

    assert!(saw_a, "router did not receive dealer a identity");
    assert!(saw_b, "router did not receive dealer b identity");
}

#[tokio::test]
async fn tcp_router_routes_two_initial_dealer_identities() {
    let router = Socket::new(SocketType::Router, Options::default());
    let port = test_support::bind_loopback(&router).await;
    let ep = test_support::tcp_loopback(port);

    let dealer_a = Socket::new(SocketType::Dealer, fixed_identity(b"a"));
    let dealer_b = Socket::new(SocketType::Dealer, fixed_identity(b"b"));
    dealer_a.connect(ep.clone()).await.unwrap();
    dealer_b.connect(ep).await.unwrap();

    router
        .wait_connected(2, Duration::from_secs(1))
        .await
        .expect("router did not see both dealers");
    dealer_a
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer a did not connect");
    dealer_b
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer b did not connect");

    dealer_a.send(Message::single("from-a")).await.unwrap();
    dealer_b.send(Message::single("from-b")).await.unwrap();
    assert_routed_from_a_and_b(&router).await;

    router
        .send(Message::multipart(["a", "reply-a"]))
        .await
        .unwrap();
    router
        .send(Message::multipart(["b", "reply-b"]))
        .await
        .unwrap();

    let reply_a = tokio::time::timeout(Duration::from_secs(1), dealer_a.recv())
        .await
        .expect("dealer a did not receive reply")
        .unwrap();
    let reply_b = tokio::time::timeout(Duration::from_secs(1), dealer_b.recv())
        .await
        .expect("dealer b did not receive reply")
        .unwrap();
    assert_eq!(reply_a, Message::single("reply-a"));
    assert_eq!(reply_b, Message::single("reply-b"));
}

#[tokio::test]
async fn tcp_req_to_router_uses_empty_delimiter_and_ignores_bad_reply() {
    let router = Socket::new(SocketType::Router, Options::default());
    let port = test_support::bind_loopback(&router).await;
    let ep = test_support::tcp_loopback(port);

    let req = Socket::new(SocketType::Req, Options::default());
    req.connect(ep).await.unwrap();

    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see req");
    req.wait_connected(1, Duration::from_secs(1))
        .await
        .expect("req did not connect");

    req.send(Message::multipart(["A", "B"])).await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), router.recv())
        .await
        .expect("router did not receive req")
        .unwrap();
    assert_eq!(request.len(), 4);
    let identity = request.part_bytes(0).unwrap();
    assert!(!identity.is_empty());
    assert!(request.part_bytes(1).unwrap().is_empty());
    assert_eq!(request.part_bytes(2).unwrap().as_ref(), b"A");
    assert_eq!(request.part_bytes(3).unwrap().as_ref(), b"B");

    router
        .send(Message::multipart([
            identity.clone(),
            bytes::Bytes::from_static(b"bad"),
        ]))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), req.recv())
            .await
            .is_err(),
        "REQ should ignore malformed ROUTER reply"
    );

    router
        .send(Message::multipart([
            identity,
            bytes::Bytes::new(),
            bytes::Bytes::from_static(b"good"),
        ]))
        .await
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(1), req.recv())
        .await
        .expect("req did not receive good reply")
        .unwrap();
    assert_eq!(reply, Message::single("good"));
}

#[tokio::test]
async fn dealer_round_robin_preserves_multipart_messages() {
    const MSGS: u32 = 12;

    let router_a = Socket::new(SocketType::Router, Options::default());
    let port_a = test_support::bind_loopback(&router_a).await;

    let router_b = Socket::new(SocketType::Router, Options::default());
    let port_b = test_support::bind_loopback(&router_b).await;

    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"dealer-id")),
    );
    dealer
        .connect(test_support::tcp_loopback(port_a))
        .await
        .unwrap();
    dealer
        .connect(test_support::tcp_loopback(port_b))
        .await
        .unwrap();

    router_a
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router a did not see dealer");
    router_b
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router b did not see dealer");
    dealer
        .wait_connected(2, Duration::from_secs(1))
        .await
        .expect("dealer did not connect both routers");

    for i in 0..MSGS {
        dealer
            .send(Message::multipart([
                format!("head-{i}"),
                format!("body-{i}"),
            ]))
            .await
            .unwrap();
    }

    let mut seen = HashSet::new();
    let mut count_a = 0;
    let mut count_b = 0;
    let deadline = Instant::now() + Duration::from_secs(2);

    while seen.len() < MSGS as usize {
        count_a += drain_dealer_round_robin_msgs(&router_a, &mut seen);
        count_b += drain_dealer_round_robin_msgs(&router_b, &mut seen);
        assert!(
            Instant::now() < deadline,
            "timed out draining dealer messages: a={count_a}, b={count_b}, seen={seen:?}"
        );
        tokio::task::yield_now().await;
    }

    assert_eq!(seen.len(), MSGS as usize);
    assert!(count_a > 0, "router a received no messages");
    assert!(count_b > 0, "router b received no messages");
}

#[tokio::test]
async fn dealer_fair_queues_first_batch_before_second_batch() {
    const PEERS: usize = 5;

    let ep = inproc_ep("rd-dealer-fair-queue");
    let receiver = Socket::new(SocketType::Dealer, Options::default());
    receiver.bind(ep.clone()).await.unwrap();

    let mut senders = Vec::with_capacity(PEERS);
    for _ in 0..PEERS {
        let sender = Socket::new(SocketType::Dealer, Options::default());
        sender.connect(ep.clone()).await.unwrap();
        senders.push(sender);
    }

    receiver
        .wait_connected(PEERS, Duration::from_secs(1))
        .await
        .expect("receiver did not see all DEALER peers");

    senders[0].send(Message::single("warm-a")).await.unwrap();
    assert_eq!(recv_dealer_body_string(&receiver).await, "warm-a");
    senders[0].send(Message::single("warm-b")).await.unwrap();
    assert_eq!(recv_dealer_body_string(&receiver).await, "warm-b");

    for (idx, sender) in senders.iter().enumerate() {
        sender
            .send(Message::single(format!("first-{idx}")))
            .await
            .unwrap();
    }

    for (idx, sender) in senders.iter().enumerate() {
        sender
            .send(Message::single(format!("second-{idx}")))
            .await
            .unwrap();
    }

    let mut first_batch = HashSet::new();
    for _ in 0..PEERS {
        first_batch.insert(recv_dealer_body_string(&receiver).await);
    }

    let expected_first = (0..PEERS).map(|idx| format!("first-{idx}")).collect();
    assert_eq!(first_batch, expected_first);

    let mut second_batch = HashSet::new();
    for _ in 0..PEERS {
        second_batch.insert(recv_dealer_body_string(&receiver).await);
    }

    let expected_second = (0..PEERS).map(|idx| format!("second-{idx}")).collect();
    assert_eq!(second_batch, expected_second);
}

#[tokio::test]
async fn router_prefixes_identity_on_recv() {
    let ep = inproc_ep("rd-ident");

    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"alice")),
    );
    dealer.connect(ep).await.unwrap();
    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see dealer");
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");

    dealer.send(Message::single("hello")).await.unwrap();

    let got = tokio::time::timeout(Duration::from_millis(500), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, Message::multipart(["alice", "hello"]));
}

#[tokio::test]
async fn router_routes_back_by_identity() {
    let ep = inproc_ep("rd-roundtrip");
    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"bob")),
    );
    dealer.connect(ep).await.unwrap();
    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see dealer");
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");

    dealer.send(Message::single("ping")).await.unwrap();

    let incoming = router.recv().await.unwrap();
    assert_eq!(incoming, Message::multipart(["bob", "ping"]));

    // Reply: [identity, body]. Router strips identity, routes to the peer.
    router
        .send(Message::multipart(["bob", "pong"]))
        .await
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_millis(500), dealer.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, Message::single("pong"));
}

#[tokio::test]
async fn router_mandatory_errors_on_unknown_identity() {
    let ep = inproc_ep("rd-mandatory");
    let router = Socket::new(
        SocketType::Router,
        Options::default().router_mandatory(true),
    );
    router.bind(ep.clone()).await.unwrap();

    let r = router.send(Message::multipart(["ghost", "hello"])).await;
    assert!(matches!(r, Err(omq_tokio::Error::Unroutable)), "got {r:?}");
}

#[tokio::test]
async fn router_silently_drops_unknown_identity_by_default() {
    let ep = inproc_ep("rd-silent");
    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    // Default router_mandatory = false: send to ghost succeeds but routes
    // nowhere.
    router
        .send(Message::multipart(["ghost", "hello"]))
        .await
        .unwrap();
}

#[tokio::test]
async fn router_handles_identity_churn_without_growth() {
    // Issue #190 analogue: reconnect with same identity repeatedly. The
    // identity-to-peer map must not grow unbounded.
    let ep = inproc_ep("rd-churn");
    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    for _ in 0..10 {
        let dealer = Socket::new(
            SocketType::Dealer,
            Options::default().identity(bytes::Bytes::from_static(b"worker-1")),
        );
        dealer.connect(ep.clone()).await.unwrap();
        dealer
            .wait_connected(1, Duration::from_secs(1))
            .await
            .expect("dealer did not connect");
        dealer.send(Message::single("ping")).await.unwrap();
        let m = router.recv().await.unwrap();
        assert_eq!(m.part_bytes(1).unwrap().as_ref(), b"ping");
        dealer.close().await.unwrap();
        test_support::wait_for_connection_count(
            &router,
            0,
            Duration::from_secs(1),
            "router identity churn disconnect",
        )
        .await;
    }

    // Final dealer connects and exchanges one message; routing still works.
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"worker-1")),
    );
    dealer.connect(ep).await.unwrap();
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");
    dealer.send(Message::single("final")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_millis(500), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.part_bytes(1).unwrap(), &b"final"[..]);
}

#[tokio::test]
async fn router_assigns_identity_for_peers_without_one() {
    // A DEALER without an explicit identity still gets routed: we
    // auto-generate a stable per-connection identity on the ROUTER side.
    let ep = inproc_ep("rd-auto");
    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    let dealer = Socket::new(SocketType::Dealer, Options::default());
    dealer.connect(ep).await.unwrap();
    router
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("router did not see dealer");
    dealer
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer did not connect");

    dealer.send(Message::single("anon")).await.unwrap();

    let got = router.recv().await.unwrap();
    assert_eq!(got.len(), 2);
    // The identity is opaque; we just care it's non-empty and we can
    // route a reply back through it.
    let identity = got.part_bytes(0).unwrap();
    assert!(!identity.is_empty());

    router
        .send(Message::multipart([
            identity.clone(),
            bytes::Bytes::from_static(b"reply"),
        ]))
        .await
        .unwrap();

    let reply = tokio::time::timeout(Duration::from_millis(500), dealer.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, Message::single("reply"));
}

// --- Handover tests ---

#[tokio::test]
async fn router_handover_evicts_old_peer() {
    let ep = inproc_ep("rd-handover");
    let router = Socket::new(SocketType::Router, Options::default());
    router.bind(ep.clone()).await.unwrap();

    let no_reconnect = Options::default()
        .identity(bytes::Bytes::from_static(b"alpha"))
        .reconnect(ReconnectPolicy::Disabled);

    let dealer_a = Socket::new(SocketType::Dealer, no_reconnect.clone());
    dealer_a.connect(ep.clone()).await.unwrap();
    dealer_a
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer a did not connect");

    dealer_a.send(Message::single("hello")).await.unwrap();
    let got = router.recv().await.unwrap();
    assert_eq!(got, Message::multipart(["alpha", "hello"]));

    router
        .send(Message::multipart(["alpha", "reply-1"]))
        .await
        .unwrap();
    let r = tokio::time::timeout(Duration::from_millis(500), dealer_a.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r, Message::single("reply-1"));

    let dealer_b = Socket::new(SocketType::Dealer, no_reconnect);
    dealer_b.connect(ep).await.unwrap();
    dealer_b
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("dealer b did not connect");

    dealer_b.send(Message::single("world")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_millis(500), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, Message::multipart(["alpha", "world"]));

    router
        .send(Message::multipart(["alpha", "reply-2"]))
        .await
        .unwrap();
    let r = tokio::time::timeout(Duration::from_millis(500), dealer_b.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r, Message::single("reply-2"));

    let r = tokio::time::timeout(Duration::from_millis(100), dealer_a.recv()).await;
    assert!(r.is_err(), "dealer_a should not receive after handover");
}

/// A handover must not leave the identity without a route. A sender on
/// another thread would get `Unroutable` under `router_mandatory`, though
/// the old and the new connection are both alive at that moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_handover_keeps_the_identity_routable() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let ep = inproc_ep("rd-handover-gap");
    let router = Socket::new(
        SocketType::Router,
        Options::default().router_mandatory(true),
    );
    let mut mon = router.monitor();
    router.bind(ep.clone()).await.unwrap();

    let options = Options::default()
        .identity(bytes::Bytes::from_static(b"gamma"))
        .reconnect(ReconnectPolicy::Disabled);
    let mut current = Socket::new(SocketType::Dealer, options.clone());
    current.connect(ep.clone()).await.unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), mon.recv()).await {
            Ok(Ok(MonitorEvent::HandshakeSucceeded { .. })) => break,
            Ok(Ok(_)) => {}
            other => panic!("expected HandshakeSucceeded, got {other:?}"),
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let sender = std::thread::spawn({
        let (router, stop) = (router.clone(), stop.clone());
        move || {
            let mut unroutable = 0_usize;
            // Relaxed: a plain stop flag.
            while !stop.load(Ordering::Relaxed) {
                // A full queue is fine; only a missing route counts.
                if let Err(omq_tokio::TrySendError::Error(Error::Unroutable)) =
                    router.try_send(Message::multipart(["gamma", "x"]))
                {
                    unroutable += 1;
                }
            }
            unroutable
        }
    });

    for _ in 0..200 {
        let next = Socket::new(SocketType::Dealer, options.clone());
        next.connect(ep.clone()).await.unwrap();
        loop {
            match tokio::time::timeout(Duration::from_secs(5), mon.recv()).await {
                Ok(Ok(MonitorEvent::Disconnected {
                    reason: DisconnectReason::Handover,
                    ..
                })) => break,
                Ok(Ok(_)) => {}
                other => panic!("expected Disconnected(Handover), got {other:?}"),
            }
        }
        current = next;
    }
    stop.store(true, Ordering::Relaxed);
    let unroutable = sender.join().unwrap();
    drop(current);
    assert_eq!(unroutable, 0, "sends found no route during a handover");
}

#[tokio::test]
async fn router_handover_monitor_event() {
    let ep = inproc_ep("rd-handover-mon");
    let router = Socket::new(SocketType::Router, Options::default());
    let mut mon = router.monitor();
    router.bind(ep.clone()).await.unwrap();

    let no_reconnect = Options::default()
        .identity(bytes::Bytes::from_static(b"beta"))
        .reconnect(ReconnectPolicy::Disabled);

    let dealer_a = Socket::new(SocketType::Dealer, no_reconnect.clone());
    dealer_a.connect(ep.clone()).await.unwrap();

    // Wait for first handshake.
    loop {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(MonitorEvent::HandshakeSucceeded { .. })) => break,
            Ok(Ok(_)) => {}
            other => panic!("expected HandshakeSucceeded, got {other:?}"),
        }
    }

    let dealer_b = Socket::new(SocketType::Dealer, no_reconnect);
    dealer_b.connect(ep).await.unwrap();

    // Drain until we see Disconnected(Handover).
    let mut found = false;
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(MonitorEvent::Disconnected { reason, .. })) => {
                assert_eq!(reason, DisconnectReason::Handover);
                found = true;
                break;
            }
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    assert!(found, "must see Disconnected(Handover) for old peer");
}

#[tokio::test]
async fn router_handover_auto_identity_no_collision() {
    let ep = inproc_ep("rd-handover-auto");
    let router = Socket::new(SocketType::Router, Options::default());
    let mut mon = router.monitor();
    router.bind(ep.clone()).await.unwrap();

    let d1 = Socket::new(SocketType::Dealer, Options::default());
    d1.connect(ep.clone()).await.unwrap();

    let d2 = Socket::new(SocketType::Dealer, Options::default());
    d2.connect(ep).await.unwrap();
    router
        .wait_connected(2, Duration::from_secs(1))
        .await
        .expect("router did not see both dealers");

    d1.send(Message::single("a")).await.unwrap();
    d2.send(Message::single("b")).await.unwrap();

    let m1 = tokio::time::timeout(Duration::from_millis(500), router.recv())
        .await
        .unwrap()
        .unwrap();
    let m2 = tokio::time::timeout(Duration::from_millis(500), router.recv())
        .await
        .unwrap()
        .unwrap();

    assert_ne!(
        m1.part_bytes(0).unwrap(),
        m2.part_bytes(0).unwrap(),
        "auto-generated identities must differ"
    );

    // No Disconnected events should have appeared.
    let evt = tokio::time::timeout(Duration::from_millis(100), mon.recv()).await;
    // Drain any non-disconnect events; assert no Disconnected.
    if let Ok(Ok(e)) = evt {
        assert!(
            !matches!(e, MonitorEvent::Disconnected { .. }),
            "unexpected Disconnected: {e:?}"
        );
    }
}

/// Only ROUTER and PEER route by the peer's identity, so only they hand an
/// identity over. SERVER and REP keep every peer: two clients with one
/// identity would otherwise evict each other on every reconnect.
#[tokio::test]
async fn server_and_rep_keep_peers_that_share_an_identity() {
    for (kind, peer_kind) in [
        (SocketType::Server, SocketType::Client),
        (SocketType::Rep, SocketType::Req),
    ] {
        let ep = inproc_ep(&format!("shared-identity-{kind:?}"));
        let server = Socket::new(kind, Options::default());
        let mut mon = server.monitor();
        server.bind(ep.clone()).await.unwrap();

        let options = Options::default().identity(bytes::Bytes::from_static(b"cli"));
        let client_a = Socket::new(peer_kind, options.clone());
        let client_b = Socket::new(peer_kind, options);
        client_a.connect(ep.clone()).await.unwrap();
        client_b.connect(ep).await.unwrap();
        server
            .wait_connected(2, Duration::from_secs(5))
            .await
            .expect("the second client replaced the first");

        // Each client still gets the reply to its own request.
        for (client, body) in [(&client_a, "from-a"), (&client_b, "from-b")] {
            client.send(Message::single(body)).await.unwrap();
            let request = tokio::time::timeout(Duration::from_secs(5), server.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(request.part_bytes(0).unwrap().as_ref(), body.as_bytes());
            let reply = match request.routing_id() {
                Some(routing_id) => Message::single(body).with_routing_id(routing_id),
                None => Message::single(body),
            };
            server.send(reply).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(5), client.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reply.part_bytes(0).unwrap().as_ref(), body.as_bytes());
        }

        while let Ok(event) = mon.try_recv() {
            assert!(
                !matches!(event, MonitorEvent::Disconnected { .. }),
                "{kind:?} dropped a peer: {event:?}"
            );
        }
    }
}

#[tokio::test]
async fn handshake_progresses_while_router_receive_is_full() {
    let mut transports = vec!["tcp", "inproc"];
    if cfg!(feature = "ws") {
        transports.push("ws");
    }

    for transport in transports {
        let router = Socket::new(
            SocketType::Router,
            Options::default().recv_hwm(1).linger(Duration::ZERO),
        );
        let endpoint = router.bind("tcp://127.0.0.1:0").await.unwrap();
        let busy = Socket::new(
            SocketType::Dealer,
            Options::default().send_hwm(2048).linger(Duration::ZERO),
        );
        busy.connect(endpoint.clone()).await.unwrap();
        router
            .wait_connected(1, Duration::from_secs(2))
            .await
            .unwrap();
        busy.wait_connected(1, Duration::from_secs(2))
            .await
            .unwrap();

        for _ in 0..1024 {
            busy.send(Message::single("backlog")).await.unwrap();
        }

        // Allow the actor to fill its receive pipe and retain a pending item.
        // No application receive frees capacity before the second handshake.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let endpoint = if transport == "tcp" {
            endpoint
        } else {
            let name = if transport == "inproc" {
                format!("inproc://actor-control-full-{}", std::process::id())
            } else {
                "ws://127.0.0.1:0".to_owned()
            };

            router.bind(name).await.unwrap()
        };

        let newcomer = Socket::new(
            SocketType::Dealer,
            Options::default().linger(Duration::ZERO),
        );
        newcomer.connect(endpoint).await.unwrap();

        router
            .wait_connected(2, Duration::from_secs(1))
            .await
            .unwrap_or_else(|error| {
                panic!("{transport} handshake stranded by receive backlog: {error}")
            });

        newcomer.close().await.unwrap();
        busy.close().await.unwrap();
        router.close().await.unwrap();
    }
}

async fn probe_precedes_data(endpoint: &str, kind: SocketType, enabled: bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Socket::new(SocketType::Router, Options::default().identity("server"));
        let endpoint = router.bind(endpoint).await.unwrap();
        let options = Options {
            probe_router: enabled,
            ..Options::default().identity("client")
        };
        let client = Socket::new(kind, options);
        client.connect(endpoint).await.unwrap();
        client
            .wait_connected(1, Duration::from_secs(3))
            .await
            .unwrap();
        let body = if kind == SocketType::Router {
            Message::multipart([b"server".as_slice(), b"body".as_slice()])
        } else {
            Message::single("body")
        };
        client.send(body).await.unwrap();
        if enabled {
            let probe = router.recv().await.unwrap();
            assert_eq!(probe.len(), 2);
            assert_eq!(probe.part_slice(0).unwrap(), b"client");
            assert_eq!(probe.part_slice(1).unwrap(), b"");
        }
        let message = router.recv().await.unwrap();
        assert_eq!(message.part_slice(0).unwrap(), b"client");
        assert_eq!(message.part_slice(message.len() - 1).unwrap(), b"body");
        client.close().await.unwrap();
        router.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn routing_probes_precede_application_data_inproc() {
    for kind in [SocketType::Req, SocketType::Dealer, SocketType::Router] {
        for enabled in [false, true] {
            probe_precedes_data("inproc://routing-probe-order", kind, enabled).await;
        }
    }
}

#[tokio::test]
async fn routing_probes_precede_application_data_tcp() {
    for kind in [SocketType::Req, SocketType::Dealer, SocketType::Router] {
        for enabled in [false, true] {
            probe_precedes_data("tcp://127.0.0.1:0", kind, enabled).await;
        }
    }
}

#[tokio::test]
#[cfg(any(feature = "lz4", feature = "zstd", target_os = "linux"))]
async fn routing_probes_use_the_transport_encoder() {
    #[cfg(feature = "lz4")]
    probe_precedes_data("lz4+tcp://127.0.0.1:0", SocketType::Dealer, true).await;
    #[cfg(feature = "zstd")]
    probe_precedes_data("zstd+tcp://127.0.0.1:0", SocketType::Dealer, true).await;
    #[cfg(target_os = "linux")]
    probe_precedes_data(
        &format!("shm://@omq-probe-{}", std::process::id()),
        SocketType::Dealer,
        true,
    )
    .await;
}

async fn check_handover_policy(policy: omq_tokio::RouterHandover) {
    use omq_tokio::RouterHandover;
    let router = Socket::new(
        SocketType::Router,
        Options {
            router_handover: policy,
            ..Options::default()
        },
    );
    let mut monitor = router.monitor();
    let endpoint = router.bind("inproc://handover-policy").await.unwrap();
    let options = Options::default()
        .identity("shared")
        .reconnect(ReconnectPolicy::Disabled);
    let first = Socket::new(SocketType::Dealer, options.clone());
    first.connect(endpoint.clone()).await.unwrap();
    first
        .wait_connected(1, Duration::from_secs(1))
        .await
        .unwrap();
    first.send(Message::single("first")).await.unwrap();
    assert_eq!(
        router.recv().await.unwrap(),
        Message::multipart(["shared", "first"])
    );
    let second = Socket::new(SocketType::Dealer, options);
    second.connect(endpoint).await.unwrap();
    loop {
        match monitor.recv().await.unwrap() {
            MonitorEvent::HandshakeFailed { reason, .. } if policy == RouterHandover::Reject => {
                assert_eq!(reason, "routing identity already in use");
                break;
            }
            MonitorEvent::Disconnected {
                reason: DisconnectReason::Handover,
                ..
            } if policy != RouterHandover::Reject => break,
            _ => {}
        }
    }
    router
        .send(Message::multipart(["shared", "reply"]))
        .await
        .unwrap();
    let owner = if policy == RouterHandover::Reject {
        &first
    } else {
        &second
    };
    assert_eq!(owner.recv().await.unwrap(), Message::single("reply"));
    second.close().await.unwrap();
    first.close().await.unwrap();
    router.close().await.unwrap();
}

#[tokio::test]
async fn router_handover_policy_controls_duplicate_inproc_identity() {
    use omq_tokio::RouterHandover;
    tokio::time::timeout(Duration::from_secs(5), async {
        for policy in [
            RouterHandover::Reject,
            RouterHandover::Replace,
            RouterHandover::SamePrincipal,
        ] {
            check_handover_policy(policy).await;
        }
    })
    .await
    .unwrap();
}
