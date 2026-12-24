//! Reconnect/backoff: dialer reconnects when a listener appears late,
//! restarts mid-session, or drops abruptly while sends are in-flight.

mod test_support;

use std::net::Ipv4Addr;
use std::time::Duration;

use omq_tokio::endpoint::Host;
use omq_tokio::options::ReconnectPolicy;
use omq_tokio::{Endpoint, Message, MonitorEvent, OnMute, Options, Socket, SocketType};

fn tcp_ep(port: u16) -> Endpoint {
    Endpoint::Tcp {
        host: Host::Ip(Ipv4Addr::LOCALHOST.into()),
        port,
    }
}

#[tokio::test]
async fn connect_retries_until_listener_appears() {
    let (ep_tx, ep_rx) = tokio::sync::oneshot::channel();

    let bind_handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let pull = Socket::new(SocketType::Pull, Options::default());
        let ep = pull.bind(tcp_ep(0)).await.unwrap();
        ep_tx.send(ep).unwrap();

        pull
    });

    let ep = ep_rx.await.unwrap();

    let opts = Options {
        reconnect: ReconnectPolicy::Exponential {
            min: Duration::from_millis(20),
            max: Duration::from_millis(80),
        },
        ..Default::default()
    };
    let push = Socket::new(SocketType::Push, opts);
    push.connect(ep).await.unwrap();

    push.send(Message::single("eventually")).await.unwrap();
    let pull = bind_handle.await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), pull.recv())
        .await
        .expect("recv timeout")
        .unwrap();
    assert_eq!(m, Message::single("eventually"));
}

#[tokio::test]
async fn reconnect_after_peer_restart() {
    // Peer (listener side) shuts down mid-session; dialer reconnects to the
    // same endpoint when a fresh listener appears.
    let pull1 = Socket::new(SocketType::Pull, Options::default());
    let ep = pull1.bind(tcp_ep(0)).await.unwrap();

    let push = Socket::new(
        SocketType::Push,
        Options {
            reconnect: ReconnectPolicy::Fixed(Duration::from_millis(50)),
            ..Default::default()
        },
    );
    let mut mon = push.monitor();
    push.connect(ep.clone()).await.unwrap();
    test_support::wait_for_handshake_on(&mut mon).await;

    // Confirm the session is live before simulating the peer restart.
    push.send(Message::single("before")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), pull1.recv())
        .await
        .expect("initial recv timed out")
        .unwrap();
    assert_eq!(&*m.part_bytes(0).unwrap(), b"before");

    // Peer restarts: close cleanly so the actor tears down.
    pull1.close().await.unwrap();

    // Spin until the OS port is free and the new listener is up.
    let pull2 = Socket::new(SocketType::Pull, Options::default());
    let mut bound = false;

    for _ in 0..20 {
        if pull2.bind(ep.clone()).await.is_ok() {
            bound = true;
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(bound, "pull2 failed to bind after pull1 closed");

    test_support::wait_for_handshake_on(&mut mon).await;
    push.send(Message::single("after")).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), pull2.recv())
        .await
        .expect("recv after peer restart timed out")
        .unwrap();
    assert_eq!(&*m.part_bytes(0).unwrap(), b"after");
}

#[tokio::test]
async fn peer_drop_mid_send_is_handled_cleanly() {
    // Peer is dropped while the push engine has in-flight sends. The socket
    // must not panic or deadlock; it reconnects and resumes delivery.
    let pull1 = Socket::new(SocketType::Pull, Options::default());
    let ep = pull1.bind(tcp_ep(0)).await.unwrap();

    let push = Socket::new(
        SocketType::Push,
        Options {
            reconnect: ReconnectPolicy::Fixed(Duration::from_millis(50)),
            ..Default::default()
        },
    );
    let mut mon = push.monitor();
    push.connect(ep.clone()).await.unwrap();

    // Confirm handshake before flooding.
    push.send(Message::single("sync")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), pull1.recv())
        .await
        .expect("sync recv timed out")
        .unwrap();

    // Flood sends from a background task; the peer will be dropped mid-flood.
    let push2 = push.clone();
    let flood = tokio::spawn(async move {
        for _ in 0..100 {
            let _ = tokio::time::timeout(
                Duration::from_millis(20),
                push2.send(Message::single("flood")),
            )
            .await;
        }
    });

    // Drop the peer while the push engine may still have pending writes.
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(pull1);

    // Spin until the actor finishes teardown and the OS port is free again.
    let pull2 = Socket::new(SocketType::Pull, Options::default());
    let mut bound = false;

    for _ in 0..20 {
        if pull2.bind(ep.clone()).await.is_ok() {
            bound = true;
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(bound, "pull2 failed to bind after pull1 was dropped");

    // Wait for the second handshake on the push side. Without this, a `send`
    // racing the disconnect can be committed to the dying peer's pipe and
    // lost. ZMQ does not guarantee delivery for messages already accepted by
    // a transport that dies before the peer reads them.
    // Synchronizing on the new HandshakeSucceeded means the next send routes
    // to the live peer, exercising "reconnects and resumes delivery" without
    // depending on in-flight survival.
    let mut handshakes = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

    while handshakes < 2 {
        let evt = tokio::time::timeout_at(deadline, mon.recv())
            .await
            .expect("timed out waiting for second HandshakeSucceeded")
            .unwrap();

        if matches!(evt, MonitorEvent::HandshakeSucceeded { .. }) {
            handshakes += 1;
        }
    }

    // Push has reconnected; this send must reach pull2.
    push.send(Message::single("after")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), pull2.recv())
        .await
        .expect("recv after peer drop timed out")
        .unwrap();

    let _ = flood.await;
}

#[tokio::test]
async fn exponential_backoff_retry_in_grows() {
    // ConnectDelayed monitor events carry the jittered retry_in duration.
    // With ExponentialPolicy{min, max}, each retry_in stays within 10% of
    // its doubled base, so successive values never decrease.
    use omq_tokio::MonitorEvent;

    // Nothing is listening; every dial attempt will fail immediately.
    // Bind+close to discover a free port that has no listener.
    let free_port = {
        use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
        let l = StdTcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let p = l.local_addr().unwrap().port();
        drop(l);

        p
    };

    let push = Socket::new(
        SocketType::Push,
        Options {
            reconnect: ReconnectPolicy::Exponential {
                min: Duration::from_millis(20),
                max: Duration::from_millis(200),
            },
            ..Default::default()
        },
    );

    let mut mon = push.monitor();
    push.connect(tcp_ep(free_port)).await.unwrap();

    // Collect the first 4 ConnectDelayed events.
    let mut delays: Vec<Duration> = Vec::new();
    // 10 s: Windows CI runners are slower than Linux.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);

    while delays.len() < 4 {
        let evt = tokio::time::timeout_at(deadline, mon.recv())
            .await
            .expect("timed out waiting for ConnectDelayed events")
            .unwrap();

        if let MonitorEvent::ConnectDelayed { retry_in, .. } = evt {
            delays.push(retry_in);
        }
    }

    // Each retry_in must be within the 10% jitter of its base. These
    // bounds hold for every draw.
    for (i, (&d, base_ms)) in delays.iter().zip([20, 40, 80, 160]).enumerate() {
        let base = Duration::from_millis(base_ms);
        assert!(
            d >= base * 9 / 10 && d <= base * 11 / 10,
            "delay[{i}] = {d:?} is not within 10% of {base:?}"
        );
    }

    // Delays must be non-decreasing (exponential growth or plateau at max).
    for i in 1..delays.len() {
        assert!(
            delays[i] >= delays[i - 1],
            "delay[{i}] = {:?} decreased from delay[{}] = {:?}",
            delays[i],
            i - 1,
            delays[i - 1]
        );
    }
}

#[tokio::test]
async fn push_hwm_drains_after_reconnect() {
    let pull1 = Socket::new(SocketType::Pull, Options::default());
    let ep = pull1.bind(tcp_ep(0)).await.unwrap();

    let push = Socket::new(
        SocketType::Push,
        Options::default()
            .send_hwm(4)
            .on_mute(OnMute::DropNewest)
            .reconnect(ReconnectPolicy::Fixed(Duration::from_millis(30))),
    );
    push.connect(ep.clone()).await.unwrap();
    test_support::wait_for_handshake(&push).await;

    push.send(Message::single("warmup")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), pull1.recv())
        .await
        .expect("warmup timed out")
        .unwrap();

    pull1.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    for i in 0..10 {
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            push.send(Message::single(format!("q{i}"))),
        )
        .await;
    }

    let pull2 = Socket::new(SocketType::Pull, Options::default());
    let mut bound = false;

    for _ in 0..40 {
        if pull2.bind(ep.clone()).await.is_ok() {
            bound = true;
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(bound, "pull2 failed to rebind");

    push.send(Message::single("final")).await.unwrap();

    let mut count = 0;
    while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(2), pull2.recv()).await {
        count += 1;
        if count > 10 {
            break;
        }
    }

    assert!(count >= 1, "expected at least 1 message, got {count}");
}

/// Bind `socket` to `ep`, retrying while a closed socket still holds it.
async fn rebind(socket: &Socket, ep: &Endpoint) {
    for _ in 0..80 {
        if socket.bind(ep.clone()).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("failed to rebind {ep}");
}

fn fast_reconnect() -> Options {
    Options::default().reconnect(ReconnectPolicy::Fixed(Duration::from_millis(20)))
}

/// Two connects to one endpoint are two routes. Losing the listener
/// redials both.
#[tokio::test]
async fn duplicate_connects_to_one_endpoint_both_redial() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let ep = pull.bind(tcp_ep(0)).await.unwrap();
    let push = Socket::new(SocketType::Push, fast_reconnect());
    push.connect(ep.clone()).await.unwrap();
    push.connect(ep.clone()).await.unwrap();
    test_support::wait_for_connection_count(&pull, 2, Duration::from_secs(5), "first listener")
        .await;

    pull.close().await.unwrap();
    let pull = Socket::new(SocketType::Pull, Options::default());
    rebind(&pull, &ep).await;
    test_support::wait_for_connection_count(&pull, 2, Duration::from_secs(5), "second listener")
        .await;
}

/// With reconnect disabled, a lost peer ends its route. A new `connect()`
/// to that endpoint dials again.
#[tokio::test]
async fn connect_after_peer_loss_dials_again_with_reconnect_disabled() {
    let router = Socket::new(SocketType::Router, Options::default());
    let ep = router.bind(tcp_ep(0)).await.unwrap();
    let dealer = Socket::new(
        SocketType::Dealer,
        Options::default().reconnect(ReconnectPolicy::Disabled),
    );
    dealer.connect(ep.clone()).await.unwrap();
    test_support::wait_for_connection_count(&router, 1, Duration::from_secs(5), "first connect")
        .await;

    router.close().await.unwrap();
    test_support::wait_for_connection_count(&dealer, 0, Duration::from_secs(5), "peer loss").await;
    let router = Socket::new(SocketType::Router, Options::default());
    rebind(&router, &ep).await;

    dealer.connect(ep).await.unwrap();
    test_support::wait_for_connection_count(&router, 1, Duration::from_secs(5), "second connect")
        .await;
}

/// A connected transport that yields no peer must not strand its route.
/// Here a PAIR that has its one peer connects a second endpoint.
#[tokio::test]
async fn connect_route_redials_after_its_transport_yields_no_peer() {
    let inproc = |name: &str| Endpoint::Inproc { name: name.into() };
    let first = Socket::new(SocketType::Pair, Options::default());
    first.bind(inproc("redial-no-peer-first")).await.unwrap();
    let second = Socket::new(SocketType::Pair, Options::default());
    second.bind(inproc("redial-no-peer-second")).await.unwrap();

    let pair = Socket::new(SocketType::Pair, fast_reconnect());
    pair.connect(inproc("redial-no-peer-first")).await.unwrap();
    test_support::wait_for_connection_count(&first, 1, Duration::from_secs(5), "first peer").await;
    pair.connect(inproc("redial-no-peer-second")).await.unwrap();

    first.close().await.unwrap();
    test_support::wait_for_connection_count(&pair, 0, Duration::from_secs(5), "peer loss").await;
    let message = tokio::time::timeout(Duration::from_secs(5), async {
        pair.send(Message::single("hello")).await.unwrap();
        second.recv().await.unwrap()
    })
    .await
    .expect("the second endpoint was never redialed");
    assert_eq!(message.part_bytes(0).unwrap().as_ref(), b"hello");
}

/// A lost peer is redialed even while the application does not receive.
/// ROUTER receives through the socket actor, which keeps a completed peer
/// until the application took every message of it. That wait must delay
/// only the peer's removal, not the reconnect, and a new connection with
/// the same identity must not drop the messages still waiting.
#[tokio::test]
async fn lost_peer_is_redialed_while_the_application_does_not_receive() {
    let identity = bytes::Bytes::from_static(b"worker");
    let dealer_options = || {
        Options::default()
            .identity(identity.clone())
            .linger(Duration::ZERO)
    };
    let first = Socket::new(SocketType::Dealer, dealer_options());
    let ep = first.bind(tcp_ep(0)).await.unwrap();

    let router = Socket::new(SocketType::Router, fast_reconnect().recv_hwm(1));
    router.connect(ep.clone()).await.unwrap();
    first
        .wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();
    for sequence in 0..64_u32 {
        first
            .send(Message::single(sequence.to_le_bytes().to_vec()))
            .await
            .unwrap();
    }
    // One message taken: the rest wait in the actor, and nothing takes them.
    let message = tokio::time::timeout(Duration::from_secs(5), router.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.part_bytes(1).unwrap().as_ref(), 0_u32.to_le_bytes());

    first.close().await.unwrap();
    let second = Socket::new(SocketType::Dealer, dealer_options());
    rebind(&second, &ep).await;
    second
        .wait_connected(1, Duration::from_secs(5))
        .await
        .expect("the router did not redial while its application was not receiving");

    // The messages of the lost connection are still delivered, in order.
    second.send(Message::single("new")).await.unwrap();
    let mut expected = 1_u32;
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), router.recv())
            .await
            .expect("a waiting message was dropped")
            .unwrap();
        let body = message.part_bytes(1).unwrap();
        if body.as_ref() == b"new" {
            break;
        }
        assert_eq!(body.as_ref(), expected.to_le_bytes());
        expected += 1;
    }
    assert!(expected > 1, "no message of the lost connection survived");
}

/// Accept one connection on a raw listener and close it before the ZMTP
/// greeting, as a proxy with its backend down does. Frees the port after.
async fn refuse_one_handshake(listener: tokio::net::TcpListener) {
    let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("the dialer never connected")
        .unwrap();
    drop(stream);
}

/// A connection that fails before READY took nothing from the route's send
/// queue, so the redial must find every queued message still there.
#[tokio::test]
async fn failed_handshake_keeps_the_queued_messages() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let ep = tcp_ep(listener.local_addr().unwrap().port());
    let push = Socket::new(SocketType::Push, fast_reconnect());
    push.connect(ep.clone()).await.unwrap();
    for sequence in 0..8_u32 {
        push.send(Message::single(sequence.to_le_bytes().to_vec()))
            .await
            .unwrap();
    }

    refuse_one_handshake(listener).await;
    let pull = Socket::new(SocketType::Pull, Options::default());
    rebind(&pull, &ep).await;
    for sequence in 0..8_u32 {
        let message = tokio::time::timeout(Duration::from_secs(5), pull.recv())
            .await
            .expect("a queued message was lost with the failed connection")
            .unwrap();
        assert_eq!(
            message.part_bytes(0).unwrap().as_ref(),
            sequence.to_le_bytes()
        );
    }
}

/// A REQ request queued behind a failed handshake is still sent after the
/// redial, and the socket waits for its reply instead of taking a new one.
#[tokio::test]
async fn failed_handshake_keeps_the_queued_request() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let ep = tcp_ep(listener.local_addr().unwrap().port());
    let req = Socket::new(SocketType::Req, fast_reconnect());
    req.connect(ep.clone()).await.unwrap();
    req.send(Message::single("request")).await.unwrap();

    refuse_one_handshake(listener).await;
    let rep = Socket::new(SocketType::Rep, Options::default());
    rebind(&rep, &ep).await;
    let request = tokio::time::timeout(Duration::from_secs(5), rep.recv())
        .await
        .expect("the queued request was lost with the failed connection")
        .unwrap();
    assert_eq!(request.part_bytes(0).unwrap().as_ref(), b"request");
    assert!(
        req.try_send(Message::single("second")).is_err(),
        "REQ took a new request while the first one waits for its reply"
    );

    rep.send(Message::single("reply")).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(5), req.recv())
        .await
        .expect("the reply never arrived")
        .unwrap();
    assert_eq!(reply.part_bytes(0).unwrap().as_ref(), b"reply");
}

/// Messages still in the route's queue when a ready connection drops wait
/// for the redial. Only what the connection already took out is lost.
#[tokio::test]
async fn lost_connection_keeps_the_messages_it_did_not_take() {
    for (sender, receiver) in [
        (SocketType::Push, SocketType::Pull),
        (SocketType::Pair, SocketType::Pair),
        (SocketType::Channel, SocketType::Channel),
    ] {
        check_queue_after_a_lost_connection(sender, receiver).await;
    }
}

async fn check_queue_after_a_lost_connection(sender: SocketType, receiver: SocketType) {
    let pull = Socket::new(receiver, Options::default().recv_hwm(1));
    let ep = pull.bind(tcp_ep(0)).await.unwrap();
    let push = Socket::new(sender, fast_reconnect().send_hwm(8));
    push.connect(ep.clone()).await.unwrap();
    push.wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();

    // Nobody receives: fill the kernel buffers, then the send queue.
    let body = |sequence: u32| {
        let mut body = vec![0_u8; 64 * 1024];
        body[..4].copy_from_slice(&sequence.to_le_bytes());
        Message::single(body)
    };
    let mut sent = 0_u32;
    let mut stalls = 0;
    loop {
        if push.try_send(body(sent)).is_ok() {
            sent += 1;
            stalls = 0;
            continue;
        }

        stalls += 1;
        if stalls == 3 {
            break;
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Lose the connection right after the last full send. TCP can reopen a
    // zero window later, and the connection would then take the queue.
    pull.close().await.unwrap();
    let pull = Socket::new(receiver, Options::default());
    rebind(&pull, &ep).await;
    let mut previous = None;
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), pull.recv())
            .await
            .unwrap_or_else(|_| panic!("{sender:?} dropped the messages queued at the loss"))
            .unwrap();
        let bytes = message.part_bytes(0).unwrap();
        let sequence = u32::from_le_bytes(bytes[..4].try_into().unwrap());
        assert!(previous < Some(sequence), "message {sequence} out of order");
        previous = Some(sequence);
        if sequence == sent - 1 {
            break;
        }
    }
}

/// A connecting PAIR queues sends before its first connection and while it is
/// disconnected, as in libzmq. A bound PAIR has no queue without a peer.
#[tokio::test]
async fn connecting_pair_queues_while_it_has_no_peer() {
    for kind in [SocketType::Pair, SocketType::Channel] {
        let bound = Socket::new(kind, Options::default());
        let ep = bound.bind(tcp_ep(0)).await.unwrap();
        assert!(bound.try_send(Message::single("nobody")).is_err());
        bound.close().await.unwrap();

        let connecting = Socket::new(kind, fast_reconnect());
        connecting.connect(ep.clone()).await.unwrap();
        for text in ["before the first connection", "while disconnected"] {
            tokio::time::timeout(
                Duration::from_secs(5),
                connecting.send(Message::single(text)),
            )
            .await
            .unwrap_or_else(|_| panic!("{kind:?} took no message {text}"))
            .unwrap();
            let mut monitor = connecting.monitor();
            let bound = Socket::new(kind, Options::default());
            rebind(&bound, &ep).await;
            let message = tokio::time::timeout(Duration::from_secs(5), bound.recv())
                .await
                .unwrap_or_else(|_| panic!("{kind:?} lost the message sent {text}"))
                .unwrap();
            assert_eq!(message.part_bytes(0).unwrap().as_ref(), text.as_bytes());

            bound.close().await.unwrap();
            while !matches!(
                monitor.recv().await.unwrap(),
                MonitorEvent::Disconnected { .. }
            ) {}
        }
    }
}
