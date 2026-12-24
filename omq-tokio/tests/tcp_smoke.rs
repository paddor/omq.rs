mod test_support;

use std::time::Duration;

use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Message, Options, Socket, SocketType};

#[tokio::test]
async fn push_pull_tcp_smoke() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let port = test_support::bind_loopback(&pull).await;
    let ep = test_support::tcp_loopback(port);

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ep).await.unwrap();
    test_support::wait_for_handshake(&push).await;

    push.send(Message::single("tcp-push-pull")).await.unwrap();

    let got = tokio::time::timeout(Duration::from_secs(1), pull.recv())
        .await
        .expect("pull did not receive TCP message")
        .unwrap();
    assert_eq!(got, Message::single("tcp-push-pull"));
}

#[tokio::test]
async fn req_rep_tcp_smoke() {
    let rep = Socket::new(SocketType::Rep, Options::default());
    let port = test_support::bind_loopback(&rep).await;
    let ep = test_support::tcp_loopback(port);

    let req = Socket::new(SocketType::Req, Options::default());
    req.connect(ep).await.unwrap();
    test_support::wait_for_handshake(&req).await;

    req.send(Message::single("tcp-request")).await.unwrap();

    let request = tokio::time::timeout(Duration::from_secs(1), rep.recv())
        .await
        .expect("rep did not receive TCP request")
        .unwrap();
    assert_eq!(request, Message::single("tcp-request"));

    rep.send(Message::single("tcp-reply")).await.unwrap();

    let reply = tokio::time::timeout(Duration::from_secs(1), req.recv())
        .await
        .expect("req did not receive TCP reply")
        .unwrap();
    assert_eq!(reply, Message::single("tcp-reply"));
}

#[tokio::test]
async fn pair_tcp_connect_by_localhost_name() {
    let server = Socket::new(SocketType::Pair, Options::default());
    let port = test_support::bind_loopback(&server).await;
    let ep: omq_tokio::Endpoint = format!("tcp://localhost:{port}").parse().unwrap();

    let client = Socket::new(SocketType::Pair, Options::default());
    client.connect(ep).await.unwrap();
    test_support::wait_for_handshake(&client).await;

    client.send(Message::single("HELLO")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .expect("server did not receive PAIR message")
        .unwrap();
    assert_eq!(got, Message::single("HELLO"));

    server.send(Message::single("WORLD")).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), client.recv())
        .await
        .expect("client did not receive PAIR reply")
        .unwrap();
    assert_eq!(reply, Message::single("WORLD"));
}

#[tokio::test]
async fn latency_pair_tcp_smoke() {
    let options = Options::default().workload_profile(WorkloadProfile::Latency);
    let server = Socket::new(SocketType::Pair, options.clone());
    let port = test_support::bind_loopback(&server).await;
    let ep = test_support::tcp_loopback(port);

    let client = Socket::new(SocketType::Pair, options);
    client.connect(ep).await.unwrap();
    test_support::wait_for_handshake(&client).await;

    client.send(Message::single("latency-pair")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .expect("server did not receive latency PAIR message")
        .unwrap();
    assert_eq!(got, Message::single("latency-pair"));

    server
        .send(Message::single("latency-pair-reply"))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), client.recv())
        .await
        .expect("client did not receive latency PAIR reply")
        .unwrap();
    assert_eq!(reply, Message::single("latency-pair-reply"));
}

#[tokio::test]
async fn latency_client_server_tcp_smoke() {
    let server = Socket::new(
        SocketType::Server,
        Options::default().workload_profile(WorkloadProfile::Latency),
    );
    let port = test_support::bind_loopback(&server).await;
    let ep = test_support::tcp_loopback(port);

    let client = Socket::new(
        SocketType::Client,
        Options::default()
            .identity(bytes::Bytes::from_static(b"latency-client"))
            .workload_profile(WorkloadProfile::Latency),
    );
    client.connect(ep).await.unwrap();
    test_support::wait_for_handshake(&client).await;

    client
        .send(Message::single("latency-client"))
        .await
        .unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .expect("server did not receive latency CLIENT message")
        .unwrap();
    assert_eq!(request, Message::single("latency-client"));
    let routing_id = request.routing_id().expect("SERVER routing id");

    server
        .send(Message::single("latency-server-reply").with_routing_id(routing_id))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), client.recv())
        .await
        .expect("client did not receive latency SERVER reply")
        .unwrap();
    assert_eq!(reply, Message::single("latency-server-reply"));
}

/// `tcp_user_timeout` drops a peer that stops reading; without it, the
/// connection stays up.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn tcp_user_timeout_drops_a_peer_that_stops_reading() {
    for user_timeout in [None, Some(Duration::from_millis(300))] {
        let buffers = Options::default()
            .send_buffer_size(64 * 1024)
            .recv_buffer_size(64 * 1024);
        let pull = Socket::new(SocketType::Pull, buffers.clone().recv_hwm(1));
        let port = test_support::bind_loopback(&pull).await;
        let mut options = buffers.send_hwm(1);

        if let Some(timeout) = user_timeout {
            options = options.tcp_user_timeout(timeout);
        }

        let push = Socket::new(SocketType::Push, options);
        let mut monitor = push.monitor();
        push.connect(test_support::tcp_loopback(port))
            .await
            .unwrap();
        test_support::wait_for_handshake(&push).await;

        // PULL never reads, so both kernel buffers fill and the window closes.
        let payload = bytes::Bytes::from(vec![0; 64 * 1024]);
        while tokio::time::timeout(
            Duration::from_millis(200),
            push.send(Message::single(payload.clone())),
        )
        .await
        .is_ok()
        {}

        let disconnected = tokio::time::timeout(Duration::from_secs(3), async {
            while !matches!(
                monitor.recv().await.unwrap(),
                omq_tokio::MonitorEvent::Disconnected { .. }
            ) {}
        })
        .await
        .is_ok();

        assert_eq!(
            disconnected,
            user_timeout.is_some(),
            "user timeout {user_timeout:?}"
        );
    }
}

/// Loopback segments are larger than a small receive buffer. A buffer size
/// that TCP learns about only after its handshake stalls the transfer for
/// about 200 ms per segment.
#[tokio::test]
async fn small_receive_buffer_does_not_stall_large_messages() {
    const COUNT: usize = 40;

    for pull_binds in [true, false] {
        let small = Options::default().recv_buffer_size(16 * 1024);
        let pull = Socket::new(SocketType::Pull, small);
        let push = Socket::new(SocketType::Push, Options::default());
        let (binder, connector) = if pull_binds {
            (&pull, &push)
        } else {
            (&push, &pull)
        };

        let port = test_support::bind_loopback(binder).await;
        connector
            .connect(test_support::tcp_loopback(port))
            .await
            .unwrap();
        test_support::wait_for_handshake(connector).await;

        let payload = bytes::Bytes::from(vec![0; 64 * 1024]);
        for _ in 0..COUNT {
            push.send(Message::single(payload.clone())).await.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..COUNT {
                assert_eq!(pull.recv().await.unwrap().byte_len(), payload.len());
            }
        })
        .await
        .unwrap_or_else(|_| panic!("transfer stalled, PULL binds: {pull_binds}"));
    }
}
