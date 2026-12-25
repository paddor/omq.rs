#![cfg(feature = "ws")]

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::time::Duration;

use omq_proto::endpoint::Endpoint;
use omq_proto::message::Message;
use omq_proto::options::Options;
use omq_proto::proto::SocketType;
use omq_tokio::Socket;

#[tokio::test]
async fn disconnect_drops_stalled_http_and_tls_attempts() {
    use tokio::io::AsyncReadExt;

    for scheme in ["ws", "wss"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint: Endpoint = format!("{scheme}://{}/", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let socket = Socket::new(SocketType::Push, Options::default());
        socket.connect(endpoint.clone()).await.unwrap();
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();

        // Observe setup on the wire before canceling. The server deliberately
        // sends neither an HTTP upgrade response nor a TLS ServerHello.
        let mut first = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut first))
            .await
            .unwrap()
            .unwrap();

        socket.disconnect(endpoint).await.unwrap();
        let mut remaining = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(1),
            stream.take(65536).read_to_end(&mut remaining),
        )
        .await
        .expect("disconnect left a pending setup connection alive")
        .unwrap();
        assert!(remaining.len() < 65536, "expected EOF, not the read cap");
        socket.close().await.unwrap();
    }
}

fn ws_endpoint(port: u16) -> Endpoint {
    format!("ws://127.0.0.1:{port}/").parse().unwrap()
}

fn get_port(ep: &Endpoint) -> u16 {
    match ep {
        Endpoint::Ws { port, .. } => *port,
        other => panic!("expected Ws, got {other:?}"),
    }
}

#[tokio::test]
async fn ws_reconnect_after_server_restart() {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let pull1 = Socket::new(SocketType::Pull, Options::default());
    let bound = pull1.bind(ws_endpoint(port)).await.unwrap();
    let port = get_port(&bound);

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ws_endpoint(port)).await.unwrap();

    tokio::time::sleep(Duration::from_millis(300)).await;

    push.send(Message::single("before")).await.unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(5), pull1.recv())
        .await
        .expect("recv timed out")
        .unwrap();
    assert_eq!(msg.part_bytes(0).unwrap(), &b"before"[..]);

    pull1.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let pull2 = Socket::new(SocketType::Pull, Options::default());
    let mut bound = false;

    for _ in 0..20 {
        if pull2.bind(ws_endpoint(port)).await.is_ok() {
            bound = true;
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(bound, "pull2 failed to bind after pull1 closed");

    tokio::time::sleep(Duration::from_millis(300)).await;

    push.send(Message::single("after")).await.unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(5), pull2.recv())
        .await
        .expect("recv after restart timed out")
        .unwrap();
    assert_eq!(msg.part_bytes(0).unwrap(), &b"after"[..]);
}

/// The server ends in an orderly way while the client is far behind. The
/// client's PINGs find nobody, so it only reads on, up to the CLOSE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(
    windows,
    ignore = "Windows drops unread input when a PING meets the closed socket"
)]
async fn a_slow_ws_receiver_connects_again_after_the_server_ended() {
    const COUNT: u32 = 400;
    const LIMIT: Duration = Duration::from_secs(5);

    let linger = Duration::from_millis(500);
    let options = Options::default().send_hwm(COUNT).linger(linger);
    let push = Socket::new(SocketType::Push, options);
    let endpoint = push.bind(ws_endpoint(0)).await.unwrap();
    let options = Options::default()
        .recv_hwm(10)
        .heartbeat_interval(Duration::from_millis(50))
        .heartbeat_timeout(Duration::from_mins(1));
    let pull = Socket::new(SocketType::Pull, options);
    pull.connect(endpoint.clone()).await.unwrap();
    for sequence in 0..COUNT {
        let body = sequence.to_be_bytes().repeat(25);
        push.send(Message::single(body)).await.unwrap();
    }
    push.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    for sequence in 0..COUNT {
        let message = tokio::time::timeout(LIMIT, pull.recv()).await;
        let message = message.expect("a message before the CLOSE").unwrap();
        let received = &message.part_slice(0).unwrap()[..4];
        assert_eq!(received, sequence.to_be_bytes());
    }

    let next = Socket::new(SocketType::Push, Options::default());
    while next.bind(endpoint.clone()).await.is_err() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let send = next.send(Message::single("next"));
    let outcome = tokio::time::timeout(LIMIT, send).await;
    outcome.expect("a new connection").unwrap();
    let message = tokio::time::timeout(LIMIT, pull.recv()).await;
    let message = message.expect("the next server's message").unwrap();
    assert_eq!(message.part_slice(0).unwrap(), b"next");
}
