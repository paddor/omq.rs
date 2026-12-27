//! A ROUTER that connects keeps the peers of its endpoints apart from the
//! connections to them: a lost connection costs no identity and no message
//! that is sent before the next one.

mod test_support;

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::options::ReconnectPolicy;
use omq_tokio::{Endpoint, Message, MonitorEvent, Options, Socket, SocketType};

const TIMEOUT: Duration = Duration::from_secs(5);

fn endpoints() -> [Endpoint; 2] {
    [
        test_support::tcp_loopback(0),
        test_support::inproc("router-connect"),
    ]
}

/// It closes only once every message is sent.
fn router() -> Socket {
    let options = Options {
        linger: None,
        ..Options::default().router_mandatory(true)
    };
    Socket::new(
        SocketType::Router,
        options.reconnect(ReconnectPolicy::Fixed(Duration::from_millis(20))),
    )
}

/// A DEALER that binds, with an identity if it is not empty.
async fn dealer(identity: &'static str, endpoint: &Endpoint) -> (Socket, Endpoint) {
    for _ in 0..100 {
        let options = Options::default().identity(Bytes::from_static(identity.as_bytes()));
        let dealer = Socket::new(SocketType::Dealer, options);
        if let Ok(endpoint) = dealer.bind(endpoint.clone()).await {
            return (dealer, endpoint);
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    panic!("cannot bind {endpoint}");
}

async fn recv(socket: &Socket) -> Vec<Bytes> {
    let message = tokio::time::timeout(TIMEOUT, socket.recv()).await;
    let message = message.expect("no message").unwrap();
    (0..message.len())
        .map(|part| message.part_bytes(part).unwrap())
        .collect()
}

async fn send(router: &Socket, identity: &Bytes, body: &'static str) {
    let body = Bytes::from_static(body.as_bytes());
    let message = Message::multipart([identity.clone(), body]);
    router.send(message).await.unwrap();
}

/// The identity that `router` gives the peer that sent the next message.
async fn identity_from(router: &Socket, dealer: &Socket) -> Bytes {
    dealer.send(Message::single("hello")).await.unwrap();
    let received = recv(router).await;
    assert_eq!(received[1], "hello");
    received[0].clone()
}

async fn close_and_wait(dealer: Socket, router: &Socket) {
    let mut monitor = router.monitor();
    dealer.close().await.unwrap();
    let lost = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::Disconnected { .. }
        ) {}
    };
    tokio::time::timeout(TIMEOUT, lost).await.unwrap();
}

#[tokio::test]
async fn a_peer_without_an_identity_keeps_the_generated_one() {
    for endpoint in endpoints() {
        let (first, endpoint) = dealer("", &endpoint).await;
        let router = router();
        router.connect(endpoint.clone()).await.unwrap();
        let identity = identity_from(&router, &first).await;
        close_and_wait(first, &router).await;

        let (second, _) = dealer("", &endpoint).await;
        assert_eq!(identity_from(&router, &second).await, identity);
        send(&router, &identity, "hi").await;
        assert_eq!(recv(&second).await, ["hi"], "{endpoint}");
    }
}

#[tokio::test]
async fn messages_wait_for_a_peer_that_is_away() {
    for endpoint in endpoints() {
        for name in ["", "peer"] {
            let (first, endpoint) = dealer(name, &endpoint).await;
            let router = router();
            router.connect(endpoint.clone()).await.unwrap();
            let identity = identity_from(&router, &first).await;
            close_and_wait(first, &router).await;

            send(&router, &identity, "1").await;
            send(&router, &identity, "2").await;
            let (second, _) = dealer(name, &endpoint).await;
            assert_eq!(recv(&second).await, ["1"], "{endpoint} {name}");
            assert_eq!(recv(&second).await, ["2"], "{endpoint} {name}");
            assert_eq!(identity_from(&router, &second).await, identity);
            send(&router, &identity, "3").await;
            assert_eq!(recv(&second).await, ["3"], "{endpoint} {name}");
        }
    }
}

/// The peer moved: it left the endpoint and connects to the ROUTER itself.
#[tokio::test]
async fn a_peer_that_is_away_can_come_back_through_another_connection() {
    let (first, endpoint) = dealer("peer", &test_support::tcp_loopback(0)).await;
    let router = router();
    let bound = router.bind(test_support::tcp_loopback(0)).await.unwrap();
    router.connect(endpoint).await.unwrap();
    let identity = identity_from(&router, &first).await;
    close_and_wait(first, &router).await;
    send(&router, &identity, "for the old connection").await;

    let options = Options::default().identity(identity.clone());
    let moved = Socket::new(SocketType::Dealer, options);
    moved.connect(bound).await.unwrap();
    assert_eq!(identity_from(&router, &moved).await, identity);
    send(&router, &identity, "hi").await;
    assert_eq!(recv(&moved).await, ["hi"]);

    // What the old connection has not sent keeps nobody waiting.
    let closing = router.close();
    let closed = tokio::time::timeout(Duration::from_secs(2), closing).await;
    closed.expect("close waits for a lost queue").unwrap();
}

/// Nobody else can have a name that the ROUTER made up.
#[tokio::test]
async fn a_generated_identity_stays_with_its_endpoint() {
    let (first, endpoint) = dealer("", &test_support::tcp_loopback(0)).await;
    let router = router();
    let bound = router.bind(test_support::tcp_loopback(0)).await.unwrap();
    router.connect(endpoint.clone()).await.unwrap();
    let identity = identity_from(&router, &first).await;
    close_and_wait(first, &router).await;

    let mut monitor = router.monitor();
    let options = Options::default().identity(identity.clone());
    let thief = Socket::new(SocketType::Dealer, options);
    thief.connect(bound).await.unwrap();
    let refused = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::HandshakeFailed { .. }
        ) {}
    };
    tokio::time::timeout(TIMEOUT, refused).await.unwrap();

    send(&router, &identity, "secret").await;
    let (second, _) = dealer("", &endpoint).await;
    assert_eq!(recv(&second).await, ["secret"]);
}
