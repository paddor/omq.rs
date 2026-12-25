use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt as _;
use omq_proto::error::Error;
use omq_proto::inproc::{InboundFrame, InprocPeerSnapshot};
use omq_proto::message::Message;
use omq_proto::proto::SocketType;

use super::registry::{request_connection, reserve_request};
use super::{ConnectSettle, InprocRegistry, RecvConfig, bind, connect};

fn snap(t: SocketType) -> InprocPeerSnapshot {
    InprocPeerSnapshot {
        socket_type: t,
        identity: Bytes::new(),
    }
}

fn config() -> RecvConfig {
    RecvConfig {
        direct: false,
        send_hwm: 1000,
        recv_hwm: 1000,
        conflate: false,
    }
}

fn registry() -> Arc<InprocRegistry> {
    Arc::new(InprocRegistry::new())
}

/// Connectors wait while an accepted peer is not ready.
#[tokio::test]
async fn accepted_connections_that_are_not_ready_are_limited() {
    let registry = registry();
    let mut listener = bind(
        registry.clone(),
        "pending",
        snap(SocketType::Peer),
        config(),
    )
    .unwrap();
    listener.limit_pending(1);
    let connector = || {
        let peer = snap(SocketType::Peer);
        connect(&registry, "pending", peer, config(), ConnectSettle::None)
    };

    let (first, _client) = tokio::join!(listener.accept(), connector());
    let mut second = Box::pin(connector());
    assert!((&mut second).now_or_never().is_none());
    assert!(listener.accept().now_or_never().is_none());
    assert!((&mut second).now_or_never().is_none());

    drop(first.unwrap().admission);
    let (_accepted, client) = tokio::join!(listener.accept(), second);
    client.unwrap();
}

#[tokio::test]
async fn bind_connect_accept_exchange() {
    let registry = registry();
    let mut l = bind(
        registry.clone(),
        "test-bca",
        snap(SocketType::Pull),
        config(),
    )
    .unwrap();
    let connector_registry = registry.clone();

    let connector = tokio::spawn(async move {
        connect(
            &connector_registry,
            "test-bca",
            snap(SocketType::Push),
            config(),
            ConnectSettle::None,
        )
        .await
    });

    let server_side = l.accept().await.unwrap();
    let client_side = connector.await.unwrap().unwrap();

    assert_eq!(server_side.peer.socket_type, SocketType::Push);
    assert_eq!(client_side.peer.socket_type, SocketType::Pull);

    client_side
        .out
        .send(InboundFrame::Message(Message::single("hi")))
        .await
        .unwrap();
    let f = tokio::time::timeout(std::time::Duration::from_millis(100), {
        let mut rx = server_side.in_rx;
        async move { rx.recv().await }
    })
    .await
    .unwrap()
    .unwrap();

    match f {
        InboundFrame::Message(m) => {
            assert_eq!(m.part_bytes(0).unwrap(), &b"hi"[..]);
        }
        InboundFrame::Command(_) => panic!("expected Message"),
    }
}

#[tokio::test]
async fn double_bind_rejected() {
    let registry = registry();
    let _l = bind(
        registry.clone(),
        "test-dup",
        snap(SocketType::Pair),
        config(),
    )
    .unwrap();
    assert!(matches!(
        bind(registry, "test-dup", snap(SocketType::Pair), config()),
        Err(Error::InvalidEndpoint(_))
    ));
}

#[tokio::test]
async fn connect_without_bind_fails() {
    assert!(matches!(
        connect(
            &registry(),
            "test-unbound",
            snap(SocketType::Push),
            config(),
            ConnectSettle::None,
        )
        .await,
        Err(Error::InvalidEndpoint(_))
    ));
}

#[tokio::test]
async fn listener_drop_releases_name() {
    let registry = registry();
    {
        let _l = bind(
            registry.clone(),
            "test-drop",
            snap(SocketType::Pair),
            config(),
        )
        .unwrap();
    }

    let _l2 = bind(registry, "test-drop", snap(SocketType::Pair), config()).unwrap();
}

/// A listener that closes while a request is on its way to it never takes the
/// request. The connect must end then, so that its dial loop tries again.
#[tokio::test]
async fn connect_that_crosses_the_listener_close_fails() {
    let registry = registry();
    let listener = bind(
        registry.clone(),
        "test-cross",
        snap(SocketType::Pull),
        config(),
    )
    .unwrap();

    let place = reserve_request(&registry, "test-cross").await.unwrap();
    drop(listener);
    let connected = request_connection(
        place,
        "test-cross",
        snap(SocketType::Push),
        config(),
        ConnectSettle::None,
    );

    let result = connected
        .now_or_never()
        .expect("the connect waits for an answer that nobody gives");
    assert!(matches!(result, Err(Error::InvalidEndpoint(_))));
}
