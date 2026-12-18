use super::*;
use omq_proto::{Message, Options, SocketType};
use std::time::Duration;

pub(super) async fn pair(
    server_kind: SocketType,
    client_kind: SocketType,
) -> (crate::Socket, crate::Socket) {
    pair_with_options(
        server_kind,
        client_kind,
        Options::default(),
        Options::default(),
    )
    .await
}

pub(super) async fn pair_with_options(
    server_kind: SocketType,
    client_kind: SocketType,
    mut server_options: Options,
    mut client_options: Options,
) -> (crate::Socket, crate::Socket) {
    let registry = Arc::new(Registry::default());
    server_options.iroh = options(51);
    let node = registry.acquire(&server_options.iroh).unwrap();
    let server = typed_socket(registry.clone(), server_options, server_kind);
    let bound = server.bind("iroh://*/patterns").await.unwrap();
    let address = node.endpoint().await.unwrap().addr();
    client_options.iroh = options(52);
    client_options.iroh.connect_addr = address
        .ip_addrs()
        .find(|addr| addr.is_ipv4())
        .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())));
    assert!(client_options.iroh.connect_addr.is_some());
    let client = typed_socket(registry, client_options, client_kind);
    client.connect(bound).await.unwrap();
    client
        .wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();
    server
        .wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();
    (server, client)
}

#[tokio::test]
async fn req_rep_preserves_multipart_and_repeated_turns() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (rep, req) = pair(SocketType::Rep, SocketType::Req).await;
        for sequence in 0..8 {
            let request = Message::multipart([
                b"".to_vec(),
                sequence.to_string().into_bytes(),
                vec![17; 70_000],
            ]);
            req.send(request.clone()).await.unwrap();
            assert_eq!(rep.recv().await.unwrap(), request);
            let response = Message::multipart(["response".to_owned(), sequence.to_string()]);
            rep.send(response.clone()).await.unwrap();
            assert_eq!(req.recv().await.unwrap(), response);
        }
        req.close().await.unwrap();
        rep.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn router_dealer_routes_by_default_public_key() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (router, dealer) = pair(SocketType::Router, SocketType::Dealer).await;
        let key = options(52).public_key().unwrap();
        let body = Message::multipart(["header", "payload"]);
        dealer.send(body.clone()).await.unwrap();
        let received = router.recv().await.unwrap();
        assert_eq!(received.len(), 3);
        assert_eq!(received.part_bytes(0).unwrap().as_ref(), key);
        assert_eq!(received.part_bytes(1).unwrap().as_ref(), b"header");
        assert_eq!(received.part_bytes(2).unwrap().as_ref(), b"payload");
        router.send_to(key, body.clone()).await.unwrap();
        assert_eq!(dealer.recv().await.unwrap(), body);
        dealer.close().await.unwrap();
        router.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn push_pull_preserves_order_empty_frames_and_large_payloads() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (pull, push) = pair(SocketType::Pull, SocketType::Push).await;
        for sequence in 0..16 {
            let message =
                Message::multipart([sequence.to_string().into_bytes(), vec![], vec![51; 80_000]]);
            push.send(message.clone()).await.unwrap();
            assert_eq!(pull.recv().await.unwrap(), message);
        }
        push.close().await.unwrap();
        pull.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xpub_sub_subscription_and_cancellation_cross_iroh() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (publisher, subscriber) = pair(SocketType::XPub, SocketType::Sub).await;
        subscriber.subscribe("topic/").await.unwrap();
        assert_eq!(
            publisher
                .recv()
                .await
                .unwrap()
                .part_bytes(0)
                .unwrap()
                .as_ref(),
            b"\x01topic/"
        );
        let message = Message::multipart(["topic/a", "payload"]);
        publisher.send(message.clone()).await.unwrap();
        assert_eq!(subscriber.recv().await.unwrap(), message);
        subscriber.unsubscribe("topic/").await.unwrap();
        assert_eq!(
            publisher
                .recv()
                .await
                .unwrap()
                .part_bytes(0)
                .unwrap()
                .as_ref(),
            b"\x00topic/"
        );
        subscriber.close().await.unwrap();
        publisher.close().await.unwrap();
    })
    .await
    .unwrap();
}
