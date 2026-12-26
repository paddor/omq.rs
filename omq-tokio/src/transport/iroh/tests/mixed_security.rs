use super::*;
use omq_proto::{CurveKeypair, Message, Options, PeerPublicKey, SocketType};
use std::time::Duration;

#[tokio::test]
async fn one_socket_keeps_tcp_curve_and_iroh_null_sessions_separate() {
    tokio::time::timeout(Duration::from_secs(15), check_mixed_security())
        .await
        .unwrap();
}

async fn check_mixed_security() {
    let registry = Arc::new(Registry::default());
    let server_curve = CurveKeypair::generate();
    let server_public = server_curve.public;
    let server_options = Options {
        iroh: options(93),
        ..Options::default().curve_server(server_curve)
    };
    let node = registry.acquire(&server_options.iroh).unwrap();
    let router = typed_socket(registry.clone(), server_options, SocketType::Router);
    let tcp = router.bind("tcp://127.0.0.1:0").await.unwrap();
    let iroh = router.bind("iroh://*/mixed-security").await.unwrap();
    let port = node
        .endpoint()
        .await
        .unwrap()
        .addr()
        .ip_addrs()
        .find(|address| address.is_ipv4())
        .unwrap()
        .port();
    let client_curve = CurveKeypair::generate();
    let curve_key = *client_curve.public.as_bytes();
    let mut client_options = Options {
        iroh: options(94),
        ..Options::default().curve_client(client_curve, server_public)
    };
    client_options.iroh.connect_addr = Some(([127, 0, 0, 1], port).into());
    let iroh_key = client_options.iroh.public_key().unwrap();
    let dealer = typed_socket(registry, client_options, SocketType::Dealer);
    dealer.connect(iroh).await.unwrap();
    dealer.connect(tcp).await.unwrap();
    dealer
        .wait_connected(2, Duration::from_secs(5))
        .await
        .unwrap();
    router
        .wait_connected(2, Duration::from_secs(5))
        .await
        .unwrap();
    check_peer_authentication(&router, curve_key, iroh_key).await;
    exchange_on_both_routes(&router, &dealer, iroh_key).await;
    dealer.close().await.unwrap();
    router.close().await.unwrap();
}

async fn check_peer_authentication(
    router: &crate::Socket,
    curve_key: [u8; 32],
    iroh_key: [u8; 32],
) {
    let peers = router.connections().await.unwrap();
    for key in [
        PeerPublicKey::Curve(curve_key),
        PeerPublicKey::Iroh(iroh_key),
    ] {
        let auth = peers
            .iter()
            .map(|peer| &peer.peer_info.as_ref().unwrap().authentication)
            .find(|auth| auth.public_key == Some(key.clone()))
            .unwrap();
        let expected: &[u8] = if matches!(key, PeerPublicKey::Iroh(_)) {
            b"IROH"
        } else {
            b"CURVE"
        };
        assert_eq!(auth.mechanism.unwrap().as_bytes(), expected);
    }
}

async fn exchange_on_both_routes(router: &crate::Socket, dealer: &crate::Socket, key: [u8; 32]) {
    let body = Message::multipart([vec![], vec![41; 80_000]]);
    dealer.send(body.clone()).await.unwrap();
    dealer.send(body.clone()).await.unwrap();
    let mut identities = Vec::new();
    for _ in 0..2 {
        let request = router.recv().await.unwrap();
        assert_eq!(request.len(), 3);
        assert_eq!(request.part_bytes(1).unwrap().as_ref(), &[] as &[u8]);
        assert_eq!(request.part_bytes(2).unwrap().as_ref(), vec![41; 80_000]);
        identities.push(request.part_bytes(0).unwrap());
        router.send(request).await.unwrap();
    }
    assert!(identities.iter().any(|identity| identity.as_ref() == key));
    assert!(
        identities
            .iter()
            .any(|identity| identity.len() == 5 && identity[0] == 0)
    );
    for _ in 0..2 {
        assert_eq!(dealer.recv().await.unwrap(), body);
    }
}
