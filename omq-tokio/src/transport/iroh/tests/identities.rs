use super::*;
use bytes::Bytes;
use omq_proto::{Message, Options, SocketType};
use std::time::Duration;

async fn probe_identity(router: &crate::Socket) -> Bytes {
    let probe = router.recv().await.unwrap();
    assert_eq!(probe.len(), 2);
    assert_eq!(probe.part_bytes(1).unwrap().as_ref(), &[] as &[u8]);
    probe.part_bytes(0).unwrap()
}

async fn check_mixed_identity(random: bool) {
    let registry = Arc::new(Registry::default());
    let server_options = Options {
        iroh: options(91),
        ..Default::default()
    };
    let node = registry.acquire(&server_options.iroh).unwrap();
    let iroh_router = typed_socket(registry.clone(), server_options, SocketType::Router);
    let iroh_address = iroh_router.bind("iroh://*/identity").await.unwrap();
    let tcp_router = typed_socket(registry.clone(), Options::default(), SocketType::Router);
    let tcp_address = tcp_router.bind("tcp://127.0.0.1:0").await.unwrap();
    let port = node
        .endpoint()
        .await
        .unwrap()
        .addr()
        .ip_addrs()
        .find(|address| address.is_ipv4())
        .unwrap()
        .port();
    let mut client_options = Options {
        iroh: options(92),
        probe_router: true,
        ..Default::default()
    };
    client_options.iroh.connect_addr = Some(([127, 0, 0, 1], port).into());
    client_options.iroh.random_routing_id = random;
    let key = client_options.iroh.public_key().unwrap();
    let dealer = typed_socket(registry, client_options, SocketType::Dealer);
    dealer.connect(tcp_address).await.unwrap();
    dealer.connect(iroh_address).await.unwrap();
    let tcp_id = probe_identity(&tcp_router).await;
    let iroh_id = probe_identity(&iroh_router).await;
    // OMQ's existing generated TCP identity is a zero-prefixed u64.
    assert_eq!(tcp_id.len(), 9);
    assert_eq!(tcp_id[0], 0);
    if random {
        assert_eq!(iroh_id.len(), 5);
        assert_eq!(iroh_id[0], 0);
    } else {
        assert_eq!(iroh_id.as_ref(), key);
    }
    dealer.send(Message::single("one")).await.unwrap();
    dealer.send(Message::single("two")).await.unwrap();
    let tcp = tcp_router.recv().await.unwrap();
    let iroh = iroh_router.recv().await.unwrap();
    assert_eq!(tcp.part_bytes(0).unwrap(), tcp_id);
    assert_eq!(iroh.part_bytes(0).unwrap(), iroh_id);
    let mut bodies = [tcp.part_bytes(1).unwrap(), iroh.part_bytes(1).unwrap()];
    bodies.sort();
    assert_eq!(
        bodies,
        [Bytes::from_static(b"one"), Bytes::from_static(b"two")]
    );
    dealer.close().await.unwrap();
    tcp_router.close().await.unwrap();
    iroh_router.close().await.unwrap();
}

#[tokio::test]
async fn mixed_tcp_and_iroh_sessions_keep_their_own_default_identities() {
    tokio::time::timeout(Duration::from_secs(15), async {
        check_mixed_identity(false).await;
        check_mixed_identity(true).await;
    })
    .await
    .unwrap();
}
