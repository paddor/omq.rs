use super::*;
use bytes::Bytes;
use omq_proto::{Message, Options, RouterHandover, SocketType};
use std::time::Duration;

fn dealer(registry: Arc<Registry>, key: u8, hint: std::net::SocketAddr) -> crate::Socket {
    let mut config = Options {
        identity: Bytes::from_static(b"shared-id"),
        iroh: options(key),
        reconnect: omq_proto::options::ReconnectPolicy::Disabled,
        ..Default::default()
    };
    config.iroh.connect_addr = Some(hint);
    typed_socket(registry, config, SocketType::Dealer)
}

async fn assert_body(router: &crate::Socket, body: &[u8]) {
    let message = router.recv().await.unwrap();
    assert_eq!(message.len(), 2);
    assert_eq!(message.part_bytes(0).unwrap().as_ref(), b"shared-id");
    assert_eq!(message.part_bytes(1).unwrap().as_ref(), body);
}

async fn check_handover(policy: RouterHandover, second_key: u8, accepted: bool) {
    let registry = Arc::new(Registry::default());
    let config = Options {
        iroh: options(61),
        router_handover: policy,
        ..Default::default()
    };
    let node = registry.acquire(&config.iroh).unwrap();
    let router = typed_socket(registry.clone(), config, SocketType::Router);
    let endpoint = router.bind("iroh://*/handover").await.unwrap();
    let port = node
        .endpoint()
        .await
        .unwrap()
        .addr()
        .ip_addrs()
        .find(|address| address.is_ipv4())
        .unwrap()
        .port();
    let hint = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let first = dealer(registry.clone(), 62, hint);
    first.connect(endpoint.clone()).await.unwrap();
    first.send(Message::single("first")).await.unwrap();
    assert_body(&router, b"first").await;
    let second = dealer(registry, second_key, hint);
    second.connect(endpoint).await.unwrap();
    let sent = tokio::time::timeout(
        Duration::from_secs(1),
        second.send(Message::single("second")),
    )
    .await;
    if accepted {
        sent.unwrap().unwrap();
        assert_body(&router, b"second").await;
    } else {
        assert!(
            tokio::time::timeout(Duration::from_secs(1), router.recv())
                .await
                .is_err()
        );
    }
    router
        .send_to(b"shared-id", Message::single("reply"))
        .await
        .unwrap();
    let owner = if accepted { &second } else { &first };
    assert_eq!(owner.recv().await.unwrap(), Message::single("reply"));
    first.close().await.unwrap();
    second.close().await.unwrap();
    router.close().await.unwrap();
}

#[tokio::test]
async fn routing_handover_obeys_policy_and_authenticated_principals() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for (policy, key, accepted) in [
            (RouterHandover::Reject, 62, false),
            (RouterHandover::SamePrincipal, 62, true),
            (RouterHandover::SamePrincipal, 63, false),
            (RouterHandover::Replace, 63, true),
        ] {
            check_handover(policy, key, accepted).await;
        }
    })
    .await
    .unwrap();
}
