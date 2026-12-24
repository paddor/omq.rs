use super::*;
use omq_proto::{Message, Options, SocketType};
use std::time::Duration;

pub(super) async fn relay_only_node(registry: &Registry, options: &IrohOptions) -> Arc<Node> {
    let node = registry.acquire(options).unwrap();
    let endpoint = config::builder(options)
        .unwrap()
        .clear_ip_transports()
        .bind()
        .await
        .unwrap();
    endpoint.online().await;
    assert!(endpoint.addr().ip_addrs().next().is_none());
    assert!(endpoint.addr().relay_urls().next().is_some());
    node.endpoint.set(endpoint.clone()).unwrap();
    node.runtime.spawn(accept::run(
        endpoint,
        Arc::downgrade(&node),
        node.cancel.clone(),
    ));
    node
}

#[tokio::test]
async fn custom_relay_carries_zmtp_without_direct_ip_transports() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut config = iroh_relay::server::ServerConfig::default();
        config.relay = Some(iroh_relay::server::RelayConfig::new(([127, 0, 0, 1], 0)));
        let relay = iroh_relay::server::Server::spawn(config).await.unwrap();
        let url = format!("http://{}", relay.http_addr().unwrap());
        let registry = Arc::new(Registry::default());
        let mut server_options = options(71);
        server_options.relay_mode = IrohRelayMode::Custom;
        server_options.set_relay_url(&url).unwrap();
        let mut client_options = options(72);
        client_options.relay_mode = IrohRelayMode::Custom;
        client_options.set_relay_url(&url).unwrap();
        client_options.set_connect_relay(&url).unwrap();
        let server_node = relay_only_node(&registry, &server_options).await;
        let client_node = relay_only_node(&registry, &client_options).await;
        let server = typed_socket(
            registry.clone(),
            Options {
                iroh: server_options,
                ..Default::default()
            },
            SocketType::Rep,
        );
        let client = typed_socket(
            registry,
            Options {
                iroh: client_options,
                ..Default::default()
            },
            SocketType::Req,
        );
        let endpoint = server.bind("iroh://*/relay").await.unwrap();
        client.connect(endpoint).await.unwrap();
        let request = Message::multipart([vec![], vec![9; 128_000]]);
        client.send(request.clone()).await.unwrap();
        assert_eq!(server.recv().await.unwrap(), request);
        server.send(Message::single("via relay")).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), Message::single("via relay"));
        client.close().await.unwrap();
        server.close().await.unwrap();
        client_node.endpoint().await.unwrap().close().await;
        server_node.endpoint().await.unwrap().close().await;
        relay.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mdns_discovers_a_peer_without_connect_hints_or_relays() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let registry = Arc::new(Registry::default());
        let mut server_options = options(73);
        server_options.discovery = MDNS_ONLY;
        let mut client_options = options(74);
        client_options.discovery = MDNS_ONLY;
        let server = typed_socket(
            registry.clone(),
            Options {
                iroh: server_options,
                ..Default::default()
            },
            SocketType::Pair,
        );
        let client = typed_socket(
            registry,
            Options {
                iroh: client_options,
                ..Default::default()
            },
            SocketType::Pair,
        );
        let endpoint = server.bind("iroh://*/mdns").await.unwrap();
        client.connect(endpoint).await.unwrap();
        client.send(Message::single("discovered")).await.unwrap();
        assert_eq!(server.recv().await.unwrap(), Message::single("discovered"));
        server.send(Message::single("reply")).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), Message::single("reply"));
        client.close().await.unwrap();
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}
