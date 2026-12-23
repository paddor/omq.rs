use super::*;
use omq_proto::{Endpoint, Message, Options, SocketType};
use std::time::Duration;

struct Bound {
    socket: crate::Socket,
    endpoint: Endpoint,
    node: Arc<Node>,
}

async fn bind(registry: Arc<Registry>, config: IrohOptions, service: &str) -> Bound {
    let node = network::relay_only_node(&registry, &config).await;
    let socket = typed_socket(
        registry,
        Options {
            iroh: config,
            ..Default::default()
        },
        SocketType::Rep,
    );
    let endpoint = socket.bind(format!("iroh://*/{service}")).await.unwrap();
    Bound {
        socket,
        endpoint,
        node,
    }
}

async fn exchange(
    registry: Arc<Registry>,
    config: &IrohOptions,
    bound: &Bound,
    body: &'static str,
) {
    let client = typed_socket(
        registry,
        Options {
            iroh: config.clone(),
            ..Default::default()
        },
        SocketType::Req,
    );
    client.connect(bound.endpoint.clone()).await.unwrap();
    let message = Message::single(body);
    client.send(message.clone()).await.unwrap();
    assert_eq!(bound.socket.recv().await.unwrap(), message);
    bound.socket.send(message.clone()).await.unwrap();
    assert_eq!(client.recv().await.unwrap(), message);
    client.close().await.unwrap();
}

#[tokio::test]
async fn same_key_handover_takes_relay_traffic_and_restores_the_old_node_on_close() {
    tokio::time::timeout(Duration::from_secs(30), check_takeover(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn separate_contexts_with_the_same_key_take_over_without_the_handover_flag() {
    tokio::time::timeout(Duration::from_secs(30), check_takeover(true))
        .await
        .unwrap();
}

async fn check_takeover(separate_contexts: bool) {
    let mut config = iroh_relay::server::ServerConfig::default();
    config.relay = Some(iroh_relay::server::RelayConfig::new(([127, 0, 0, 1], 0)));
    let relay = iroh_relay::server::Server::spawn(config).await.unwrap();
    let url = format!("http://{}", relay.http_addr().unwrap());
    let registry = Arc::new(Registry::default());
    let mut server_config = options(95);
    server_config.relay_mode = IrohRelayMode::Custom;
    server_config.set_relay_url(&url).unwrap();
    let mut client_config = options(96);
    client_config.relay_mode = IrohRelayMode::Custom;
    client_config.set_relay_url(&url).unwrap();
    client_config.set_connect_relay(&url).unwrap();
    let client_node = network::relay_only_node(&registry, &client_config).await;
    let old = bind(registry.clone(), server_config.clone(), "original").await;
    exchange(registry.clone(), &client_config, &old, "before takeover").await;
    let replacement_registry = if separate_contexts {
        Arc::new(Registry::default())
    } else {
        server_config.discovery = MDNS_ONLY;
        assert!(
            matches!(registry.acquire(&server_config), Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::AddrInUse)
        );
        server_config.handover = true;
        registry.clone()
    };
    let replacement = bind(replacement_registry, server_config, "replacement").await;
    assert!(!Arc::ptr_eq(&old.node, &replacement.node));
    exchange(
        registry.clone(),
        &client_config,
        &replacement,
        "after takeover",
    )
    .await;
    replacement.socket.close().await.unwrap();
    replacement.node.endpoint().await.unwrap().close().await;
    drop(replacement.node);
    exchange(registry, &client_config, &old, "original restored").await;
    old.socket.close().await.unwrap();
    old.node.endpoint().await.unwrap().close().await;
    client_node.endpoint().await.unwrap().close().await;
    relay.shutdown().await.unwrap();
}
