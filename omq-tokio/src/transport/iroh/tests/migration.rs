use super::*;
use iroh::endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks, WeakConnectionHandle};
use omq_proto::{Message, MonitorEvent, Options, SocketType};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug)]
struct ObserveConnection(mpsc::Sender<WeakConnectionHandle>);

impl EndpointHooks for ObserveConnection {
    fn after_handshake(
        &self,
        connection: &Connection,
    ) -> impl Future<Output = AfterHandshakeOutcome> {
        self.0.try_send(connection.weak_handle()).unwrap();
        std::future::ready(AfterHandshakeOutcome::Accept)
    }
}

async fn observed_node(
    registry: &Registry,
    options: &IrohOptions,
) -> (Arc<Node>, mpsc::Receiver<WeakConnectionHandle>) {
    let node = registry.acquire(options).unwrap();
    let (sender, receiver) = mpsc::channel(4);
    let endpoint = config::builder(options)
        .unwrap()
        .hooks(ObserveConnection(sender))
        .bind()
        .await
        .unwrap();
    endpoint.online().await;
    node.endpoint.set(endpoint.clone()).unwrap();
    node.runtime.spawn(accept::run(
        endpoint,
        Arc::downgrade(&node),
        node.cancel.clone(),
    ));
    (node, receiver)
}

fn relay_options(seed: u8, url: &str) -> Options {
    let mut iroh = options(seed);
    iroh.relay_mode = IrohRelayMode::Custom;
    iroh.set_relay_url(url).unwrap();
    iroh.set_connect_relay(url).unwrap();
    Options {
        iroh,
        ..Default::default()
    }
}

async fn exchange_ordered(router: &crate::Socket, dealer: &crate::Socket, key: [u8; 32]) {
    for sequence in 0_u32..32 {
        let body = Message::multipart([sequence.to_be_bytes().to_vec(), vec![], vec![9; 8192]]);
        dealer.send(body.clone()).await.unwrap();
        let received = router.recv().await.unwrap();
        assert_eq!(
            received.len(),
            4,
            "unexpected duplicate probe or incomplete message"
        );
        assert_eq!(received.part_bytes(0).unwrap().as_ref(), key);
        for part in 0..3 {
            assert_eq!(received.part_bytes(part + 1), body.part_bytes(part));
        }
        router.send_to(key, body.clone()).await.unwrap();
        assert_eq!(dealer.recv().await.unwrap(), body);
    }
}

#[tokio::test]
async fn relay_bootstrap_becomes_direct_without_reconnect_or_duplicate_probe() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut config = iroh_relay::server::ServerConfig::default();
        config.relay = Some(iroh_relay::server::RelayConfig::new(([127, 0, 0, 1], 0)));
        let relay = iroh_relay::server::Server::spawn(config).await.unwrap();
        let url = format!("http://{}", relay.http_addr().unwrap());
        let registry = Arc::new(Registry::default());
        let server_options = relay_options(93, &url);
        let server_node = registry.acquire(&server_options.iroh).unwrap();
        server_node.endpoint().await.unwrap().online().await;
        let mut client_options = relay_options(94, &url);
        client_options.probe_router = true;
        let key = client_options.iroh.public_key().unwrap();
        let (client_node, mut connections) = observed_node(&registry, &client_options.iroh).await;
        let router = typed_socket(registry.clone(), server_options, SocketType::Router);
        let dealer = typed_socket(registry, client_options, SocketType::Dealer);
        let mut monitor = dealer.monitor();
        let endpoint = router.bind("iroh://*/migration").await.unwrap();
        // No IP or discovery hint: the initial route can only use the relay.
        dealer.connect(endpoint).await.unwrap();
        let connection = connections.recv().await.unwrap().upgrade().unwrap();
        let probe = router.recv().await.unwrap();
        assert_eq!(probe.len(), 2);
        assert_eq!(probe.part_bytes(0).unwrap().as_ref(), key);
        assert!(probe.part_bytes(1).unwrap().is_empty());
        // The method item is not higher-ranked over Path's inner lifetime.
        #[expect(
            clippy::redundant_closure_for_method_calls,
            reason = "Path::is_ip fails wait_any's higher-ranked lifetime bound"
        )]
        connection
            .paths_stream()
            .wait_any(|path| path.is_ip())
            .await
            .unwrap();
        relay.shutdown().await.unwrap();
        exchange_ordered(&router, &dealer, key).await;
        assert!(connection.close_reason().is_none());
        assert!(matches!(
            connections.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        while let Ok(event) = monitor.try_recv() {
            assert!(!matches!(event, MonitorEvent::Disconnected { .. }));
        }
        drop(connection);
        dealer.close().await.unwrap();
        router.close().await.unwrap();
        client_node.endpoint().await.unwrap().close().await;
        server_node.endpoint().await.unwrap().close().await;
    })
    .await
    .unwrap();
}
