use super::*;
use omq_proto::{Message, MonitorEvent, Options, ReconnectPolicy, SocketType};
use std::time::Duration;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn rejected_alpn_is_a_handshake_failure() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = options(100);
        let address = omq_proto::IrohAddress::new(None, "accepted").unwrap();
        let listener = registry.reserve(&server_options, &address, 4).unwrap();
        listener.initialize().await.unwrap();
        let port = listener
            .node
            .endpoint()
            .await
            .unwrap()
            .addr()
            .ip_addrs()
            .find(|address| address.is_ipv4())
            .unwrap()
            .port();
        let mut client_options = options(101);
        client_options.connect_addr = Some(([127, 0, 0, 1], port).into());
        let client = registry.acquire(&client_options).unwrap();
        let wrong_service =
            omq_proto::IrohAddress::new(Some(server_options.public_key().unwrap()), "not-accepted")
                .unwrap();
        let error = client
            .connect(&wrong_service, &client_options)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::HandshakeFailed(_)), "{error:?}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handshake_stop_retires_a_silent_quic_session_and_explicit_connect_rearms_it() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = options(97);
        let address = omq_proto::IrohAddress::new(None, "handshake-stop").unwrap();
        let mut listener = registry.reserve(&server_options, &address, 4).unwrap();
        listener.initialize().await.unwrap();
        let port = listener
            .node
            .endpoint()
            .await
            .unwrap()
            .addr()
            .ip_addrs()
            .find(|address| address.is_ipv4())
            .unwrap()
            .port();
        let mut client_options = Options {
            iroh: options(98),
            ..Options::default()
                .handshake_timeout(Duration::from_millis(200))
                .reconnect_stop_handshake_failed(true)
        };
        client_options.iroh.connect_addr = Some(([127, 0, 0, 1], port).into());
        let client = typed_socket(registry, client_options, SocketType::Push);
        let mut monitor = client.monitor();
        client.connect(listener.endpoint.clone()).await.unwrap();
        let mut silent = listener.accept().await.unwrap();
        let mut signature = [0_u8; 10];
        silent.read_exact(&mut signature).await.unwrap();
        assert_eq!(signature[0], 0xff);
        loop {
            if matches!(
                monitor.recv().await.unwrap(),
                MonitorEvent::ConnectStopped { .. }
            ) {
                break;
            }
        }
        drop(silent);
        client.connect(listener.endpoint.clone()).await.unwrap();
        let rearmed = listener.accept().await.unwrap();
        client.close().await.unwrap();
        drop(rearmed);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_disconnect_cancels_backoff_releases_the_node_and_allows_reconnect() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let opts = Options {
            iroh: options(99),
            ..Options::default().reconnect(ReconnectPolicy::Fixed(Duration::from_secs(5)))
        };
        let endpoint = omq_proto::Endpoint::Iroh(
            omq_proto::IrohAddress::new(Some(opts.iroh.public_key().unwrap()), "cancel-backoff")
                .unwrap(),
        );
        let client = typed_socket(registry.clone(), opts.clone(), SocketType::Push);
        let mut monitor = client.monitor();
        client.connect(endpoint.clone()).await.unwrap();
        let node = registry.acquire(&opts.iroh).unwrap();
        let weak = Arc::downgrade(&node);
        drop(node);
        loop {
            if matches!(
                monitor.recv().await.unwrap(),
                MonitorEvent::ConnectDelayed { .. }
            ) {
                break;
            }
        }
        client.disconnect(endpoint.clone()).await.unwrap();
        assert!(
            weak.upgrade().is_none(),
            "no pending dial may retain the old node"
        );
        let server = typed_socket(registry, opts, SocketType::Pull);
        server.bind(endpoint.clone()).await.unwrap();
        client.connect(endpoint).await.unwrap();
        client.send(Message::single("rearmed")).await.unwrap();
        assert_eq!(server.recv().await.unwrap(), Message::single("rearmed"));
        client.close().await.unwrap();
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}
