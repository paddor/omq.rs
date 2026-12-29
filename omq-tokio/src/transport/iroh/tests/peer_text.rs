//! Close reasons come from the peer. They must not reach an error or a
//! monitor event with control characters, nor get lost.

use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const REASON: &[u8] = b"\x1b[31mbye\r\nforged";
const SANITIZED: &str = "closed by peer:  [31mbye  forged (code 7)";

/// Dial a service with a plain Iroh client, which picks its close reason.
async fn dial(
    client: &Node,
    server: &IrohOptions,
    port: u16,
    service: &str,
) -> iroh::endpoint::Connection {
    let key = server.public_key().unwrap();
    let alpn = omq_proto::IrohAddress::new(Some(key), service)
        .unwrap()
        .alpn();
    let address = iroh::EndpointAddr::new(iroh::PublicKey::from_bytes(&key).unwrap())
        .with_ip_addr(([127, 0, 0, 1], port).into());

    client
        .endpoint
        .get()
        .unwrap()
        .connect(address, &alpn)
        .await
        .unwrap()
}

async fn local_port(node: &Arc<Node>) -> u16 {
    let address = node.endpoint().await.unwrap().addr();
    address
        .ip_addrs()
        .find(|address| address.is_ipv4())
        .unwrap()
        .port()
}

#[tokio::test]
async fn stream_errors_carry_the_sanitized_close_reason() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = options(111);
        let address = omq_proto::IrohAddress::new(None, "reason").unwrap();
        let mut listener = registry.reserve(&server_options, &address, 4).unwrap();
        let port = local_port(&listener.node).await;
        let client = registry.acquire(&options(112)).unwrap();
        client.endpoint().await.unwrap();

        let connection = dial(&client, &server_options, port, "reason").await;
        let (mut send, _recv) = connection.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let mut stream = listener.accept().await.unwrap();
        stream.read_exact(&mut [0; 1]).await.unwrap();
        connection.close(7_u32.into(), REASON);

        let expected = format!("connection lost: {SANITIZED}");
        let read = stream.read_exact(&mut [0; 1]).await.unwrap_err();
        assert_eq!(read.kind(), std::io::ErrorKind::NotConnected);
        assert_eq!(read.to_string(), expected);
        let write = stream.write_all(b"x").await.unwrap_err();
        assert_eq!(write.kind(), std::io::ErrorKind::NotConnected);
        assert_eq!(write.to_string(), expected);
        let shutdown = stream.shutdown().await.unwrap_err();
        assert_eq!(shutdown.to_string(), expected);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_setup_reports_the_sanitized_close_reason() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = options(113);
        let server = socket(
            registry.clone(),
            omq_proto::Options {
                iroh: server_options.clone(),
                ..Default::default()
            },
        );
        let mut monitor = server.monitor();
        server.bind("iroh://*/setup").await.unwrap();
        let port = local_port(&registry.acquire(&server_options).unwrap()).await;
        let client = registry.acquire(&options(114)).unwrap();
        client.endpoint().await.unwrap();

        dial(&client, &server_options, port, "setup")
            .await
            .close(7_u32.into(), REASON);

        let message = loop {
            if let crate::MonitorEvent::AcceptFailed { failure, .. } = monitor.recv().await.unwrap()
            {
                break failure.message;
            }
        };
        assert!(message.ends_with(SANITIZED), "{message:?}");
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}
