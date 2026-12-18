use super::*;
use omq_proto::{Message, MonitorEvent, Options, SocketType};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn silent_greeting() -> Vec<u8> {
    let mut bytes = vec![0; 64];
    bytes[0] = 0xff;
    bytes[9] = 0x7f;
    bytes[10] = 3;
    bytes[11] = 1;
    bytes[12..16].copy_from_slice(b"NULL");
    bytes.extend_from_slice(b"\x04\x1a\x05READY\x0bSocket-Type\x00\x00\x00\x04PULL");
    bytes
}

async fn ignore_pings(mut stream: IrohStream, remote_ttl: bool) {
    stream.write_all(&silent_greeting()).await.unwrap();
    if remote_ttl {
        // PING advertises two deciseconds of silence allowance and a context
        // which the peer must echo in PONG, even with local heartbeats disabled.
        stream
            .write_all(b"\x04\x0a\x04PING\x00\x02ttl")
            .await
            .unwrap();
    }
    let mut buffer = [0; 512];
    let mut received = Vec::new();
    while let Ok(count) = stream.read(&mut buffer).await {
        if count == 0 {
            break;
        }
        received.extend_from_slice(&buffer[..count]);
        assert!(received.len() <= 4096, "unexpected heartbeat output flood");
    }
    if remote_ttl {
        assert!(received.windows(8).any(|bytes| bytes == b"\x04PONGttl"));
    }
}

#[tokio::test]
async fn heartbeat_evicts_silent_session_without_closing_shared_node() {
    check_expiration(false).await;
}

#[tokio::test]
async fn remote_ttl_gets_pong_and_evicts_only_the_silent_session() {
    check_expiration(true).await;
}

fn heartbeat_options(remote_ttl: bool) -> Options {
    Options {
        iroh: options(71),
        ..if remote_ttl {
            Options::default()
        } else {
            Options::default()
                .heartbeat_interval(Duration::from_millis(50))
                .heartbeat_timeout(Duration::from_millis(150))
        }
    }
}

async fn check_expiration(remote_ttl: bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = heartbeat_options(remote_ttl);
        let node = registry.acquire(&server_options.iroh).unwrap();
        let server = typed_socket(registry.clone(), Options::default(), SocketType::Push);
        let mut monitor = server.monitor();
        let bound = server
            .bind_with_iroh_options("iroh://*/silent".parse().unwrap(), server_options.clone())
            .await
            .unwrap();
        let address = node.endpoint().await.unwrap().addr();
        let mut client_options = Options {
            iroh: options(72),
            ..Default::default()
        };
        client_options.iroh.connect_addr = address
            .ip_addrs()
            .find(|addr| addr.is_ipv4())
            .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())));
        let client_node = registry.acquire(&client_options.iroh).unwrap();
        let omq_proto::Endpoint::Iroh(target) = bound else {
            unreachable!()
        };
        let stream = client_node
            .connect(&target, &client_options.iroh)
            .await
            .unwrap();
        let silent = tokio::spawn(ignore_pings(stream, remote_ttl));
        loop {
            if matches!(
                monitor.recv().await.unwrap(),
                MonitorEvent::HandshakeSucceeded { .. }
            ) {
                break;
            }
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if matches!(
                    monitor.recv().await.unwrap(),
                    MonitorEvent::Disconnected { .. }
                ) {
                    break;
                }
            }
        })
        .await
        .expect("wall-clock ZMTP heartbeat must evict an unresponsive QUIC session");
        silent.await.unwrap();
        verify_shared_node(registry, server_options, client_options).await;
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn verify_shared_node(
    registry: Arc<Registry>,
    server_options: Options,
    client_options: Options,
) {
    let second = typed_socket(registry.clone(), server_options, SocketType::Push);
    let healthy = second.bind("iroh://*/healthy").await.unwrap();
    let pull = typed_socket(registry, client_options, SocketType::Pull);
    pull.connect(healthy).await.unwrap();
    second
        .wait_connected(1, Duration::from_secs(3))
        .await
        .unwrap();
    second.send(Message::from("still alive")).await.unwrap();
    assert_eq!(pull.recv().await.unwrap(), Message::from("still alive"));
    pull.close().await.unwrap();
    second.close().await.unwrap();
}
