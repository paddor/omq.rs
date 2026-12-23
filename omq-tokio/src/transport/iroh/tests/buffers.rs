use super::*;
use omq_proto::Options;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn socket_multipart_frames_larger_than_both_windows_make_progress() {
    use omq_proto::{Message, SocketType};
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let server_options = Options::default()
            .send_buffer_size(4096)
            .recv_buffer_size(2048);
        let client_options = Options::default()
            .send_buffer_size(2048)
            .recv_buffer_size(4096);
        let (rep, req) = super::patterns::pair_with_options(
            SocketType::Rep,
            SocketType::Req,
            server_options,
            client_options,
        )
        .await;
        for sequence in 0..3 {
            let message = Message::multipart([vec![], vec![sequence; 80_000], b"tail".to_vec()]);
            req.send(message.clone()).await.unwrap();
            assert_eq!(rep.recv().await.unwrap(), message);
            rep.send(message.clone()).await.unwrap();
            assert_eq!(req.recv().await.unwrap(), message);
        }
        req.close().await.unwrap();
        rep.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accepted_receive_window_limits_credit_before_any_application_bytes() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        for limit in [257, 513] {
            let mut listener = listener_with_buffers(
                &registry,
                "accepted-window",
                &Options::default().recv_buffer_size(limit),
            );
            listener.initialize().await.unwrap();
            let mut client = receive_limited_client(&registry, &listener, 4096).await;
            assert_eq!(client.write(&[1; 1024]).await.unwrap(), limit);
            let mut server = listener.accept().await.unwrap();
            let mut received = vec![0; limit];
            server.read_exact(&mut received).await.unwrap();
            assert!(received.iter().all(|byte| *byte == 1));
            assert_eq!(client.write(&[2; 1024]).await.unwrap(), limit);
            server.read_exact(&mut received).await.unwrap();
            assert!(received.iter().all(|byte| *byte == 2));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn outbound_receive_window_limits_initial_credit_and_resumes_after_reads() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let mut listener = buffered_listener(&registry, "receive-window", 4096);
        listener.initialize().await.unwrap();
        for limit in [257, 513] {
            let mut client = receive_limited_client(&registry, &listener, limit).await;
            client.write_all(&[1]).await.unwrap();
            let mut server = listener.accept().await.unwrap();
            assert_eq!(server.write(&[2; 1024]).await.unwrap(), limit);
            let mut received = vec![0; limit];
            client.read_exact(&mut received).await.unwrap();
            assert!(received.iter().all(|byte| *byte == 2));
            assert_eq!(server.write(&[3; 1024]).await.unwrap(), limit);
            client.read_exact(&mut received).await.unwrap();
            assert!(received.iter().all(|byte| *byte == 3));
        }
    })
    .await
    .unwrap();
}

async fn receive_limited_client(
    registry: &Arc<Registry>,
    listener: &Registration,
    limit: usize,
) -> IrohStream {
    let port = listener
        .node
        .endpoint()
        .await
        .unwrap()
        .addr()
        .ip_addrs()
        .find(|addr| addr.is_ipv4())
        .unwrap()
        .port();
    let mut config = options(103);
    config.connect_addr = Some(([127, 0, 0, 1], port).into());
    let node = registry.acquire(&config).unwrap();
    let omq_proto::Endpoint::Iroh(address) = &listener.endpoint else {
        unreachable!()
    };
    node.connect_with_buffers(
        address,
        &config,
        Buffers::from(&Options::default().recv_buffer_size(limit)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn quic_sends_keep_endpoint_default_for_services_sharing_a_node() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let mut first = buffered_listener(&registry, "small", 64);
        let mut second = buffered_listener(&registry, "large", 257);
        assert!(Arc::ptr_eq(&first.node, &second.node));
        first.initialize().await.unwrap();
        let port = first
            .node
            .endpoint()
            .await
            .unwrap()
            .addr()
            .ip_addrs()
            .find(|addr| addr.is_ipv4())
            .unwrap()
            .port();
        let mut config = options(103);
        config.connect_addr = Some(([127, 0, 0, 1], port).into());
        let client_node = registry.acquire(&config).unwrap();
        for listener in [&mut first, &mut second] {
            let omq_proto::Endpoint::Iroh(address) = &listener.endpoint else {
                unreachable!()
            };
            let mut client = client_node
                .connect_with_buffers(
                    address,
                    &config,
                    Buffers::from(&Options::default().send_buffer_size(128)),
                )
                .await
                .unwrap();
            // SNDBUF is deliberately not a network send-window override: both
            // directions keep the released Iroh endpoint default.
            assert_eq!(client.write(&[1; 1024]).await.unwrap(), 1024);
            let mut server = listener.accept().await.unwrap();
            assert_eq!(server.write(&[2; 1024]).await.unwrap(), 1024);
            let mut received = [0; 1024];
            server.read_exact(&mut received).await.unwrap();
            assert_eq!(received, [1; 1024]);
            client.read_exact(&mut received).await.unwrap();
            assert_eq!(received, [2; 1024]);
            client.write_all(&[3; 1024]).await.unwrap();
            server.read_exact(&mut received).await.unwrap();
            assert_eq!(received, [3; 1024]);
        }
    })
    .await
    .unwrap();
}

fn buffered_listener(registry: &Arc<Registry>, service: &str, send: usize) -> Registration {
    listener_with_buffers(
        registry,
        service,
        &Options::default().send_buffer_size(send),
    )
}

fn listener_with_buffers(
    registry: &Arc<Registry>,
    service: &str,
    options: &Options,
) -> Registration {
    let address = omq_proto::IrohAddress::new(None, service).unwrap();
    registry
        .reserve_configured(
            &Options {
                iroh: super::options(102),
                max_pending_handshakes: 4,
                ..options.clone()
            },
            &address,
            Registry::test_setup(4),
        )
        .unwrap()
}
