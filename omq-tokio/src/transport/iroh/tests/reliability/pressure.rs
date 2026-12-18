use super::*;
use omq_proto::MonitorEvent;
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn stalled_handshakes_hit_admission_limit_and_recover_after_cancellation() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let registry = Arc::new(Registry::default());
        let mut opts = Options {
            iroh: options(130),
            ..Default::default()
        };
        opts.max_pending_handshakes = 2;
        opts.handshake_timeout = Some(Duration::from_secs(10));
        let node = registry.acquire(&opts.iroh).unwrap();
        let server = typed_socket(registry.clone(), opts, SocketType::Pull);
        let bound = server.bind("iroh://*/pressure").await.unwrap();
        let Endpoint::Iroh(address) = &bound else {
            unreachable!()
        };
        let opts = direct_options(&node, 131).await;
        let client_node = registry.acquire(&opts.iroh).unwrap();
        let mut streams = Vec::new();
        for _ in 0..2 {
            let mut stream = client_node.connect(address, &opts.iroh).await.unwrap();
            stream.write_all(&[0xff]).await.unwrap();
            let mut greeting = [0; 10];
            stream.read_exact(&mut greeting).await.unwrap();
            streams.push(stream);
        }
        let mut monitor = server.monitor();
        let third = client_node.connect(address, &opts.iroh).await;
        if let Ok(mut stream) = third {
            let _ = stream.write_all(&[0xff]).await;
        }
        loop {
            if let MonitorEvent::AcceptFailed { failure, .. } = monitor.recv().await.unwrap() {
                assert_eq!(failure.kind, std::io::ErrorKind::WouldBlock);
                break;
            }
        }
        assert!(server.connections().await.unwrap().is_empty());
        drop(streams);
        let client = typed_socket(registry.clone(), opts, SocketType::Push);
        client.connect(bound).await.unwrap();
        client.send(Message::single("recovered")).await.unwrap();
        assert_eq!(server.recv().await.unwrap(), Message::single("recovered"));
        client.close().await.unwrap();
        server.close().await.unwrap();
        drop(client_node);
        drop(node);
        if let Some(closing) = registry.shutdown() {
            closing.await;
        }
    })
    .await
    .unwrap();
}

fn payload(sequence: u32) -> Message {
    Message::multipart([sequence.to_be_bytes().to_vec(), vec![], vec![19; 80_000]])
}

async fn slow_peer(
    registry: Arc<Registry>,
    node: &Arc<Node>,
    bound: &Endpoint,
    seed: u8,
) -> crate::Socket {
    let mut opts = direct_options(node, seed).await;
    opts.recv_hwm = 1;
    opts.recv_buffer_size = Some(4096);
    let dealer = typed_socket(registry, opts, SocketType::Dealer);
    dealer.connect(bound.clone()).await.unwrap();
    dealer.send(Message::single("ready")).await.unwrap();
    dealer
}

#[tokio::test]
async fn many_backed_up_peers_do_not_block_a_healthy_routing_destination() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let registry = Arc::new(Registry::default());
        let opts = Options {
            iroh: options(140),
            ..Options::default()
                .send_hwm(2)
                .send_buffer_size(4096)
                .router_mandatory(true)
        };
        let node = registry.acquire(&opts.iroh).unwrap();
        let router = typed_socket(registry.clone(), opts, SocketType::Router);
        let bound = router.bind("iroh://*/slow-consumers").await.unwrap();
        let mut peers = Vec::new();
        let mut blocked = Vec::new();
        for seed in 141..=149 {
            let dealer = slow_peer(registry.clone(), &node, &bound, seed).await;
            let ready = router.recv().await.unwrap();
            let key = options(seed).public_key().unwrap();
            assert_eq!(ready.part_bytes(0).unwrap().as_ref(), key);
            if seed < 149 {
                blocked.push(fill_peer(&router, key).await);
            }
            peers.push(dealer);
        }
        router
            .send_to(
                options(149).public_key().unwrap(),
                Message::single("healthy"),
            )
            .await
            .unwrap();
        assert_eq!(peers[8].recv().await.unwrap(), Message::single("healthy"));
        for (dealer, (last, sending)) in peers.iter().zip(blocked) {
            let draining = async {
                for sequence in 0..=last {
                    assert_eq!(dealer.recv().await.unwrap(), payload(sequence));
                }
            };
            let (sent, ()) = tokio::join!(sending, draining);
            sent.unwrap();
        }
        for peer in peers {
            peer.close().await.unwrap();
        }
        router.close().await.unwrap();
        drop(node);
        if let Some(closing) = registry.shutdown() {
            closing.await;
        }
    })
    .await
    .unwrap();
}

async fn fill_peer(
    router: &crate::Socket,
    key: [u8; 32],
) -> (u32, futures::future::BoxFuture<'_, omq_proto::Result<()>>) {
    for sequence in 0..64 {
        let mut sending = Box::pin(router.send_to(key, payload(sequence)));
        if let Ok(result) = tokio::time::timeout(Duration::from_millis(100), &mut sending).await {
            result.unwrap();
        } else {
            return (sequence, sending);
        }
    }
    panic!("a stalled peer must exert bounded backpressure");
}
