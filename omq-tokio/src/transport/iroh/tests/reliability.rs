use super::*;
use omq_proto::{Endpoint, IrohAddress, Message, Options, SocketType};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

mod pressure;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_client_while_authentication_returns_releases_all_owners() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for approved in [false, true] {
            let registry = Arc::new(Registry::default());
            let (entered, mut entering) = tokio::sync::mpsc::channel(1);
            let gate = Arc::new(std::sync::Barrier::new(2));
            let callback_gate = gate.clone();
            let mut opts = Options {
                iroh: options(123),
                ..Default::default()
            };
            opts.iroh.authenticator = Some(omq_proto::Authenticator::new(move |_| {
                entered.try_send(()).unwrap();
                callback_gate.wait();
                approved
            }));
            let node = registry.acquire(&opts.iroh).unwrap();
            let weak = Arc::downgrade(&node);
            let server = typed_socket(registry.clone(), opts, SocketType::Pull);
            let bound = server.bind("iroh://*/auth-close").await.unwrap();
            let client = typed_socket(
                registry.clone(),
                direct_options(&node, 124).await,
                SocketType::Push,
            );
            client.connect(bound).await.unwrap();
            entering.recv().await.unwrap();
            let closing = tokio::spawn(client.close());
            // Authentication callbacks are synchronous user code. Release it
            // while the close command is in flight; do not require cancellation
            // to interrupt arbitrary callback code.
            tokio::task::spawn_blocking(move || gate.wait())
                .await
                .unwrap();
            closing.await.unwrap().unwrap();
            server.close().await.unwrap();
            // Zero linger returns before the driver releases its streams.
            // Observe the last owner dropping before registry shutdown can
            // cancel the node itself. The outer timeout still catches leaks.
            let dropped = node.cancel.clone();
            drop(node);
            dropped.cancelled().await;
            if let Some(closing) = registry.shutdown() {
                closing.await;
            }
            assert!(weak.upgrade().is_none());
            assert!(registry.bindings.lock().is_empty());
        }
    })
    .await
    .unwrap();
}

async fn direct_options(node: &Arc<Node>, seed: u8) -> Options {
    let port = node
        .endpoint()
        .await
        .unwrap()
        .addr()
        .ip_addrs()
        .find(|addr| addr.is_ipv4())
        .unwrap()
        .port();
    let mut opts = Options {
        iroh: options(seed),
        ..Default::default()
    };
    opts.iroh.connect_addr = Some(([127, 0, 0, 1], port).into());
    opts
}

#[tokio::test]
async fn disconnect_during_silent_handshake_releases_node_and_stream() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let mut listener = registry
            .reserve(&options(111), &IrohAddress::new(None, "cancel").unwrap(), 2)
            .unwrap();
        listener.initialize().await.unwrap();
        let opts = direct_options(&listener.node, 112).await;
        let node = registry.acquire(&opts.iroh).unwrap();
        let weak = Arc::downgrade(&node);
        drop(node);
        let client = typed_socket(registry.clone(), opts, SocketType::Push);
        client.connect(listener.endpoint.clone()).await.unwrap();
        let mut stream = listener.accept().await.unwrap();
        let mut greeting = [0; 10];
        stream.read_exact(&mut greeting).await.unwrap();
        client.disconnect(listener.endpoint.clone()).await.unwrap();
        let mut remainder = Vec::new();
        let _ = stream.read_to_end(&mut remainder).await;
        client.close().await.unwrap();
        assert!(weak.upgrade().is_none());
        drop(stream);
        drop(listener);
        if let Some(closing) = registry.shutdown() {
            closing.await;
        }
        assert!(registry.bindings.lock().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_interrupts_unresolved_discovery_and_pending_send() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let mut opts = Options {
            iroh: options(113),
            ..Options::default().send_hwm(1)
        };
        opts.iroh.discovery = MDNS_ONLY;
        let node = registry.acquire(&opts.iroh).unwrap();
        node.endpoint().await.unwrap();
        let client = typed_socket(registry.clone(), opts, SocketType::Push);
        let target = Endpoint::Iroh(
            IrohAddress::new(Some(options(114).public_key().unwrap()), "absent").unwrap(),
        );
        client.connect(target).await.unwrap();
        client.send(Message::single("queued")).await.unwrap();
        let sending = client.send(Message::single("pending"));
        tokio::pin!(sending);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut sending)
                .await
                .is_err()
        );
        let (closed, sent) = tokio::join!(client.clone().close(), sending);
        closed.unwrap();
        assert!(matches!(sent, Err(Error::Closed)));
        if let Some(closing) = registry.shutdown() {
            closing.await;
        }
        assert!(matches!(node.endpoint().await, Err(Error::Closed)));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_service_reservations_have_one_owner_and_can_be_reused() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let registry = Arc::new(Registry::default());
        for _ in 0..32 {
            let barrier = Arc::new(tokio::sync::Barrier::new(8));
            let mut tasks = Vec::new();
            for _ in 0..8 {
                let (registry, barrier) = (registry.clone(), barrier.clone());
                tasks.push(tokio::spawn(async move {
                    barrier.wait().await;
                    registry.reserve(&options(115), &IrohAddress::new(None, "contended").unwrap(), 2)
                }));
            }
            let results = futures::future::join_all(tasks).await;
            assert_eq!(results.iter().filter(|result| result.as_ref().unwrap().is_ok()).count(), 1);
            for result in &results {
                if let Err(error) = result.as_ref().unwrap() {
                    assert!(matches!(error, Error::Io(error) if error.kind() == std::io::ErrorKind::AddrInUse));
                }
            }
            drop(results);
            assert!(registry.bindings.lock().is_empty());
        }
        if let Some(closing) = registry.shutdown() { closing.await; }
    }).await.unwrap();
}

async fn churn_epoch(epoch: u64) {
    let registry = Arc::new(Registry::default());
    let opts = Options {
        iroh: options(116),
        ..Options::default().recv_hwm(2).recv_buffer_size(4096)
    };
    let node = registry.acquire(&opts.iroh).unwrap();
    let weak = Arc::downgrade(&node);
    let (server_kind, client_kind) = match epoch % 3 {
        0 => (SocketType::Rep, SocketType::Req),
        1 => (SocketType::Pull, SocketType::Push),
        _ => (SocketType::Router, SocketType::Dealer),
    };
    let server = typed_socket(registry.clone(), opts, server_kind);
    let bound = server.bind("iroh://*/churn").await.unwrap();
    let mut client_opts = direct_options(&node, 117).await;
    client_opts.send_hwm = 2;
    client_opts.send_buffer_size = Some(4096);
    let client = typed_socket(registry.clone(), client_opts, client_kind);
    drop(node);
    client.connect(bound.clone()).await.unwrap();
    if server_kind == SocketType::Pull {
        pipeline_burst(&server, &client, epoch).await;
    } else {
        exchange_turns(&server, &client, server_kind, epoch).await;
    }
    client.disconnect(bound).await.unwrap();
    client.close().await.unwrap();
    server.close().await.unwrap();
    if let Some(closing) = registry.shutdown() {
        closing.await;
    }
    assert!(registry.bindings.lock().is_empty());
    assert!(weak.upgrade().is_none());
    assert!(registry.closing.is_empty());
}

#[tokio::test]
async fn repeated_network_churn_releases_nodes_services_and_close_tasks() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for epoch in 0..64 {
            churn_epoch(epoch).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn concurrent_unbind_disconnect_and_rebind_connect_preserve_service_reuse() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let registry = Arc::new(Registry::default());
        let opts = Options {
            iroh: options(118),
            ..Default::default()
        };
        let node = registry.acquire(&opts.iroh).unwrap();
        let server = typed_socket(registry.clone(), opts, SocketType::Pull);
        let bound = server.bind("iroh://*/racing-reuse").await.unwrap();
        let client = typed_socket(
            registry.clone(),
            direct_options(&node, 119).await,
            SocketType::Push,
        );
        client.connect(bound.clone()).await.unwrap();
        for sequence in 0..32 {
            let body = Message::single(sequence.to_string());
            client.send(body.clone()).await.unwrap();
            assert_eq!(server.recv().await.unwrap(), body);
            let (unbound, disconnected) = tokio::join!(
                server.unbind(bound.clone()),
                client.disconnect(bound.clone())
            );
            unbound.unwrap();
            disconnected.unwrap();
            let (bound_again, connected) =
                tokio::join!(server.bind(bound.clone()), client.connect(bound.clone()));
            assert_eq!(bound_again.unwrap(), bound);
            connected.unwrap();
        }
        client.close().await.unwrap();
        server.close().await.unwrap();
        drop(node);
        if let Some(closing) = registry.shutdown() {
            closing.await;
        }
        assert!(registry.bindings.lock().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "six-hour Iroh reliability soak; run separately with --ignored --nocapture"]
async fn sustained_network_churn_preserves_multipart_and_releases_owners() {
    let seconds = std::env::var("OMQ_SOAK_DURATION_SECS")
        .map_or(21_600, |value| value.parse::<u64>().unwrap());
    assert!(seconds > 0);
    let started = Instant::now();
    let mut epoch = 0;
    let mut baseline = None;
    while started.elapsed() < Duration::from_secs(seconds) {
        tokio::time::timeout(Duration::from_secs(15), churn_epoch(epoch))
            .await
            .unwrap();
        epoch += 1;
        if epoch == 20 {
            baseline = resources();
        }
        if epoch % 100 == 0 {
            let current = resources();
            if let (Some((fds, memory)), Some((now_fds, now_memory))) = (baseline, current) {
                assert!(now_fds <= fds + 8, "descriptor growth: {fds} -> {now_fds}");
                assert!(
                    now_memory <= memory + 64 * 1024,
                    "RSS growth exceeds 64 MiB: {memory} -> {now_memory} KiB"
                );
            }
            eprintln!(
                "iroh soak: epochs={epoch} elapsed={:?} resources={current:?}",
                started.elapsed()
            );
        }
    }
    eprintln!(
        "iroh soak complete: epochs={epoch} elapsed={:?}",
        started.elapsed()
    );
}

fn resources() -> Option<(usize, usize)> {
    let descriptors = std::fs::read_dir("/proc/self/fd").ok()?.count();
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let memory = status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some((descriptors, memory))
}

async fn exchange_turns(
    server: &crate::Socket,
    client: &crate::Socket,
    server_kind: SocketType,
    epoch: u64,
) {
    for sequence in 0_u64..8 {
        let body = Message::multipart([
            epoch.to_be_bytes().to_vec(),
            sequence.to_be_bytes().to_vec(),
            vec![],
            vec![73; 16_384],
        ]);
        client.send(body.clone()).await.unwrap();
        let received = server.recv().await.unwrap();
        if server_kind == SocketType::Router {
            assert_eq!(received.len(), body.len() + 1);
            for part in 0..body.len() {
                assert_eq!(received.part_bytes(part + 1), body.part_bytes(part));
            }
            server
                .send_to(options(117).public_key().unwrap(), body.clone())
                .await
                .unwrap();
        } else {
            assert_eq!(received, body);
            if server_kind == SocketType::Rep {
                server.send(body.clone()).await.unwrap();
            }
        }
        if server_kind != SocketType::Pull {
            assert_eq!(client.recv().await.unwrap(), body);
        }
    }
}

async fn pipeline_burst(server: &crate::Socket, client: &crate::Socket, epoch: u64) {
    let body = |sequence: u64| {
        Message::multipart([
            epoch.to_be_bytes().to_vec(),
            sequence.to_be_bytes().to_vec(),
            vec![],
            vec![73; 80_000],
        ])
    };
    let sending = async {
        for sequence in 0..32 {
            client.send(body(sequence)).await.unwrap();
        }
    };
    tokio::pin!(sending);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut sending)
            .await
            .is_err(),
        "pipeline must encounter backpressure before draining"
    );
    let draining = async {
        for sequence in 0..32 {
            assert_eq!(server.recv().await.unwrap(), body(sequence));
        }
    };
    tokio::join!(sending, draining);
}
