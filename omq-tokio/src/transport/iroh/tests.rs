use super::*;

use omq_proto::IrohDiscoveryMode;

const DNS_ONLY: IrohDiscovery = IrohDiscovery {
    dns: IrohDiscoveryMode::Active,
    ..IrohDiscovery::NONE
};
const MDNS_ONLY: IrohDiscovery = IrohDiscovery {
    mdns: IrohDiscoveryMode::Active,
    ..IrohDiscovery::NONE
};
const MDNS_PASSIVE: IrohDiscovery = IrohDiscovery {
    mdns: IrohDiscoveryMode::Passive,
    ..IrohDiscovery::NONE
};

fn options(seed: u8) -> IrohOptions {
    let mut options = IrohOptions::default();
    options.set_secret_key(&[seed; 32]).unwrap();
    options.discovery = IrohDiscovery::NONE;
    options.relay_mode = IrohRelayMode::Disabled;
    options
}

#[tokio::test]
async fn bind_and_connect_require_a_key() {
    let mut keyless = options(100);
    let address = omq_proto::IrohAddress::new(Some(keyless.public_key().unwrap()), "peer").unwrap();
    keyless.set_secret_key(&[0; 32]).unwrap();
    let options = omq_proto::Options {
        iroh: keyless,
        ..Default::default()
    };
    let socket = socket(Arc::default(), options);

    let connect = socket.connect(omq_proto::Endpoint::Iroh(address)).await;
    assert!(matches!(connect, Err(Error::Config(_))), "{connect:?}");
    let bind = socket.bind("iroh://*/service").await;
    assert!(matches!(bind, Err(Error::Config(_))), "{bind:?}");
    socket.close().await.unwrap();
}

#[tokio::test]
async fn registry_shares_identical_tuples_and_releases_last_owner() {
    let registry = Registry::default();
    let opts = options(1);
    let a = registry.acquire(&opts).unwrap();
    let b = registry.acquire(&opts).unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    let weak = Arc::downgrade(&a);
    drop(a);
    assert!(weak.upgrade().is_some());
    drop(b);
    assert!(weak.upgrade().is_none());
    assert!(registry.acquire(&opts).is_ok());
}

#[tokio::test]
async fn handover_is_required_only_for_a_different_live_tuple() {
    let registry = Registry::default();
    let mut opts = options(2);
    let original = registry.acquire(&opts).unwrap();
    opts.discovery = DNS_ONLY;
    assert!(
        matches!(registry.acquire(&opts), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::AddrInUse)
    );
    opts.handover = true;
    let replacement = registry.acquire(&opts).unwrap();
    assert!(!Arc::ptr_eq(&original, &replacement));
    opts.handover = false;
    assert!(Arc::ptr_eq(&replacement, &registry.acquire(&opts).unwrap()));
    assert!(Registry::default().acquire(&opts).is_ok());
    drop(original);
    drop(replacement);
    opts.discovery = MDNS_ONLY;
    assert!(registry.acquire(&opts).is_ok());
}

#[tokio::test]
async fn hints_and_routing_options_do_not_split_nodes() {
    let registry = Registry::default();
    let mut opts = options(3);
    let node = registry.acquire(&opts).unwrap();
    opts.connect_addr = Some("127.0.0.1:54321".parse().unwrap());
    opts.set_connect_relay("https://example.com").unwrap();
    opts.random_routing_id = true;
    opts.set_relay_url("https://inactive.example.com").unwrap();
    assert_eq!(opts.relay_mode, IrohRelayMode::Disabled);
    assert!(Arc::ptr_eq(&node, &registry.acquire(&opts).unwrap()));

    let mut multi_a = options(33);
    multi_a.relay_mode = IrohRelayMode::Custom;
    multi_a
        .set_relay_url("https://b.example.com/, https://a.example.com")
        .unwrap();
    let mut multi_b = options(33);
    multi_b.relay_mode = IrohRelayMode::Custom;
    multi_b
        .set_relay_url("https://a.example.com,https://b.example.com")
        .unwrap();
    assert!(Arc::ptr_eq(
        &registry.acquire(&multi_a).unwrap(),
        &registry.acquire(&multi_b).unwrap()
    ));
}

#[tokio::test]
async fn services_are_unique_across_handover_and_unbind_releases_registration() {
    let registry = Arc::new(Registry::default());
    let opts = options(4);
    let address = omq_proto::IrohAddress::new(None, "one").unwrap();
    let first = registry.reserve(&opts, &address, 4).unwrap();
    assert!(registry.reserve(&opts, &address, 4).is_err());
    let mut handover = opts.clone();
    handover.discovery = DNS_ONLY;
    handover.handover = true;
    assert!(registry.reserve(&handover, &address, 4).is_err());
    let other = registry
        .reserve(&opts, &omq_proto::IrohAddress::new(None, "two").unwrap(), 4)
        .unwrap();
    assert!(Arc::ptr_eq(&first.node, &other.node));
    assert_eq!(first.node.services.lock().len(), 2);
    drop(first);
    assert_eq!(other.node.services.lock().len(), 1);
    assert!(registry.reserve(&opts, &address, 4).is_ok());
    let wrong = omq_proto::IrohAddress::new(Some(options(5).public_key().unwrap()), "one").unwrap();
    assert!(
        matches!(registry.reserve(&opts, &wrong, 4), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::AddrNotAvailable)
    );
}

#[tokio::test]
async fn published_services_share_socket_admission_from_the_first_dial() {
    let registry = Arc::new(Registry::default());
    let options = omq_proto::Options {
        iroh: options(44),
        max_pending_handshakes: 256,
        ..Default::default()
    };
    let setup = Registry::test_setup(1);
    let mut sibling = Registry::test_setup(1);
    sibling.admission = setup.admission.clone();
    let address = |name| omq_proto::IrohAddress::new(None, name).unwrap();
    let first = registry
        .reserve_configured(&options, &address("first"), sibling)
        .unwrap();
    let node = first.node.clone();
    let dial = |name| omq_proto::IrohAddress::new(Some(node.public_key), name).unwrap();
    let held = node.connect(&dial("first"), &options.iroh).await.unwrap();
    let second = registry
        .reserve_configured(&options, &address("second"), setup)
        .unwrap();
    assert_eq!(accept::budgets(&node).unwrap().0, 512);
    assert!(
        matches!(node.connect(&dial("second"),&options.iroh).await,Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::WouldBlock)
    );
    drop(held);

    drop(first);
    assert_eq!(accept::budgets(&node).unwrap().0, 256);
    node.connect(&dial("second"), &options.iroh).await.unwrap();
    drop(second);
    assert!(accept::budgets(&node).is_none());
}

#[tokio::test]
async fn offline_node_initialization_is_shared_and_has_no_relays() {
    let registry = Registry::default();
    let opts = options(6);
    let node = registry.acquire(&opts).unwrap();
    let (a, b) = tokio::join!(node.endpoint(), node.endpoint());
    let a = a.unwrap();
    assert!(std::ptr::eq(a, b.unwrap()));
    assert_eq!(a.id().as_bytes(), &opts.public_key().unwrap());
    assert!(a.addr().relay_urls().next().is_none());
    let closed = a.closed();
    drop(node);
    tokio::time::timeout(std::time::Duration::from_secs(5), closed)
        .await
        .unwrap();
}

#[tokio::test]
async fn direct_stream_authenticates_and_survives_unbind() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_options = options(7);
        let mut listener = registry
            .reserve(
                &server_options,
                &omq_proto::IrohAddress::new(None, "stream").unwrap(),
                4,
            )
            .unwrap();
        let addr = listener.node.endpoint().await.unwrap().addr();
        let target =
            omq_proto::IrohAddress::new(Some(server_options.public_key().unwrap()), "stream")
                .unwrap();
        let mut client_options = options(8);
        client_options.connect_addr = addr
            .ip_addrs()
            .find(|addr| addr.is_ipv4())
            .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())));
        assert!(client_options.connect_addr.is_some());
        let client_node = registry.acquire(&client_options).unwrap();
        let mut client = client_node.connect(&target, &client_options).await.unwrap();
        client.write_all(b"hello").await.unwrap();
        let mut server = listener.accept().await.unwrap();
        assert_eq!(server.remote_key(), client_options.public_key().unwrap());
        assert_eq!(server.local_key(), server_options.public_key().unwrap());
        assert_eq!(client.local_key(), client_options.public_key().unwrap());
        assert_eq!(client.remote_key(), server_options.public_key().unwrap());
        let mut bytes = [0; 5];
        server.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"hello");
        let weak = Arc::downgrade(&listener.node);
        drop(listener);
        assert!(weak.upgrade().is_some());
        server.write_all(b"world").await.unwrap();
        client.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"world");
        drop(server);
        client.shutdown().await.unwrap();
        client.shutdown().await.unwrap();
        assert!(weak.upgrade().is_none());
    })
    .await
    .unwrap();
}

fn socket(registry: Arc<Registry>, options: omq_proto::Options) -> crate::Socket {
    typed_socket(registry, options, omq_proto::SocketType::Pair)
}

fn typed_socket(
    registry: Arc<Registry>,
    options: omq_proto::Options,
    kind: omq_proto::SocketType,
) -> crate::Socket {
    crate::Socket::new_in(
        kind,
        options,
        crate::socket::handle::Build::native(None),
        crate::socket::handle::Placement {
            io_pool: &crate::context::IoPoolHandle::none(),
            inproc_registry: Arc::new(crate::transport::inproc::InprocRegistry::new()),
            iroh_registry: registry,
        },
    )
}

#[tokio::test]
async fn native_pair_uses_zmtp_with_public_key_routing_identity() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let server_opts = omq_proto::Options {
            iroh: options(9),
            handshake_timeout: None,
            ..Default::default()
        };
        let server_key = server_opts.iroh.public_key().unwrap();
        let node = registry.acquire(&server_opts.iroh).unwrap();
        let server = socket(registry.clone(), server_opts);
        let bound = server.bind("iroh://*/pair").await.unwrap();
        let addr = node.endpoint().await.unwrap().addr();
        let mut client_opts = omq_proto::Options {
            iroh: options(10),
            handshake_timeout: None,
            ..Default::default()
        };
        let client_key = client_opts.iroh.public_key().unwrap();
        client_opts.iroh.connect_addr = addr
            .ip_addrs()
            .find(|addr| addr.is_ipv4())
            .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())));
        let client = socket(registry, client_opts);
        client.connect(bound).await.unwrap();
        client
            .wait_connected(1, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        server
            .wait_connected(1, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            client.connections().await.unwrap()[0].identity.as_ref(),
            server_key
        );
        assert_eq!(
            server.connections().await.unwrap()[0].identity.as_ref(),
            client_key
        );
        client.send(omq_proto::Message::from("ping")).await.unwrap();
        assert_eq!(
            server.recv().await.unwrap().part_bytes(0).unwrap().as_ref(),
            b"ping"
        );
        server.send(omq_proto::Message::from("pong")).await.unwrap();
        assert_eq!(
            client.recv().await.unwrap().part_bytes(0).unwrap().as_ref(),
            b"pong"
        );
        client.close().await.unwrap();
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_self_connect_runs_zmtp_without_discovery() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let opts = omq_proto::Options {
            iroh: options(11),
            handshake_timeout: None,
            ..Default::default()
        };
        let node_key = opts.iroh.public_key().unwrap();
        let server = socket(registry.clone(), opts.clone());
        let client = socket(registry, opts);
        let explicit = omq_proto::Endpoint::Iroh(
            omq_proto::IrohAddress::new(Some(node_key), "explicit").unwrap(),
        );
        server.bind(explicit).await.unwrap();
        server.unbind("iroh://*/explicit").await.unwrap();
        let bound = server.bind("iroh://*/self").await.unwrap();
        client.connect(bound).await.unwrap();
        client
            .wait_connected(1, std::time::Duration::from_secs(3))
            .await
            .unwrap();
        server
            .wait_connected(1, std::time::Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(
            server.connections().await.unwrap()[0].identity.as_ref(),
            node_key
        );
        client.send(omq_proto::Message::from("self")).await.unwrap();
        assert_eq!(
            server.recv().await.unwrap().part_bytes(0).unwrap().as_ref(),
            b"self"
        );
        client.close().await.unwrap();
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn admission_stays_reserved_after_accept_until_zmtp_setup_finishes() {
    let registry = Arc::new(Registry::default());
    let opts = options(12);
    let address = omq_proto::IrohAddress::new(None, "admission").unwrap();
    let mut listener = registry.reserve(&opts, &address, 1).unwrap();
    let target =
        omq_proto::IrohAddress::new(Some(opts.public_key().unwrap()), "admission").unwrap();
    let client = listener.node.connect(&target, &opts).await.unwrap();
    let (server, reservation) = listener.accept_with_setup().await.unwrap();
    assert!(listener.node.connect(&target, &opts).await.is_err());
    drop(reservation);
    let next = listener.node.connect(&target, &opts).await.unwrap();
    drop((client, server, next));
}

#[tokio::test]
async fn irohauth_uses_transport_key_and_preserves_authenticated_metadata() {
    let registry = Arc::new(Registry::default());
    let mut opts = omq_proto::Options {
        iroh: options(13),
        ..Default::default()
    };
    let key = opts.iroh.public_key().unwrap();
    opts.identity = bytes::Bytes::from_static(b"routing-alias");
    opts.iroh.authenticator = Some(omq_proto::Authenticator::new_with_result(move |peer| {
        assert_eq!(peer.mechanism.as_bytes(), b"IROH");
        assert_eq!(peer.public_key, key);
        assert_eq!(
            peer.peer_address.as_deref(),
            Some(omq_proto::proto::z85::encode(&key).unwrap().as_str())
        );
        omq_proto::AuthenticationResult::allow().with_user_id("alice")
    }));
    let server = socket(registry.clone(), opts.clone());
    opts.iroh.authenticator = None;
    let client = socket(registry, opts);
    let bound = server.bind("iroh://*/auth").await.unwrap();
    client.connect(bound).await.unwrap();
    server
        .wait_connected(1, std::time::Duration::from_secs(3))
        .await
        .unwrap();
    client
        .wait_connected(1, std::time::Duration::from_secs(3))
        .await
        .unwrap();
    let connections = server.connections().await.unwrap();
    let auth = &connections[0].peer_info.as_ref().unwrap().authentication;
    assert_eq!(auth.public_key, Some(omq_proto::PeerPublicKey::Iroh(key)));
    assert_eq!(auth.user_id.as_deref(), Some(b"alice".as_slice()));
    assert_eq!(auth.mechanism.unwrap().as_bytes(), b"IROH");
    let outbound = client.connections().await.unwrap();
    let auth = &outbound[0].peer_info.as_ref().unwrap().authentication;
    assert_eq!(auth.public_key, Some(omq_proto::PeerPublicKey::Iroh(key)));
    assert_eq!(auth.user_id.as_deref(), Some(b"".as_slice()));
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn denied_iroh_admission_never_becomes_ready() {
    let registry = Arc::new(Registry::default());
    let mut opts = omq_proto::Options {
        iroh: options(14),
        ..Default::default()
    };
    let (called, mut calls) = tokio::sync::mpsc::unbounded_channel();
    opts.iroh.authenticator = Some(omq_proto::Authenticator::new(move |_| {
        let _ = called.send(());
        false
    }));
    let server = socket(registry.clone(), opts.clone());
    opts.iroh.authenticator = None;
    let client = socket(registry, opts);
    let bound = server.bind("iroh://*/denied").await.unwrap();
    client.connect(bound).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        client
            .wait_connected(1, std::time::Duration::from_millis(100))
            .await
            .is_err()
    );
    assert!(server.connections().await.unwrap().is_empty());
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn explicit_endpoint_snapshots_do_not_change_existing_binds() {
    let registry = Arc::new(Registry::default());
    let socket = socket(registry.clone(), omq_proto::Options::default());
    let first = options(15);
    let second = options(16);
    let address: omq_proto::Endpoint = "iroh://*/snapshot".parse().unwrap();
    let a = socket
        .bind_with_iroh_options(
            address.clone(),
            omq_proto::Options {
                iroh: first.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b = socket
        .bind_with_iroh_options(
            address,
            omq_proto::Options {
                iroh: second.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(a, b);
    assert!(
        registry
            .bindings
            .lock()
            .contains_key(&(first.public_key().unwrap(), "snapshot".into()))
    );
    assert!(
        registry
            .bindings
            .lock()
            .contains_key(&(second.public_key().unwrap(), "snapshot".into()))
    );
    socket.unbind(a).await.unwrap();
    assert!(
        !registry
            .bindings
            .lock()
            .contains_key(&(first.public_key().unwrap(), "snapshot".into()))
    );
    assert!(
        registry
            .bindings
            .lock()
            .contains_key(&(second.public_key().unwrap(), "snapshot".into()))
    );
    socket.close().await.unwrap();
}

mod patterns;
mod peer_text;

#[tokio::test]
async fn redial_keeps_the_original_node_alive_until_disconnect() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let opts = omq_proto::Options { iroh: options(61), ..Default::default() };
        let server = socket(registry.clone(), opts.clone());
        let bound = server.bind("iroh://*/retry-lifetime").await.unwrap();
        let node = registry.acquire(&opts.iroh).unwrap();
        let weak = Arc::downgrade(&node);
        drop(node);
        let client = socket(registry.clone(), opts.clone());
        client.connect(bound.clone()).await.unwrap();
        client.wait_connected(1, std::time::Duration::from_secs(3)).await.unwrap();
        let mut monitor = client.monitor();
        server.close().await.unwrap();
        loop {
            if matches!(monitor.recv().await.unwrap(), omq_proto::MonitorEvent::ConnectDelayed { .. }) {
                break;
            }
        }
        assert!(weak.upgrade().is_some(), "an active connect must keep its node across redials");
        let mut changed = opts.iroh.clone();
        changed.discovery = DNS_ONLY;
        assert!(matches!(registry.acquire(&changed), Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::AddrInUse));
        client.disconnect(bound).await.unwrap();
        client.close().await.unwrap();
    }).await.unwrap();
}

mod heartbeat;

mod routing;

mod network;

#[tokio::test]
async fn shutdown_cancels_initialization_and_prevents_new_acquisitions() {
    use futures::FutureExt;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for _ in 0..8 {
            let registry = Registry::default();
            let config = options(82);
            let node = registry.acquire(&config).unwrap();
            let (opened, ()) = tokio::join!(
                async { node.endpoint().await.cloned() },
                registry.shutdown().unwrap(),
            );
            match opened {
                Ok(endpoint) => assert!(endpoint.closed().now_or_never().is_some()),
                Err(error) => assert!(matches!(error, Error::Closed)),
            }
            assert!(matches!(registry.acquire(&config), Err(Error::Closed)));
            assert!(matches!(node.endpoint().await, Err(Error::Closed)));
            assert!(registry.shutdown().is_none());
        }
    })
    .await
    .unwrap();
}

mod access_rules;
mod backpressure;
mod buffers;
mod discovery;
mod fairness;
mod identities;
mod isolated;
mod limits;
mod migration;
mod pubsub;
mod reconnect;
mod reliability;
mod takeover;

#[cfg(feature = "curve")]
mod mixed_security;
