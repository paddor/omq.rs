use super::*;
use omq_proto::{Endpoint, Message, Options, PeerPublicKey, SocketType};
use std::time::Duration;

/// Options of a socket without a key that reaches the server on loopback.
fn keyless(port: u16) -> Options {
    let mut iroh = IrohOptions::default();
    iroh.discovery = IrohDiscovery::NONE;
    iroh.relay_mode = IrohRelayMode::Disabled;
    iroh.connect_addr = Some(([127, 0, 0, 1], port).into());
    Options {
        iroh,
        ..Options::default()
    }
}

async fn port(node: &Arc<Node>) -> u16 {
    let address = node.endpoint().await.unwrap().addr();
    let port = address.ip_addrs().find(|address| address.is_ipv4());
    port.unwrap().port()
}

async fn push(options: Options, services: &[&Endpoint]) -> crate::Socket {
    let socket = typed_socket(Arc::default(), options, SocketType::Push);
    for service in services {
        socket.connect((*service).clone()).await.unwrap();
    }
    socket
        .wait_connected(services.len(), Duration::from_secs(5))
        .await
        .unwrap();
    socket
}

async fn peer_keys(socket: &crate::Socket) -> Vec<[u8; 32]> {
    let connections = socket.connections().await.unwrap();
    connections
        .iter()
        .filter_map(|peer| peer.peer_info.as_ref()?.authentication.public_key.clone())
        .map(|key| match key {
            PeerPublicKey::Iroh(key) => key,
            other => panic!("unexpected key {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn connects_of_one_socket_share_a_temporary_key() {
    let registry = Arc::new(Registry::default());
    let server = Options {
        iroh: options(101),
        ..Options::default()
    };
    let node = registry.acquire(&server.iroh).unwrap();
    let pull = typed_socket(registry, server, SocketType::Pull);
    let first = pull.bind("iroh://*/first").await.unwrap();
    let second = pull.bind("iroh://*/second").await.unwrap();
    let port = port(&node).await;

    let one = push(keyless(port), &[&first, &second]).await;
    pull.wait_connected(2, Duration::from_secs(5))
        .await
        .unwrap();
    let keys = peer_keys(&pull).await;
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1]);

    let other = push(keyless(port), &[&first]).await;
    pull.wait_connected(3, Duration::from_secs(5))
        .await
        .unwrap();
    let mut keys = peer_keys(&pull).await;
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(keys.len(), 2, "each socket has its own temporary key");

    other.send(Message::single("no key needed")).await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), pull.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.part_bytes(0).unwrap().as_ref(), b"no key needed");
    for socket in [one, other, pull] {
        socket.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_configured_key_is_kept_for_connects() {
    let registry = Arc::new(Registry::default());
    let server = Options {
        iroh: options(102),
        ..Options::default()
    };
    let node = registry.acquire(&server.iroh).unwrap();
    let pull = typed_socket(registry, server, SocketType::Pull);
    let service = pull.bind("iroh://*/keyed").await.unwrap();

    let mut keyed = keyless(port(&node).await);
    keyed.iroh.set_secret_key(&[103; 32]).unwrap();
    let key = keyed.iroh.public_key().unwrap();
    let push = push(keyed, &[&service]).await;
    pull.wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(peer_keys(&pull).await, [key]);
    push.close().await.unwrap();
    pull.close().await.unwrap();
}

#[tokio::test]
async fn binding_still_requires_a_key_after_a_connect() {
    let socket = typed_socket(Arc::default(), keyless(9), SocketType::Dealer);
    let key = options(104).public_key().unwrap();
    let address = omq_proto::IrohAddress::new(Some(key), "peer").unwrap();
    socket.connect(Endpoint::Iroh(address)).await.unwrap();

    let error = socket.bind("iroh://*/service").await.unwrap_err();
    assert!(matches!(error, Error::Config(_)), "{error}");
    socket.close().await.unwrap();
}
