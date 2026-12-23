//! CURVE connects that name their own server key.
#![cfg(feature = "curve")]

mod test_support;

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{
    CurveKeypair, CurvePublicKey, Endpoint, Error, Message, MonitorEvent, MonitorStream, Options,
    PeerPublicKey, ReconnectPolicy, Socket, SocketType,
};

const DEADLINE: Duration = Duration::from_secs(5);

fn peer_options(identity: &'static str) -> Options {
    Options::default()
        .identity(Bytes::from_static(identity.as_bytes()))
        .router_mandatory(true)
        .linger(Duration::ZERO)
        .reconnect(ReconnectPolicy::Fixed(Duration::from_millis(20)))
}

/// A PEER bound to loopback as a CURVE server with its own key.
struct Server {
    socket: Socket,
    endpoint: Endpoint,
    keypair: CurveKeypair,
}

impl Server {
    async fn start(identity: &'static str) -> Self {
        let keypair = CurveKeypair::generate();
        let any_port = test_support::tcp_loopback(0);
        Self::start_at(identity, keypair, any_port).await.unwrap()
    }

    async fn start_at(
        identity: &'static str,
        keypair: CurveKeypair,
        endpoint: Endpoint,
    ) -> omq_tokio::Result<Self> {
        let socket = Socket::new(
            SocketType::Peer,
            peer_options(identity).curve_server(keypair.clone()),
        );
        let endpoint = socket.bind(endpoint).await?;

        Ok(Self {
            socket,
            endpoint,
            keypair,
        })
    }

    fn public(&self) -> CurvePublicKey {
        self.keypair.public
    }
}

/// A PEER that only connects, with `server_public` as the socket's key.
fn client(identity: &'static str, server_public: CurvePublicKey) -> Socket {
    Socket::new(
        SocketType::Peer,
        peer_options(identity).curve_client(CurveKeypair::generate(), server_public),
    )
}

/// Send one message from `from` to `to` and check who it came from.
async fn deliver((from, from_id): (&Socket, &str), (to, to_id): (&Socket, &str)) {
    let body = format!("{from_id} to {to_id}");
    let message = Message::multipart([to_id.to_owned(), body.clone()]);
    from.send(message).await.unwrap();

    let received = tokio::time::timeout(DEADLINE, to.recv())
        .await
        .unwrap_or_else(|_| panic!("not delivered: {body}"))
        .unwrap();
    assert_eq!(received.part_slice(0), Some(from_id.as_bytes()));
    assert_eq!(received.part_slice(1), Some(body.as_bytes()));
}

async fn exchange(a: (&Socket, &str), b: (&Socket, &str)) {
    deliver(a, b).await;
    deliver(b, a).await;
}

async fn connected(socket: &Socket, peers: usize) {
    socket.wait_connected(peers, DEADLINE).await.unwrap();
}

/// Wait for the first event that `pick` accepts.
async fn next_event<T>(
    monitor: &mut MonitorStream,
    mut pick: impl FnMut(MonitorEvent) -> Option<T>,
) -> T {
    tokio::time::timeout(DEADLINE, async {
        loop {
            if let Some(found) = pick(monitor.recv().await.unwrap()) {
                return found;
            }
        }
    })
    .await
    .expect("event did not arrive")
}

#[tokio::test]
async fn one_socket_connects_to_servers_with_different_keys() {
    let a = Server::start("a").await;
    let b = Server::start("b").await;
    let c = Server::start("c").await;
    let client = client("client", a.public());

    client
        .connect_with_curve_server_key(&b.endpoint, b.public())
        .await
        .unwrap();
    client
        .connect_with_curve_server_key(c.endpoint.to_string(), c.public())
        .await
        .unwrap();
    // A plain connect still uses the socket's own server key.
    client.connect(&a.endpoint).await.unwrap();
    connected(&client, 3).await;

    for (server, identity) in [(&a, "a"), (&b, "b"), (&c, "c")] {
        connected(&server.socket, 1).await;
        exchange((&client, "client"), (&server.socket, identity)).await;
    }
}

#[tokio::test]
async fn a_bound_server_connects_to_another_server() {
    let a = Server::start("a").await;
    let b = Server::start("b").await;
    let client = client("client", a.public());

    a.socket
        .connect_with_curve_server_key(&b.endpoint, b.public())
        .await
        .unwrap();
    client.connect(&a.endpoint).await.unwrap();
    connected(&a.socket, 2).await;
    connected(&b.socket, 1).await;
    connected(&client, 1).await;

    exchange((&a.socket, "a"), (&b.socket, "b")).await;
    exchange((&client, "client"), (&a.socket, "a")).await;

    // The server b sees a's own public key.
    let peers = b.socket.connections().await.unwrap();
    let info = peers[0].peer_info.as_ref().unwrap();
    assert_eq!(
        info.authentication.public_key,
        Some(PeerPublicKey::Curve(a.public().0))
    );
}

#[tokio::test]
async fn a_wrong_server_key_never_connects_and_leaves_other_peers_alone() {
    let a = Server::start("a").await;
    let b = Server::start("b").await;
    let client = client("client", a.public());
    client.connect(&a.endpoint).await.unwrap();
    connected(&client, 1).await;
    connected(&a.socket, 1).await;

    let mut monitor = b.socket.monitor();
    client
        .connect_with_curve_server_key(&b.endpoint, CurveKeypair::generate().public)
        .await
        .unwrap();

    // Several attempts fail, and none of them gets through.
    for _ in 0..3 {
        next_event(&mut monitor, |event| match event {
            MonitorEvent::HandshakeFailed { .. } => Some(()),
            MonitorEvent::HandshakeSucceeded { .. } => panic!("connected with a wrong key"),
            _ => None,
        })
        .await;
        exchange((&client, "client"), (&a.socket, "a")).await;
    }

    let refused = client
        .send(Message::multipart(["b", "must not be sent"]))
        .await;
    assert!(matches!(refused, Err(Error::Unroutable)), "{refused:?}");
}

#[tokio::test]
async fn the_server_key_survives_a_server_restart() {
    let a = Server::start("a").await;
    // The socket's own server key matches no server here.
    let client = client("client", CurveKeypair::generate().public);
    let mut monitor = client.monitor();
    client
        .connect_with_curve_server_key(&a.endpoint, a.public())
        .await
        .unwrap();
    test_support::wait_for_handshake_on(&mut monitor).await;
    connected(&a.socket, 1).await;
    exchange((&client, "client"), (&a.socket, "a")).await;

    let Server {
        socket,
        endpoint,
        keypair,
    } = a;
    socket.close().await.unwrap();
    next_event(&mut monitor, |event| {
        matches!(event, MonitorEvent::Disconnected { .. }).then_some(())
    })
    .await;

    let restarted = Server::start_at("a", keypair, endpoint).await.unwrap();
    test_support::wait_for_handshake_on(&mut monitor).await;
    connected(&restarted.socket, 1).await;
    exchange((&client, "client"), (&restarted.socket, "a")).await;
}

#[tokio::test]
async fn an_identity_stays_with_the_server_key_it_was_dialed_with() {
    let a = Server::start("a").await;
    let b = Server::start("b").await;
    let mut monitor = a.socket.monitor();
    a.socket
        .connect_with_curve_server_key(&b.endpoint, b.public())
        .await
        .unwrap();
    let dialed = next_event(&mut monitor, |event| match event {
        MonitorEvent::HandshakeSucceeded { peer, .. } => Some(peer),
        _ => None,
    })
    .await;
    assert_eq!(
        dialed.authentication.public_key,
        Some(PeerPublicKey::Curve(b.public().0))
    );
    connected(&b.socket, 1).await;

    // Another key cannot take over the identity of the dialed server.
    let impostor = client("b", a.public());
    impostor.connect(&a.endpoint).await.unwrap();
    let reason = next_event(&mut monitor, |event| match event {
        MonitorEvent::HandshakeFailed { reason, .. } => Some(reason),
        MonitorEvent::HandshakeSucceeded { .. } => panic!("impostor took the identity"),
        _ => None,
    })
    .await;
    assert!(reason.contains("another principal"), "{reason}");
    exchange((&a.socket, "a"), (&b.socket, "b")).await;
    impostor.close().await.unwrap();

    // The dialed server can: it presents the same key when it connects.
    b.socket
        .connect_with_curve_server_key(&a.endpoint, a.public())
        .await
        .unwrap();
    next_event(&mut monitor, |event| match event {
        MonitorEvent::HandshakeSucceeded { peer, .. } => {
            assert_eq!(
                peer.authentication.public_key,
                dialed.authentication.public_key
            );
            Some(())
        }
        MonitorEvent::HandshakeFailed { reason, .. } if reason.contains("principal") => {
            panic!("{reason}")
        }
        _ => None,
    })
    .await;
}

#[tokio::test]
async fn a_socket_without_curve_refuses_a_server_key() {
    let options = [
        Options::default(),
        #[cfg(feature = "plain")]
        Options::default().plain_client("user", "password"),
        #[cfg(feature = "plain")]
        Options::default().plain_server(|_| true),
    ];

    for options in options {
        let socket = Socket::new(SocketType::Peer, options);
        let result = socket
            .connect_with_curve_server_key("tcp://127.0.0.1:9", CurveKeypair::generate().public)
            .await;
        assert!(matches!(result, Err(Error::Config(_))), "{result:?}");
        assert!(matches!(
            socket.disconnect("tcp://127.0.0.1:9").await,
            Err(Error::Unroutable)
        ));
    }
}

async fn connect_on_curve_socket(kind: SocketType, uri: &str) -> omq_tokio::Result<()> {
    let public = CurveKeypair::generate().public;
    let options = Options::default().curve_client(CurveKeypair::generate(), public);
    Socket::new(kind, options)
        .connect_with_curve_server_key(uri, public)
        .await
}

#[tokio::test]
async fn transports_without_curve_refuse_a_server_key() {
    let inproc = connect_on_curve_socket(SocketType::Peer, "inproc://curve-server-key").await;
    assert!(
        matches!(inproc, Err(Error::InvalidEndpoint(_))),
        "{inproc:?}"
    );

    let endpoints = [
        (SocketType::Radio, "udp://127.0.0.1:9"),
        (SocketType::Stream, "tcp://127.0.0.1:9"),
        #[cfg(target_os = "linux")]
        (SocketType::Peer, "shm://curve-server-key"),
        #[cfg(feature = "lz4")]
        (SocketType::Peer, "lz4+tcp://127.0.0.1:9"),
        #[cfg(feature = "zstd")]
        (SocketType::Peer, "zstd+tcp://127.0.0.1:9"),
        #[cfg(feature = "dart")]
        (SocketType::Peer, "dart://127.0.0.1:9"),
    ];

    for (kind, uri) in endpoints {
        let result = connect_on_curve_socket(kind, uri).await;
        assert!(matches!(result, Err(Error::Config(_))), "{uri}: {result:?}");
    }
}

#[cfg(feature = "iroh")]
#[tokio::test]
async fn iroh_refuses_a_server_key() {
    // The Ed25519 base point, a valid public key.
    let mut key = [0x66; 32];
    key[0] = 0x58;
    let address = omq_tokio::IrohAddress::new(Some(key), "curve").unwrap();
    let uri = Endpoint::Iroh(address).to_string();

    let result = connect_on_curve_socket(SocketType::Peer, &uri).await;
    assert!(matches!(result, Err(Error::Config(_))), "{result:?}");
}
