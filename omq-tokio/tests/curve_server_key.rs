//! CURVE connects that name their own server key.
#![cfg(feature = "curve")]

mod test_support;

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{
    AuthenticationResult, Authenticator, CurveKeypair, CurvePublicKey, CurveServerOptions,
    Endpoint, Error, MechanismPeerInfo, Message, MonitorEvent, MonitorStream, Options,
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
    client_with(peer_options(identity), server_public)
}

fn client_with(options: Options, server_public: CurvePublicKey) -> Socket {
    let options = options.curve_client(CurveKeypair::generate(), server_public);
    Socket::new(SocketType::Peer, options)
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

    // Another key cannot take over the identity of the dialed server. The
    // impostor tries once: another refusal could come after the checks below.
    let once = peer_options("b").reconnect(ReconnectPolicy::Disabled);
    let impostor = client_with(once, a.public());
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

/// A CURVE server of `kind` whose authenticator gives every client a user ID.
async fn server_with_users(
    kind: SocketType,
    identity: &'static str,
    user_id: impl Fn(&MechanismPeerInfo) -> Bytes + Send + Sync + 'static,
) -> Server {
    let keypair = CurveKeypair::generate();
    let mut server = CurveServerOptions::default();
    server.authenticator = Some(Authenticator::new_with_result(move |client| {
        AuthenticationResult::allow().with_user_id(user_id(client))
    }));
    let options = peer_options(identity).curve_server_with_options(keypair.clone(), server);
    let socket = Socket::new(kind, options);
    let endpoint = socket.bind(test_support::tcp_loopback(0)).await.unwrap();

    Server {
        socket,
        endpoint,
        keypair,
    }
}

/// The user ID of the next peer that connects. No peer may be refused because
/// of its identity.
async fn next_user(monitor: &mut MonitorStream) -> Option<Bytes> {
    next_event(monitor, |event| match event {
        MonitorEvent::HandshakeSucceeded { peer, .. } => Some(peer.authentication.user_id.clone()),
        MonitorEvent::HandshakeFailed { reason, .. } if reason.contains("principal") => {
            panic!("{reason}")
        }
        _ => None,
    })
    .await
}

/// Two servers that dial each other have two connections, and only the
/// accepted one has a user ID. Its key is that of the dialed server.
#[tokio::test]
async fn a_dialed_server_that_connects_back_keeps_its_identity() {
    for kind in [SocketType::Router, SocketType::Peer] {
        let user = |client: &MechanismPeerInfo| Bytes::copy_from_slice(&client.public_key);
        let a = server_with_users(kind, "a", user).await;
        let b = server_with_users(kind, "b", user).await;
        let mut at_a = a.socket.monitor();
        let mut at_b = b.socket.monitor();

        // The first connection is dialed for a and accepted for b, the second
        // one the other way round.
        for (from, to) in [(&a, &b), (&b, &a)] {
            from.socket
                .connect_with_curve_server_key(&to.endpoint, to.public())
                .await
                .unwrap();
            let users = (next_user(&mut at_a).await, next_user(&mut at_b).await);
            let key = Some(Bytes::copy_from_slice(&from.public().0));
            let expected = if from.endpoint == a.endpoint {
                (None, key)
            } else {
                (key, None)
            };
            assert_eq!(users, expected, "{kind:?}");
        }

        exchange((&a.socket, "a"), (&b.socket, "b")).await;
    }
}

/// The user ID of an authenticator still counts between two clients.
#[tokio::test]
async fn clients_with_one_key_and_two_user_ids_do_not_share_an_identity() {
    let users = std::sync::atomic::AtomicU8::new(0);
    let next = move |_: &MechanismPeerInfo| {
        let user = users.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Bytes::copy_from_slice(&[user])
    };
    let server = server_with_users(SocketType::Peer, "server", next).await;
    let mut monitor = server.socket.monitor();
    let keypair = CurveKeypair::generate();
    let connect = async || {
        let options = peer_options("client")
            .curve_client(keypair.clone(), server.public())
            .reconnect(ReconnectPolicy::Disabled);
        let client = Socket::new(SocketType::Peer, options);
        client.connect(&server.endpoint).await.unwrap();
        client
    };

    let first = connect().await;
    connected(&server.socket, 1).await;
    let _second = connect().await;
    let reason = next_event(&mut monitor, |event| match event {
        MonitorEvent::HandshakeFailed { reason, .. } => Some(reason),
        MonitorEvent::HandshakeSucceeded { peer, .. } => {
            assert_eq!(peer.authentication.user_id.as_deref(), Some(&[0][..]));
            None
        }
        _ => None,
    })
    .await;
    assert!(reason.contains("another principal"), "{reason}");
    exchange((&server.socket, "server"), (&first, "client")).await;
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
