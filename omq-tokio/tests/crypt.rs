//! CRYPT end-to-end integration tests over real transports.

#![cfg(feature = "crypt")]

mod test_support;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use omq_tokio::proto::MechanismName;
use omq_tokio::{
    CryptClientOptions, CryptServerOptions, CryptSuite, CurveKeypair, DisconnectReason, Endpoint,
    Message, MonitorEvent, MonitorStream, Options, PeerPublicKey, ReconnectPolicy, Socket,
    SocketType, XWingKeypair,
};

const DEADLINE: Duration = Duration::from_secs(5);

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
    .expect("the expected monitor event never came")
}

/// Mechanism and key of the next peer that completes its handshake.
async fn next_peer(monitor: &mut MonitorStream) -> (MechanismName, Option<PeerPublicKey>) {
    next_event(monitor, |event| match event {
        MonitorEvent::HandshakeSucceeded { peer, .. } => {
            let authentication = &peer.authentication;
            let mechanism = authentication.mechanism.unwrap();
            Some((mechanism, authentication.public_key.clone()))
        }
        _ => None,
    })
    .await
}

async fn exchange(client: &Socket, server: &Socket) {
    let large = Message::multipart([vec![], vec![42; 300_000]]);
    tokio::time::timeout(DEADLINE, async {
        for message in [Message::single("small"), large] {
            client.send(message.clone()).await.unwrap();
            assert_eq!(server.recv().await.unwrap(), message);
            server.send(message.clone()).await.unwrap();
            assert_eq!(client.recv().await.unwrap(), message);
        }
    })
    .await
    .expect("messages did not arrive");
}

/// A bound PAIR server with both kinds of keys.
struct Server {
    socket: Socket,
    endpoint: Endpoint,
    keypair: XWingKeypair,
    old_keypair: CurveKeypair,
}

impl Server {
    async fn start(
        configure: impl FnOnce(Options, &XWingKeypair, &CurveKeypair) -> Options,
    ) -> Self {
        Self::start_at(&test_support::tcp_loopback(0), configure)
            .await
            .unwrap()
    }

    async fn start_at(
        endpoint: &Endpoint,
        configure: impl FnOnce(Options, &XWingKeypair, &CurveKeypair) -> Options,
    ) -> omq_tokio::Result<Self> {
        let (keypair, old_keypair) = (XWingKeypair::generate(), CurveKeypair::generate());
        let options = configure(Options::default(), &keypair, &old_keypair);
        let socket = Socket::new(SocketType::Pair, options);
        let endpoint = socket.bind(endpoint).await?;

        Ok(Self {
            socket,
            endpoint,
            keypair,
            old_keypair,
        })
    }

    async fn connect(&self, configure: impl FnOnce(Options) -> Options) -> Socket {
        let options = Options::default().reconnect(ReconnectPolicy::Fixed(RETRY));
        let client = Socket::new(SocketType::Pair, configure(options));
        client.connect(&self.endpoint).await.unwrap();
        client
    }
}

const RETRY: Duration = Duration::from_millis(10);

fn crypt_only(options: Options, keypair: &XWingKeypair, _: &CurveKeypair) -> Options {
    options.crypt_server(keypair.clone())
}

fn curve_only(options: Options, _: &XWingKeypair, old: &CurveKeypair) -> Options {
    options.curve_server(old.clone())
}

fn with_fallback(options: Options, keypair: &XWingKeypair, old: &CurveKeypair) -> Options {
    let fallback = CryptServerOptions::new().curve_fallback(old.clone());
    options.crypt_server_with_options(keypair.clone(), fallback)
}

#[tokio::test]
async fn anonymous_and_known_clients_exchange_messages() {
    for client_key in [None, Some(XWingKeypair::generate())] {
        let server = Server::start(crypt_only).await;
        let mut at_server = server.socket.monitor();
        let public = server.keypair.public().clone();
        let client = server
            .connect(|options| match &client_key {
                None => options.crypt_client(public),
                Some(keypair) => options.crypt_client_with_options(
                    public,
                    CryptClientOptions::new().keypair(keypair.clone()),
                ),
            })
            .await;

        let expected = client_key.map(|pair| PeerPublicKey::XWing(pair.public().clone()));
        assert_eq!(
            next_peer(&mut at_server).await,
            (MechanismName::CRYPT, expected)
        );
        exchange(&client, &server.socket).await;
    }
}

#[tokio::test]
async fn a_wrong_server_key_never_connects() {
    let server = Server::start(crypt_only).await;
    let mut at_server = server.socket.monitor();
    let wrong = XWingKeypair::generate().public().clone();
    let client = server.connect(|options| options.crypt_client(wrong)).await;

    next_event(&mut at_server, |event| match event {
        MonitorEvent::HandshakeFailed { reason, .. } => {
            assert!(reason.contains("HELLO decrypt failed"), "{reason}");
            Some(())
        }
        MonitorEvent::HandshakeSucceeded { .. } => panic!("connected with a wrong key"),
        _ => None,
    })
    .await;
    client.close().await.unwrap();
}

#[tokio::test]
async fn a_denied_client_stops_and_is_not_dialed_again() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed = attempts.clone();
    let server = Server::start(|options, keypair, _| {
        let deny = CryptServerOptions::new().authenticator(move |peer| {
            assert_eq!(peer.crypt_suite, Some(CryptSuite::XWingKey));
            assert!(peer.xwing_public_key.is_none());
            observed.fetch_add(1, Ordering::SeqCst);
            false
        });
        options.crypt_server_with_options(keypair.clone(), deny)
    })
    .await;
    let public = server.keypair.public().clone();
    let client = Socket::new(
        SocketType::Pair,
        Options::default()
            .reconnect(ReconnectPolicy::Fixed(RETRY))
            .crypt_client(public),
    );
    let mut monitor = client.monitor();
    client.connect(&server.endpoint).await.unwrap();

    let refusal = next_event(&mut monitor, |event| match event {
        MonitorEvent::ConnectStopped {
            reason: DisconnectReason::HandshakeRefused(refusal),
            ..
        } => Some(refusal),
        _ => None,
    })
    .await;
    assert_eq!(refusal.mechanism, MechanismName::CRYPT);
    assert_eq!(refusal.status_code(), Some(400));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

/// Answers every connection with a CRYPT greeting and a plaintext ERROR,
/// as an attacker in the path can. Counts the connections.
fn forging_server() -> (Endpoint, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("tcp://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let accepted = count.clone();

    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut greeting = [0; 64];
            if stream.read_exact(&mut greeting).is_err() {
                continue;
            }
            // Signature, version 3.2, mechanism, as-server, filler.
            greeting[12..].fill(0);
            greeting[12..17].copy_from_slice(b"CRYPT");
            accepted.fetch_add(1, Ordering::SeqCst);
            let _ = stream.write_all(&greeting);
            let _ = stream.write_all(b"\x04\x0a\x05ERROR\x03400");
        }
    });

    (endpoint, count)
}

#[tokio::test]
async fn a_forged_refusal_does_not_stop_the_client() {
    let (endpoint, accepted) = forging_server();
    let server_key = XWingKeypair::generate();
    let client = Socket::new(
        SocketType::Pair,
        Options::default()
            .reconnect(ReconnectPolicy::Fixed(RETRY))
            .crypt_client(server_key.public().clone()),
    );
    let mut monitor = client.monitor();
    client.connect(&endpoint).await.unwrap();

    for _ in 0..3 {
        next_event(&mut monitor, |event| match event {
            MonitorEvent::HandshakeFailed { .. } => Some(()),
            MonitorEvent::ConnectStopped { reason, .. } => panic!("stopped: {reason:?}"),
            _ => None,
        })
        .await;
    }
    assert!(accepted.load(Ordering::SeqCst) >= 3);
    client.close().await.unwrap();
}

#[tokio::test]
async fn curve_serves_the_peer_that_lacks_crypt() {
    let old_client = CurveKeypair::generate();
    for upgraded_side in ["server", "client"] {
        let server = if upgraded_side == "server" {
            Server::start(with_fallback).await
        } else {
            Server::start(curve_only).await
        };
        let mut at_server = server.socket.monitor();
        let old_server = server.old_keypair.public;
        let client = server
            .connect(|options| {
                if upgraded_side == "server" {
                    return options.curve_client(old_client.clone(), old_server);
                }
                let fallback =
                    CryptClientOptions::new().curve_fallback(old_client.clone(), old_server);
                let new_server = server.keypair.public().clone();
                options.crypt_client_with_options(new_server, fallback)
            })
            .await;

        let expected = Some(PeerPublicKey::Curve(old_client.public.0));
        assert_eq!(
            next_peer(&mut at_server).await,
            (MechanismName::CURVE, expected),
            "{upgraded_side}"
        );
        exchange(&client, &server.socket).await;
    }
}

/// One authenticator decides about CRYPT and CURVE clients, and can tell
/// them apart.
#[tokio::test]
async fn one_authenticator_serves_both_mechanisms() {
    let (known, old_known) = (XWingKeypair::generate(), CurveKeypair::generate());
    let allowed = (known.public().clone(), old_known.public.0);
    let server = Server::start(|options, keypair, old| {
        let fallback = CryptServerOptions::new()
            .curve_fallback(old.clone())
            .authenticator(move |peer| match peer.mechanism {
                MechanismName::CRYPT => peer.xwing_public_key.as_ref() == Some(&allowed.0),
                MechanismName::CURVE => peer.public_key == allowed.1,
                _ => false,
            });
        options.crypt_server_with_options(keypair.clone(), fallback)
    })
    .await;
    let mut at_server = server.socket.monitor();

    let public = server.keypair.public().clone();
    let client = server
        .connect(|options| {
            let keys = CryptClientOptions::new().keypair(known.clone());
            options.crypt_client_with_options(public, keys)
        })
        .await;
    assert_eq!(next_peer(&mut at_server).await.0, MechanismName::CRYPT);
    exchange(&client, &server.socket).await;
    client.close().await.unwrap();

    let old_server = server.old_keypair.public;
    let client = server
        .connect(|options| options.curve_client(old_known.clone(), old_server))
        .await;
    assert_eq!(next_peer(&mut at_server).await.0, MechanismName::CURVE);
    exchange(&client, &server.socket).await;
}

#[tokio::test]
async fn crypt_alone_refuses_curve() {
    let server = Server::start(crypt_only).await;
    let mut at_server = server.socket.monitor();
    let old_server = server.old_keypair.public;
    let client = server
        .connect(|options| options.curve_client(CurveKeypair::generate(), old_server))
        .await;

    next_event(&mut at_server, |event| match event {
        MonitorEvent::HandshakeFailed { reason, .. } => {
            assert!(reason.contains("mismatch"), "{reason}");
            Some(())
        }
        MonitorEvent::HandshakeSucceeded { .. } => panic!("fell back without CURVE keys"),
        _ => None,
    })
    .await;
    client.close().await.unwrap();
}

#[tokio::test]
async fn a_client_reconnects_after_a_server_restart() {
    let server = Server::start(crypt_only).await;
    let public = server.keypair.public().clone();
    let client = server.connect(|options| options.crypt_client(public)).await;
    exchange(&client, &server.socket).await;

    let keypair = server.keypair.clone();
    server.socket.close().await.unwrap();
    let restarted = Server::start_at(&server.endpoint, |options, _, _| {
        options.crypt_server(keypair)
    })
    .await
    .unwrap();
    exchange(&client, &restarted.socket).await;
}

#[cfg(feature = "ws")]
mod websocket {
    use omq_tokio::Error;

    use super::*;

    fn any_port() -> Endpoint {
        "ws://127.0.0.1:0/".parse().unwrap()
    }

    #[tokio::test]
    async fn crypt_without_curve_keys_is_a_config_error() {
        let server = Server::start_at(&any_port(), crypt_only).await;
        assert!(matches!(server, Err(Error::Config(_))));

        let public = XWingKeypair::generate().public().clone();
        let client = Socket::new(SocketType::Pair, Options::default().crypt_client(public));
        let result = client.connect("ws://127.0.0.1:9/").await;
        assert!(matches!(result, Err(Error::Config(_))), "{result:?}");
    }

    #[tokio::test]
    async fn both_keys_use_curve() {
        let server = Server::start_at(&any_port(), with_fallback).await.unwrap();
        let mut at_server = server.socket.monitor();
        let keys = CryptClientOptions::new()
            .curve_fallback(CurveKeypair::generate(), server.old_keypair.public);
        let public = server.keypair.public().clone();
        let client = server
            .connect(|options| options.crypt_client_with_options(public, keys))
            .await;

        assert_eq!(next_peer(&mut at_server).await.0, MechanismName::CURVE);
        exchange(&client, &server.socket).await;
    }
}
