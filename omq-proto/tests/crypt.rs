//! CRYPT over whole connections: greetings, versions, and the choice
//! between CRYPT and CURVE (draft RFC 55).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::{Bytes, BytesMut};
use omq_proto::proto::command::Command;
use omq_proto::proto::connection::{Connection, ConnectionConfig, Event, Role};
use omq_proto::proto::greeting::{GREETING_LEN, Greeting};
use omq_proto::proto::{MechanismName, PeerProperties};
use omq_proto::{
    CryptClientOptions, CryptServerOptions, CurveKeypair, CurveServerOptions, Error,
    MechanismSetup, Message, PeerPublicKey, Result, SocketType, XWingKeypair,
};

/// Octets through the minor version, which both peers send first.
const VERSION_LEN: usize = 12;
const MINOR: usize = 11;

/// The keys of one server and one client for both mechanisms.
struct Keys {
    server: XWingKeypair,
    client: XWingKeypair,
    old_server: CurveKeypair,
    old_client: CurveKeypair,
}

/// Which mechanisms a peer has keys for.
#[derive(Clone, Copy, Debug)]
enum Has {
    Curve,
    Crypt,
    Both,
}

impl Keys {
    fn new() -> Self {
        Self {
            server: XWingKeypair::generate(),
            client: XWingKeypair::generate(),
            old_server: CurveKeypair::generate(),
            old_client: CurveKeypair::generate(),
        }
    }

    fn server(&self, has: Has) -> Connection {
        let mut options = CryptServerOptions::new();
        if matches!(has, Has::Both) {
            options = options.curve_fallback(self.old_server.clone());
        }

        let mechanism = if matches!(has, Has::Curve) {
            MechanismSetup::CurveServer {
                our_keypair: self.old_server.clone(),
                options: CurveServerOptions::default(),
            }
        } else {
            MechanismSetup::CryptServer {
                our_keypair: self.server.clone(),
                options,
            }
        };
        connection(Role::Server, SocketType::Pub, mechanism)
    }

    fn client(&self, has: Has) -> Connection {
        let mut options = CryptClientOptions::new().keypair(self.client.clone());
        if matches!(has, Has::Both) {
            options = options.curve_fallback(self.old_client.clone(), self.old_server.public);
        }

        let mechanism = if matches!(has, Has::Curve) {
            MechanismSetup::CurveClient {
                our_keypair: self.old_client.clone(),
                server_public: self.old_server.public,
            }
        } else {
            MechanismSetup::CryptClient {
                server_public: self.server.public().clone(),
                options,
            }
        };
        connection(Role::Client, SocketType::Sub, mechanism)
    }
}

fn connection(role: Role, socket_type: SocketType, mechanism: MechanismSetup) -> Connection {
    Connection::new(ConnectionConfig::new(role, socket_type).mechanism(mechanism))
}

fn take_output(connection: &mut Connection) -> Bytes {
    let mut all = BytesMut::new();
    loop {
        let chunk = connection.poll_transmit();
        if chunk.is_empty() {
            return all.freeze();
        }
        connection.advance_transmit(chunk.len());
        all.extend_from_slice(&chunk);
    }
}

/// Carry bytes both ways until neither side sends. `edit` sees each chunk
/// and its offset in its stream.
fn pump_with(
    client: &mut Connection,
    server: &mut Connection,
    mut edit: impl FnMut(usize, &mut [u8]),
) -> Result<()> {
    let (mut sent_by_client, mut sent_by_server) = (0, 0);
    loop {
        let mut from_client = BytesMut::from(take_output(client));
        let mut from_server = BytesMut::from(take_output(server));
        if from_client.is_empty() && from_server.is_empty() {
            return Ok(());
        }

        edit(sent_by_client, &mut from_client);
        edit(sent_by_server, &mut from_server);
        sent_by_client += from_client.len();
        sent_by_server += from_server.len();
        server.handle_input(from_client.freeze())?;
        client.handle_input(from_server.freeze())?;
    }
}

fn pump(client: &mut Connection, server: &mut Connection) -> Result<()> {
    pump_with(client, server, |_, _| {})
}

/// The mechanism and key that a completed handshake recorded.
fn handshake(connection: &mut Connection) -> (u8, PeerProperties) {
    match connection.poll_event() {
        Some(Event::HandshakeSucceeded {
            peer_minor,
            peer_properties,
        }) => (peer_minor, (*peer_properties).clone()),
        other => panic!("expected a completed handshake, got {other:?}"),
    }
}

fn mechanism_of(connection: &mut Connection) -> MechanismName {
    let (_, properties) = handshake(connection);
    properties.authentication.mechanism.unwrap()
}

#[test]
fn greetings_without_crypt_keys_do_not_change() {
    let keys = Keys::new();
    for (mut connection, mechanism, as_server) in [
        (keys.client(Has::Curve), MechanismName::CURVE, false),
        (keys.server(Has::Curve), MechanismName::CURVE, true),
        (
            connection(Role::Client, SocketType::Sub, MechanismSetup::Null),
            MechanismName::NULL,
            false,
        ),
    ] {
        let mut expected = BytesMut::new();
        Greeting::current(mechanism, as_server).encode(&mut expected);
        assert_eq!(expected[MINOR], 1);
        assert_eq!(take_output(&mut connection)[..GREETING_LEN], expected[..]);
    }
}

#[test]
fn crypt_delivers_messages_and_commands() {
    let keys = Keys::new();
    let (mut client, mut server) = (keys.client(Has::Crypt), keys.server(Has::Crypt));
    pump(&mut client, &mut server).unwrap();

    let (minor, properties) = handshake(&mut server);
    assert_eq!(minor, 2);
    assert_eq!(
        properties.authentication.public_key,
        Some(PeerPublicKey::XWing(keys.client.public().clone()))
    );
    let (minor, properties) = handshake(&mut client);
    assert_eq!(minor, 2);
    assert_eq!(
        properties.authentication.public_key,
        Some(PeerPublicKey::XWing(keys.server.public().clone()))
    );

    client
        .send_command(&Command::Subscribe(Bytes::from_static(b"topic")))
        .unwrap();
    let message = Message::multipart([b"topic".to_vec(), vec![7; 100_000]]);
    server.send_message(&message).unwrap();
    pump(&mut client, &mut server).unwrap();

    assert!(matches!(
        server.poll_event(),
        Some(Event::Command(Command::Subscribe(topic))) if topic == "topic"
    ));
    assert_eq!(client.poll_message(), Some(message));
}

/// The MORE and COMMAND bits of each ZMTP frame in `wire`.
fn outer_flags(mut wire: &[u8]) -> Vec<(bool, bool)> {
    let mut all = Vec::new();
    while let Some((&flags, rest)) = wire.split_first() {
        let (len, body) = if flags & 2 == 0 {
            (usize::from(rest[0]), &rest[1..])
        } else {
            let (len, body) = rest.split_first_chunk().unwrap();
            (u64::from_be_bytes(*len) as usize, body)
        };
        all.push((flags & 1 != 0, flags & 4 != 0));
        wire = &body[len..];
    }

    all
}

/// Nobody in the path learns where a message ends or what is a command.
#[test]
fn message_frames_show_neither_more_nor_command() {
    let keys = Keys::new();
    let (mut client, mut server) = (keys.client(Has::Crypt), keys.server(Has::Crypt));
    pump(&mut client, &mut server).unwrap();

    client
        .send_command(&Command::Subscribe(Bytes::from_static(b"topic")))
        .unwrap();
    assert_eq!(outer_flags(&take_output(&mut client)), [(false, false)]);

    let message = Message::multipart([b"topic".to_vec(), vec![7; 100_000], vec![]]);
    server.send_message(&message).unwrap();
    assert_eq!(outer_flags(&take_output(&mut server)), [(false, false); 3]);
}

#[test]
fn the_message_size_limit_does_not_stop_the_handshake() {
    let server_key = XWingKeypair::generate();
    let client = MechanismSetup::CryptClient {
        server_public: server_key.public().clone(),
        options: CryptClientOptions::new().keypair(XWingKeypair::generate()),
    };
    let server = MechanismSetup::CryptServer {
        our_keypair: server_key,
        options: CryptServerOptions::new(),
    };
    let config = |role, socket_type| ConnectionConfig::new(role, socket_type).max_message_size(100);
    let mut client = Connection::new(config(Role::Client, SocketType::Sub).mechanism(client));
    let mut server = Connection::new(config(Role::Server, SocketType::Pub).mechanism(server));

    pump(&mut client, &mut server).unwrap();
    assert!(client.is_ready() && server.is_ready());
}

#[test]
fn peers_with_crypt_keys_use_crypt() {
    for (client, server) in [
        (Has::Both, Has::Both),
        (Has::Both, Has::Crypt),
        (Has::Crypt, Has::Both),
    ] {
        let keys = Keys::new();
        let (mut client, mut server) = (keys.client(client), keys.server(server));
        pump(&mut client, &mut server).unwrap();

        assert_eq!(mechanism_of(&mut client), MechanismName::CRYPT);
        assert_eq!(mechanism_of(&mut server), MechanismName::CRYPT);
    }
}

#[test]
fn a_peer_with_both_keys_falls_back_to_curve() {
    for (client, server) in [(Has::Both, Has::Curve), (Has::Curve, Has::Both)] {
        let keys = Keys::new();
        let (mut client, mut server) = (keys.client(client), keys.server(server));
        pump(&mut client, &mut server).unwrap();

        let (minor, properties) = handshake(&mut server);
        assert_eq!(minor, 1);
        assert_eq!(
            properties.authentication.public_key,
            Some(PeerPublicKey::Curve(keys.old_client.public.0))
        );
        assert_eq!(mechanism_of(&mut client), MechanismName::CURVE);

        let message = Message::single("old");
        server.send_message(&message).unwrap();
        pump(&mut client, &mut server).unwrap();
        assert_eq!(client.poll_message(), Some(message));
    }
}

/// libzmq sends its minor version only once it has read our major version,
/// and its mechanism later still.
#[test]
fn the_mechanism_waits_for_the_minor_version_of_the_peer() {
    let keys = Keys::new();
    for (minor, mechanism) in [
        (0, MechanismName::CURVE),
        (1, MechanismName::CURVE),
        (2, MechanismName::CRYPT),
        (9, MechanismName::CRYPT),
    ] {
        let mut client = keys.client(Has::Both);
        let start = take_output(&mut client);
        assert_eq!(start.len(), VERSION_LEN);
        assert_eq!(start[MINOR], 2);

        let mut peer = BytesMut::new();
        Greeting::current(mechanism, true).encode(&mut peer);
        peer[MINOR] = minor;
        for octet in &peer[..MINOR] {
            client
                .handle_input(Bytes::copy_from_slice(&[*octet]))
                .unwrap();
            assert!(take_output(&mut client).is_empty());
        }

        client
            .handle_input(Bytes::copy_from_slice(&peer[MINOR..=MINOR]))
            .unwrap();
        let rest = take_output(&mut client);
        assert_eq!(rest.len(), GREETING_LEN - VERSION_LEN);
        assert_eq!(&rest[..20], mechanism.as_padded());
    }
}

#[test]
fn a_higher_major_version_gets_crypt() {
    let mut client = Keys::new().client(Has::Both);
    take_output(&mut client);
    client
        .handle_input(Bytes::from_static(b"\xff\0\0\0\0\0\0\0\0\x7f\x04\x00"))
        .unwrap();
    assert_eq!(&take_output(&mut client)[..6], b"CRYPT\0");
}

#[test]
fn an_older_major_version_gets_no_mechanism() {
    let mut client = Keys::new().client(Has::Both);
    take_output(&mut client);
    let result = client.handle_input(Bytes::from_static(b"\xff\0\0\0\0\0\0\0\0\x7f\x01\x00"));
    assert!(matches!(result, Err(Error::UnsupportedZmtpVersion { .. })));
    assert!(take_output(&mut client).is_empty());
}

#[test]
fn crypt_alone_never_talks_to_curve() {
    for (client, server) in [(Has::Crypt, Has::Curve), (Has::Curve, Has::Crypt)] {
        let keys = Keys::new();
        let (mut client, mut server) = (keys.client(client), keys.server(server));
        assert!(matches!(
            pump(&mut client, &mut server),
            Err(Error::HandshakeFailed(reason)) if reason.contains("mismatch")
        ));
    }
}

/// CRYPT hashes both greetings without their signatures.
#[test]
fn an_edited_crypt_greeting_fails_the_handshake() {
    // Minor version, as-server, and filler.
    for at in [MINOR, 32, 63] {
        let keys = Keys::new();
        let (mut client, mut server) = (keys.client(Has::Crypt), keys.server(Has::Crypt));
        let result = pump_with(&mut client, &mut server, |offset, bytes| {
            if offset == 0 {
                bytes[at] ^= 1;
            }
        });
        assert!(
            matches!(result, Err(Error::HandshakeFailed(_))),
            "octet {at}: {result:?}"
        );
    }

    // The signature holds padding that peers set as they like.
    let keys = Keys::new();
    let (mut client, mut server) = (keys.client(Has::Crypt), keys.server(Has::Crypt));
    pump_with(&mut client, &mut server, |offset, bytes| {
        if offset == 0 {
            bytes[8] = 1;
        }
    })
    .unwrap();
    assert!(client.is_ready() && server.is_ready());
}

/// An attacker lowers both versions, so that peers which both support CRYPT
/// use CURVE. The server finds out from INITIATE, and sends nothing more.
#[test]
fn a_downgrade_to_curve_is_detected_before_authentication() {
    let lower_version = |offset: usize, bytes: &mut [u8]| {
        if offset == 0 {
            bytes[MINOR] = 1;
        }
    };

    let server_key = XWingKeypair::generate();
    let (old_client, old_server) = (CurveKeypair::generate(), CurveKeypair::generate());
    let asked = Arc::new(AtomicBool::new(false));
    let seen = asked.clone();
    let client = MechanismSetup::CryptClient {
        server_public: server_key.public().clone(),
        options: CryptClientOptions::new().curve_fallback(old_client, old_server.public),
    };
    let server = MechanismSetup::CryptServer {
        our_keypair: server_key,
        options: CryptServerOptions::new()
            .authenticator(move |_| {
                seen.store(true, Ordering::Relaxed);
                true
            })
            .curve_fallback(old_server),
    };
    let mut client = connection(Role::Client, SocketType::Sub, client);
    let mut server = connection(Role::Server, SocketType::Pub, server);

    assert!(matches!(
        pump_with(&mut client, &mut server, lower_version),
        Err(Error::HandshakeFailed(reason)) if reason.contains("downgrade")
    ));
    assert!(take_output(&mut server).is_empty());
    assert!(!server.is_ready() && !client.is_ready());
    assert!(!asked.load(Ordering::Relaxed));

    let keys = Keys::new();
    let (mut client, mut server) = (keys.client(Has::Crypt), keys.server(Has::Both));
    assert!(pump_with(&mut client, &mut server, lower_version).is_err());
}

/// Only a client that also has CRYPT keys announces them, and a server
/// without CRYPT ignores that.
#[test]
fn a_client_with_both_keys_announces_crypt_to_an_old_server() {
    for (client, announced) in [(Has::Both, true), (Has::Curve, false)] {
        let keys = Keys::new();
        let (mut client, mut server) = (keys.client(client), keys.server(Has::Curve));
        pump(&mut client, &mut server).unwrap();

        let (_, properties) = handshake(&mut server);
        let property = ("Crypt-Supported".to_string(), Bytes::new());
        assert_eq!(properties.other.contains(&property), announced);
        let (_, properties) = handshake(&mut client);
        assert!(!properties.other.contains(&property));
    }
}

#[test]
fn incompatible_socket_types_reach_the_client_as_a_refusal() {
    let server_key = XWingKeypair::generate();
    let client = MechanismSetup::CryptClient {
        server_public: server_key.public().clone(),
        options: CryptClientOptions::new(),
    };
    let server = MechanismSetup::CryptServer {
        our_keypair: server_key,
        options: CryptServerOptions::new(),
    };
    let mut client = connection(Role::Client, SocketType::Push, client);
    let mut server = connection(Role::Server, SocketType::Pub, server);

    assert!(matches!(
        pump(&mut client, &mut server),
        Err(Error::HandshakeFailed(_))
    ));
    let error = take_output(&mut server);
    assert!(matches!(
        client.handle_input(error),
        Err(Error::HandshakeRefused(refusal)) if refusal.reason == "Invalid metadata"
    ));
    assert!(
        take_output(&mut client).is_empty(),
        "a client sends no ERROR"
    );
}
