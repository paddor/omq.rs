use super::server::CurveServerState;
use super::*;
use crate::message::FrameFlags;
use crate::proto::SocketType;
use crate::proto::command;
use crate::proto::command::Command;
use crate::proto::mechanism::{CurveKeypair, CurveServerOptions, MechanismStep};
use bytes::{BufMut, Bytes, BytesMut};

fn dummy_props(t: SocketType) -> PeerProperties {
    PeerProperties::default().with_socket_type(t)
}

fn test_server_options() -> CurveServerOptions {
    CurveServerOptions::default()
}

/// End-to-end CURVE handshake between client and server, verifying both
/// reach Done and produce matching transforms (each side encrypts what
/// the other decrypts).
#[test]
fn full_handshake_and_transform_roundtrip() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let mut options = test_server_options();

    options.authenticator = Some(super::super::Authenticator::new_with_result(|_| {
        super::super::AuthenticationResult::allow()
            .with_user_id(Bytes::from_static(b"alice"))
            .with_metadata(vec![("Role".into(), Bytes::from_static(b"reader"))])
    }));

    let mut server = CurveServer::new(server_kp.clone(), options, None);
    let mut client = CurveClient::new(client_kp.clone(), server_kp.public);

    let s_out = Vec::new();
    let mut c_out = Vec::new();

    // Both call start.
    server.start(dummy_props(SocketType::Pull));
    let mut client_properties = dummy_props(SocketType::Push);

    for name in ["User-Id", "user-id", "Role", "role"] {
        client_properties.add(name, Bytes::from_static(b"forged"));
    }

    client.start(&mut c_out, client_properties).unwrap();
    assert!(s_out.is_empty());
    assert_eq!(c_out.len(), 1);

    let (step_s, step_c) = pump_handshake(&mut server, &mut client, s_out, c_out);
    assert_server_saw_client(step_s, &client_kp);
    assert_client_saw_server(step_c, &server_kp);
    assert_transforms_roundtrip(&mut server, &mut client);
}

/// Pump commands both ways until both sides complete.
fn pump_handshake(
    server: &mut CurveServer,
    client: &mut CurveClient,
    mut s_out: Vec<Command>,
    mut c_out: Vec<Command>,
) -> (MechanismStep, MechanismStep) {
    let mut step_s = MechanismStep::Continue;
    let mut step_c = MechanismStep::Continue;

    for _ in 0..6 {
        // client -> server
        for cmd in c_out.drain(..) {
            let r = server.on_command(cmd, &mut s_out).unwrap();
            if matches!(r, MechanismStep::Complete { .. }) {
                step_s = r;
            }
        }

        // server -> client
        for cmd in s_out.drain(..) {
            let r = client.on_command(cmd, &mut c_out).unwrap();
            if matches!(r, MechanismStep::Complete { .. }) {
                step_c = r;
            }
        }

        if matches!(step_s, MechanismStep::Complete { .. })
            && matches!(step_c, MechanismStep::Complete { .. })
        {
            break;
        }
    }

    assert!(matches!(step_s, MechanismStep::Complete { .. }));
    assert!(matches!(step_c, MechanismStep::Complete { .. }));
    (step_s, step_c)
}

/// The server sees the client's key, authenticator output, and no
/// forged local-only properties.
fn assert_server_saw_client(step: MechanismStep, client_kp: &CurveKeypair) {
    let MechanismStep::Complete { peer_properties } = step else {
        return;
    };

    assert_eq!(
        peer_properties.authentication.public_key,
        Some(crate::PeerPublicKey::Curve(*client_kp.public.as_bytes()))
    );
    assert_eq!(
        peer_properties.authentication.user_id.as_deref(),
        Some(b"alice".as_slice())
    );
    assert_eq!(
        peer_properties.authentication.metadata,
        vec![("Role".into(), Bytes::from_static(b"reader"))]
    );
    assert_eq!(peer_properties.socket_type, Some(SocketType::Push));
    assert_eq!(
        peer_properties.other,
        vec![
            ("User-Id".into(), Bytes::from_static(b"alice")),
            ("Role".into(), Bytes::from_static(b"reader")),
        ]
    );
}

fn assert_client_saw_server(step: MechanismStep, server_kp: &CurveKeypair) {
    let MechanismStep::Complete { peer_properties } = step else {
        return;
    };

    assert_eq!(
        peer_properties.authentication.public_key,
        Some(crate::PeerPublicKey::Curve(*server_kp.public.as_bytes()))
    );
    assert!(peer_properties.authentication.user_id.is_none());
    assert_eq!(
        peer_properties.authentication.metadata,
        [] as [(String, Bytes); 0]
    );
    assert_eq!(peer_properties.socket_type, Some(SocketType::Pull));
}

/// Build transforms and verify roundtrip in both directions.
fn assert_transforms_roundtrip(server: &mut CurveServer, client: &mut CurveClient) {
    let mut s_tx = server.build_transform().unwrap();
    let mut c_tx = client.build_transform().unwrap();

    let body = c_tx
        .encrypt_message_frame(FrameFlags::LAST, b"hello server")
        .unwrap();
    let (more, _command, pt) = s_tx.decrypt_message(&body[MESSAGE_PREFIX.len()..]).unwrap();
    assert!(!more);
    assert_eq!(pt.as_slice(), b"hello server");

    let body = s_tx
        .encrypt_message_frame(FrameFlags::MORE, b"hi client")
        .unwrap();
    let (more, _command, pt) = c_tx.decrypt_message(&body[MESSAGE_PREFIX.len()..]).unwrap();
    assert!(more);
    assert_eq!(pt.as_slice(), b"hi client");

    // The COMMAND bit must round-trip independently of MORE: it's what lets a
    // CURVE-wrapped ZMTP command (e.g. SUBSCRIBE) be told apart from application data
    // on the far side. Dropping it silently turned every SUBSCRIBE into data, so a PUB
    // never registered a (libzmq) SUB's subscription and the SUB received nothing.
    for (more, command) in [(false, false), (true, false), (false, true), (true, true)] {
        let body = c_tx
            .encrypt_message_frame(FrameFlags { more, command }, b"payload")
            .unwrap();
        let (got_more, got_command, pt) =
            s_tx.decrypt_message(&body[MESSAGE_PREFIX.len()..]).unwrap();
        assert_eq!(got_more, more, "MORE bit changed over CURVE");
        assert_eq!(
            got_command, command,
            "COMMAND bit lost over CURVE (more={more})"
        );
        assert_eq!(pt.as_slice(), b"payload");
    }
}

/// Server and client transforms after a handshake without an authenticator.
fn handshaken_transforms() -> (CurveTransform, CurveTransform) {
    let server_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(CurveKeypair::generate(), server_kp.public);

    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();
    pump_handshake(&mut server, &mut client, Vec::new(), c_out);

    (
        server.build_transform().unwrap(),
        client.build_transform().unwrap(),
    )
}

#[test]
fn messages_decrypt_in_place_with_their_inner_flags() {
    let (mut s_tx, mut c_tx) = handshaken_transforms();
    let plaintext: Vec<u8> = (0..300_000).map(|i| (i % 251) as u8).collect();

    for (more, command) in [(false, false), (true, false), (false, true), (true, true)] {
        let frame = c_tx
            .encrypt_message_frame(FrameFlags { more, command }, &plaintext)
            .unwrap();
        let mut body = frame[MESSAGE_PREFIX.len()..].to_vec();
        let (got_more, got_command, range) = s_tx.decrypt_message_in_place(&mut body).unwrap();

        assert_eq!((got_more, got_command), (more, command));
        assert_eq!(&body[range], plaintext.as_slice());
    }
}

#[test]
fn in_place_decrypt_rejects_tampered_replayed_and_short_messages() {
    let (mut s_tx, mut c_tx) = handshaken_transforms();
    let frame = c_tx
        .encrypt_message_frame(FrameFlags::LAST, b"payload")
        .unwrap();

    let mut tampered = frame[MESSAGE_PREFIX.len()..].to_vec();
    *tampered.last_mut().unwrap() ^= 1;
    assert!(s_tx.decrypt_message_in_place(&mut tampered).is_err());

    // A rejected body leaves the counter, so the genuine one still opens.
    let mut body = frame[MESSAGE_PREFIX.len()..].to_vec();
    s_tx.decrypt_message_in_place(&mut body).unwrap();

    let mut replayed = frame[MESSAGE_PREFIX.len()..].to_vec();
    assert!(s_tx.decrypt_message_in_place(&mut replayed).is_err());
    assert!(s_tx.decrypt_message_in_place(&mut [0u8; 24]).is_err());
}

#[test]
fn encode_properties_rejects_overlong_property_name() {
    let mut props = dummy_props(SocketType::Push);
    let long_name = "x".repeat(256);
    props.add(long_name, Bytes::from_static(b"v"));
    let err = command::encode_properties(&props).unwrap_err();
    assert!(err.to_string().contains("property name too long"), "{err}");
}

#[test]
fn encode_properties_accepts_max_length_property_name() {
    let mut props = dummy_props(SocketType::Push);
    let name = "x".repeat(255);
    props.add(name, Bytes::from_static(b"v"));
    assert!(command::encode_properties(&props).is_ok());
}

#[test]
fn server_rejects_wrong_client_long_term() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(client_kp, server_kp.public);

    let mut c_out = Vec::new();
    let mut s_out = Vec::new();
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    // Mutate one byte of the HELLO body to invalidate the signature box.
    if let Command::Unknown { name, body } = &c_out[0] {
        let mut bad = body.to_vec();
        bad[150] ^= 0x01;
        let bad_cmd = Command::Unknown {
            name: name.clone(),
            body: Bytes::from(bad),
        };
        server.start(dummy_props(SocketType::Pull));
        let r = server.on_command(bad_cmd, &mut s_out);
        assert!(matches!(r, Err(Error::HandshakeFailed(_))));
    } else {
        panic!("expected Unknown HELLO");
    }
}

#[test]
fn server_drops_ephemeral_secret_after_welcome() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(client_kp, server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    // Feed HELLO to server -> server sends WELCOME.
    for cmd in c_out.drain(..) {
        server.on_command(cmd, &mut s_out).unwrap();
    }

    // AwaitingInitiate holds the cookie key alone: no long-term or
    // transient secret.
    assert!(matches!(
        server.state,
        CurveServerState::AwaitingInitiate(_)
    ));
}

#[test]
fn server_rejects_initiate_replayed_on_new_connection() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();

    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut replay_server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(client_kp, server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    let mut replay_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    replay_server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();
    let hello = c_out[0].clone();

    // HELLO -> WELCOME
    for cmd in c_out.drain(..) {
        server.on_command(cmd, &mut s_out).unwrap();
    }

    // WELCOME -> INITIATE -> READY
    for cmd in s_out.drain(..) {
        client.on_command(cmd, &mut c_out).unwrap();
    }

    let initiate = c_out[0].clone();

    replay_server.on_command(hello, &mut replay_out).unwrap();
    let r = replay_server.on_command(initiate, &mut replay_out);
    assert!(matches!(r, Err(Error::HandshakeFailed(_))));
}

#[test]
fn server_consumes_cookie_key_on_initiate() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();

    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(client_kp, server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    // HELLO -> WELCOME
    for cmd in c_out.drain(..) {
        server.on_command(cmd, &mut s_out).unwrap();
    }

    // WELCOME -> INITIATE
    for cmd in s_out.drain(..) {
        client.on_command(cmd, &mut c_out).unwrap();
    }

    let initiate = c_out[0].clone();

    for cmd in c_out.drain(..) {
        let r = server.on_command(cmd, &mut s_out).unwrap();
        assert!(matches!(r, MechanismStep::Complete { .. }));
    }

    let r = server.on_command(initiate, &mut s_out);
    assert!(matches!(r, Err(Error::HandshakeFailed(_))));
}

#[test]
fn server_rejects_expired_cookie() {
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();

    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(client_kp, server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    // HELLO -> WELCOME
    for cmd in c_out.drain(..) {
        server.on_command(cmd, &mut s_out).unwrap();
    }

    let CurveServerState::AwaitingInitiate(cookie_key) = &mut server.state else {
        panic!("expected AwaitingInitiate");
    };
    cookie_key.expire_now();

    // WELCOME -> INITIATE
    for cmd in s_out.drain(..) {
        client.on_command(cmd, &mut c_out).unwrap();
    }

    for cmd in c_out.drain(..) {
        let r = server.on_command(cmd, &mut s_out);
        assert!(matches!(r, Err(Error::HandshakeFailed(_))));
    }
}

#[test]
fn rejects_low_order_client_ephemeral() {
    let server_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp, test_server_options(), None);
    let mut s_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));

    // Construct a HELLO with C' = [0; 32] (the identity point).
    let mut body = BytesMut::with_capacity(194);
    body.put_u8(0x01);
    body.put_u8(0x00);
    body.put_bytes(0, 72);
    body.put_slice(&[0u8; 32]); // C' = identity
    body.put_slice(&1u64.to_be_bytes());
    body.put_slice(&[0u8; 80]); // dummy sig box

    let cmd = Command::Unknown {
        name: Bytes::from_static(b"HELLO"),
        body: body.freeze(),
    };
    let r = server.on_command(cmd, &mut s_out);
    assert!(matches!(r, Err(Error::HandshakeFailed(msg)) if msg.contains("low-order")));
}

#[test]
fn rejects_low_order_server_ephemeral() {
    let server_kp = CurveKeypair::generate();
    let mut client = CurveClient::new(CurveKeypair::generate(), server_kp.public);
    let mut c_out = Vec::new();
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    let Some(Command::Unknown { body: hello, .. }) = c_out.pop() else {
        panic!("expected HELLO");
    };

    let cp = PublicKey::from(<[u8; 32]>::try_from(&hello[74..106]).unwrap());

    // A valid WELCOME from the server's long-term key that carries
    // S' = identity.
    let server_secret = StaticSecret::from(*server_kp.secret.as_bytes());
    let suffix = [7u8; 16];
    let welcome_box = CurveBox::new(&cp, &server_secret)
        .unwrap()
        .encrypt(&nonce_long(NONCE_WELCOME_PREFIX, &suffix), &[0u8; 128]);

    let mut body = BytesMut::with_capacity(160);
    body.put_slice(&suffix);
    body.put_slice(&welcome_box);

    let cmd = Command::Unknown {
        name: Bytes::from_static(b"WELCOME"),
        body: body.freeze(),
    };
    let r = client.on_command(cmd, &mut c_out);
    assert!(matches!(r, Err(Error::HandshakeFailed(msg)) if msg.contains("low-order")));
}

/// A MESSAGE sealed by `tx` with an explicit nonce `counter`, without the
/// `MESSAGE` command name.
fn message_body_with_counter(tx: &CurveTransform, counter: u64) -> Vec<u8> {
    let mut frame = BytesMut::new();
    tx.seal_message_into(counter, FrameFlags::LAST, b"payload", &mut frame);

    frame[MESSAGE_PREFIX.len()..].to_vec()
}

/// RFC 26: nonces increase over the whole connection, so the first MESSAGE
/// must exceed the peer's last handshake nonce (INITIATE 2, READY 1).
#[test]
fn first_message_nonce_must_exceed_handshake_nonce() {
    let (mut s_tx, mut c_tx) = handshaken_transforms();

    for counter in [1, 2] {
        let body = message_body_with_counter(&c_tx, counter);
        assert!(
            s_tx.decrypt_message(&body).is_err(),
            "client nonce {counter}"
        );
    }

    let body = message_body_with_counter(&s_tx, 1);
    assert!(c_tx.decrypt_message(&body).is_err(), "server nonce 1");

    let body = message_body_with_counter(&c_tx, 3);
    s_tx.decrypt_message(&body).unwrap();
    let body = message_body_with_counter(&s_tx, 2);
    c_tx.decrypt_message(&body).unwrap();
}

/// Client and server after HELLO, WELCOME, and INITIATE crossed. `server`
/// has not yet seen the INITIATE in the returned commands.
fn handshake_up_to_initiate(
    options: CurveServerOptions,
) -> (CurveServer, CurveClient, Vec<Command>) {
    let server_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp.clone(), options, None);
    let mut client = CurveClient::new(CurveKeypair::generate(), server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();

    for cmd in c_out.drain(..) {
        server.on_command(cmd, &mut s_out).unwrap();
    }

    for cmd in s_out.drain(..) {
        client.on_command(cmd, &mut c_out).unwrap();
    }

    (server, client, c_out)
}

#[test]
fn transform_is_handed_out_once() {
    let (mut server, mut client, mut c_out) = handshake_up_to_initiate(test_server_options());
    assert!(server.build_transform().is_err(), "before INITIATE");
    assert!(client.build_transform().is_err(), "before READY");

    let mut s_out = Vec::new();
    server.on_command(c_out.remove(0), &mut s_out).unwrap();
    client.on_command(s_out.remove(0), &mut c_out).unwrap();

    server.build_transform().unwrap();
    client.build_transform().unwrap();
    assert!(server.build_transform().is_err());
    assert!(client.build_transform().is_err());
}

/// INITIATE is the last command the client seals with its long-term and
/// transient secrets, so the state after it holds the session box alone.
#[test]
fn client_drops_its_secrets_with_initiate() {
    let (_server, client, _initiate) = handshake_up_to_initiate(test_server_options());
    assert_eq!(
        format!("{client:?}"),
        "CurveClient { state: AwaitingReady, .. }"
    );
}

#[test]
fn failed_step_ends_the_handshake() {
    let server_kp = CurveKeypair::generate();
    let mut server = CurveServer::new(server_kp.clone(), test_server_options(), None);
    let mut client = CurveClient::new(CurveKeypair::generate(), server_kp.public);

    let mut s_out = Vec::new();
    let mut c_out = Vec::new();
    server.start(dummy_props(SocketType::Pull));
    client
        .start(&mut c_out, dummy_props(SocketType::Push))
        .unwrap();
    server.on_command(c_out.remove(0), &mut s_out).unwrap();
    let welcome = s_out.remove(0);

    let Command::Unknown { name, body } = &welcome else {
        panic!("expected WELCOME");
    };

    let mut tampered = body.to_vec();
    tampered[100] ^= 1;
    let tampered = Command::Unknown {
        name: name.clone(),
        body: Bytes::from(tampered),
    };
    assert!(client.on_command(tampered, &mut c_out).is_err());

    // The genuine WELCOME no longer finds the secrets it needs.
    assert!(client.on_command(welcome, &mut c_out).is_err());
    assert!(c_out.is_empty());
}

#[test]
fn deferred_authentication_holds_ready_until_the_decision() {
    let options = test_server_options().authenticator(|_| true);
    let (mut server, mut client, mut c_out) = handshake_up_to_initiate(options);
    server.auth.as_mut().unwrap().defer = true;

    let mut s_out = Vec::new();
    let step = server.on_command(c_out.remove(0), &mut s_out).unwrap();
    assert!(matches!(step, MechanismStep::Continue));
    assert!(s_out.is_empty(), "READY before the decision");
    assert!(server.build_transform().is_err());

    let request = server.auth.as_mut().unwrap().request.take().unwrap();
    let step = server
        .complete_authentication(request.run(), &mut s_out)
        .unwrap();
    assert!(matches!(step, MechanismStep::Complete { .. }));
    assert!(
        server
            .complete_authentication(request.run(), &mut s_out)
            .is_err()
    );

    let step = client.on_command(s_out.remove(0), &mut c_out).unwrap();
    assert!(matches!(step, MechanismStep::Complete { .. }));
    assert_transforms_roundtrip(&mut server, &mut client);
}

#[test]
fn denied_client_gets_error_and_no_transform() {
    let options = test_server_options().authenticator(|_| false);
    let (mut server, _client, mut c_out) = handshake_up_to_initiate(options);

    let mut s_out = Vec::new();
    assert!(server.on_command(c_out.remove(0), &mut s_out).is_err());
    assert!(matches!(s_out.as_slice(), [Command::Error { reason }] if reason == "400"));
    assert!(server.build_transform().is_err());
}
