//! Connection-level handshake / message-roundtrip tests, extracted
//! from `omq-proto/src/proto/connection.rs`. Only the tests that
//! exercise the public Connection API (`handle_input` / `poll_transmit` /
//! `send_message` / `poll_event`) live here. The two tests that poke
//! internal greeting / frame encoders stay inline.

use bytes::Bytes;

use omq_proto::error::Error;
use omq_proto::message::{Message, Payload};
use omq_proto::proto::SocketType;
use omq_proto::proto::command::Command;
use omq_proto::proto::connection::{Connection, ConnectionConfig, Event, Role};

fn push_pull_pair() -> (Connection, Connection) {
    let push = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Push).identity(Bytes::from_static(b"p")),
    );
    let pull = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));

    (push, pull)
}

/// Pump bytes both directions until no new events arrive.
fn pump(a: &mut Connection, b: &mut Connection) {
    loop {
        let a_out = a.poll_transmit();
        let b_out = b.poll_transmit();

        if a_out.is_empty() && b_out.is_empty() {
            break;
        }

        if !a_out.is_empty() {
            a.advance_transmit(a_out.len());
            b.handle_input(a_out).expect("b accepts");
        }

        if !b_out.is_empty() {
            b.advance_transmit(b_out.len());
            a.handle_input(b_out).expect("a accepts");
        }
    }
}

#[test]
fn handshake_completes_on_compat_pair() {
    let (mut push, mut pull) = push_pull_pair();
    assert!(!push.poll_transmit().is_empty(), "greeting queued");
    pump(&mut push, &mut pull);
    assert!(push.is_ready());
    assert!(pull.is_ready());
    let pev = push.poll_event().unwrap();
    let lev = pull.poll_event().unwrap();

    match (pev, lev) {
        (
            Event::HandshakeSucceeded {
                peer_properties: p, ..
            },
            Event::HandshakeSucceeded {
                peer_properties: l, ..
            },
        ) => {
            assert_eq!(p.socket_type, Some(SocketType::Pull));
            assert_eq!(l.socket_type, Some(SocketType::Push));
            assert_eq!(l.identity.as_deref(), Some(&b"p"[..]));
            assert_eq!(p.identity, None);
        }
        _ => panic!("expected HandshakeSucceeded on both sides"),
    }
}

#[test]
fn handshake_rejects_incompatible() {
    let mut push = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Push));
    let mut pub_ = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pub));
    let mut err = None;

    for _ in 0..10 {
        let a_out = push.poll_transmit();
        let b_out = pub_.poll_transmit();

        if a_out.is_empty() && b_out.is_empty() {
            break;
        }

        if !a_out.is_empty() {
            push.advance_transmit(a_out.len());
            if let Err(e) = pub_.handle_input(a_out) {
                err = Some(e);
                break;
            }
        }

        if !b_out.is_empty() {
            pub_.advance_transmit(b_out.len());
            if let Err(e) = push.handle_input(b_out) {
                err = Some(e);
                break;
            }
        }
    }

    assert!(matches!(err, Some(Error::HandshakeFailed(_))));
}

#[test]
fn send_before_handshake_errors() {
    let mut c = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Push));
    assert!(matches!(
        c.send_message(&Message::single("x")),
        Err(Error::Protocol(_))
    ));
}

#[test]
fn roundtrip_single_frame_message() {
    let (mut push, mut pull) = push_pull_pair();
    pump(&mut push, &mut pull);
    while push.poll_event().is_some() {}
    while pull.poll_event().is_some() {}

    assert!(!pull.has_messages());
    push.send_message(&Message::single("hello")).unwrap();
    pump(&mut push, &mut pull);
    assert!(pull.has_messages());
    let m = pull.poll_message().expect("message");
    assert!(!pull.has_messages());
    assert_eq!(m.len(), 1);
    assert_eq!(m.part_bytes(0).unwrap(), &b"hello"[..]);
}

#[test]
fn roundtrip_multipart_message() {
    let (mut push, mut pull) = push_pull_pair();
    pump(&mut push, &mut pull);
    while push.poll_event().is_some() {}
    while pull.poll_event().is_some() {}

    push.send_message(&Message::multipart(["a", "bb", "ccc"]))
        .unwrap();
    pump(&mut push, &mut pull);
    let m = pull.poll_message().expect("message");
    assert_eq!(m.len(), 3);
    assert_eq!(m.part_bytes(0).unwrap(), &b"a"[..]);
    assert_eq!(m.part_bytes(1).unwrap(), &b"bb"[..]);
    assert_eq!(m.part_bytes(2).unwrap(), &b"ccc"[..]);
}

#[test]
fn ping_is_auto_answered_with_pong() {
    let mut a = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Pair));
    let mut b = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pair));
    pump(&mut a, &mut b);
    while a.poll_event().is_some() {}
    while b.poll_event().is_some() {}

    let ping = Command::Ping {
        ttl_deciseconds: 300,
        context: Bytes::from_static(b"ctx"),
    };
    a.send_command(&ping).unwrap();
    pump(&mut a, &mut b);

    assert!(b.poll_event().is_none(), "PING should be silent");
    assert!(a.poll_event().is_none(), "PONG should be silent");

    b.send_command(&Command::Subscribe(Bytes::from_static(b"news")))
        .unwrap();
    pump(&mut a, &mut b);

    match a.poll_event().unwrap() {
        Event::Command(Command::Subscribe(p)) => assert_eq!(&p[..], b"news"),
        e => panic!("unexpected event: {e:?}"),
    }
}

#[test]
fn oversized_message_rejected() {
    let mut a =
        Connection::new(ConnectionConfig::new(Role::Client, SocketType::Pair).max_message_size(4));
    let mut b = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pair));
    pump(&mut a, &mut b);
    while a.poll_event().is_some() {}
    while b.poll_event().is_some() {}

    b.send_message(&Message::single("too-big-payload")).unwrap();
    let bytes = b.poll_transmit();
    b.advance_transmit(bytes.len());
    let err = a.handle_input(bytes).unwrap_err();
    assert!(matches!(err, Error::MessageTooLarge { .. }));
}

#[test]
fn single_frame_fast_path_enforces_message_overhead_limit() {
    let max = std::mem::size_of::<Payload>();
    let mut a = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Pair).max_message_size(max),
    );
    let mut b = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pair));
    pump(&mut a, &mut b);
    while a.poll_event().is_some() {}
    while b.poll_event().is_some() {}

    b.send_message(&Message::single("x")).unwrap();
    let bytes = b.poll_transmit();
    b.advance_transmit(bytes.len());
    let err = a.handle_input(bytes).unwrap_err();
    assert!(matches!(err, Error::MessageTooLarge { .. }));
}

fn pair_configurations() -> Vec<(ConnectionConfig, ConnectionConfig)> {
    let mut configurations = Vec::new();
    let client = ConnectionConfig::new(Role::Client, SocketType::Pair);
    let server = ConnectionConfig::new(Role::Server, SocketType::Pair);
    configurations.push((client.clone(), server.clone()));
    #[cfg(feature = "ws")]
    configurations.push((
        client.ws_role(omq_proto::proto::connection::WsRole::Client),
        server.ws_role(omq_proto::proto::connection::WsRole::Server),
    ));

    #[cfg(feature = "curve")]
    for (client, server) in configurations.clone() {
        use omq_proto::{CurveKeypair, Options};
        let keypair = CurveKeypair::generate();
        let public = keypair.public;

        configurations.push((
            client.mechanism(
                Options::default()
                    .curve_client(CurveKeypair::generate(), public)
                    .mechanism,
            ),
            server.mechanism(Options::default().curve_server(keypair).mechanism),
        ));
    }

    // CRYPT needs the ZMTP greetings, which a WebSocket lacks.
    #[cfg(feature = "crypt")]
    {
        use omq_proto::{Options, XWingKeypair};
        let (client, server) = configurations[0].clone();
        let keypair = XWingKeypair::generate();
        let public = keypair.public().clone();
        configurations.push((
            client.mechanism(Options::default().crypt_client(public).mechanism),
            server.mechanism(Options::default().crypt_server(keypair).mechanism),
        ));
    }

    configurations
        .into_iter()
        .flat_map(|(client, server)| [(client.clone(), server.clone()), (server, client)])
        .collect()
}

#[test]
fn core_stops_automatic_replies_until_output_drains() {
    const PINGS: usize = 8192;
    for (receiver, sender) in pair_configurations() {
        let mut receiver = Connection::new(receiver);
        let mut sender = Connection::new(sender);
        pump(&mut sender, &mut receiver);
        let ping = Command::Ping {
            ttl_deciseconds: 0,
            context: Bytes::from_static(b"echo"),
        };
        sender.send_command(&ping).unwrap();
        transfer(&mut sender, &mut receiver).unwrap();
        let reply_size = receiver.pending_transmit_size();
        transfer(&mut receiver, &mut sender).unwrap();

        for _ in 0..PINGS {
            sender.send_command(&ping).unwrap();
        }

        transfer(&mut sender, &mut receiver).unwrap();
        assert!(receiver.input_blocked_on_output());
        assert!(receiver.has_pending_input());

        let queued = receiver.pending_transmit_size();
        assert!(queued < 64 * 1024 + reply_size);
        receiver.resume_input().unwrap();
        assert_eq!(receiver.pending_transmit_size(), queued);
        assert!(receiver.handle_input(Bytes::from_static(b"extra")).is_err());
        assert!(receiver.peek_next_frame_payload_size().unwrap().is_none());

        let mut replies = 0;

        loop {
            replies += receiver.pending_transmit_size() / reply_size;
            transfer(&mut receiver, &mut sender).unwrap();
            assert!(!receiver.input_blocked_on_output());

            if !receiver.has_pending_input() {
                break;
            }

            receiver.resume_input().unwrap();
        }

        assert_eq!(replies, PINGS);
        sender
            .send_message(&Message::single("after replies"))
            .unwrap();
        transfer(&mut sender, &mut receiver).unwrap();
        assert_eq!(
            receiver.poll_message(),
            Some(Message::single("after replies"))
        );
    }
}

#[test]
fn core_parser_turns_stop_on_frame_and_byte_budgets() {
    for (frames, body_len) in [(10_000, 4), (128, 8192)] {
        let (mut sender, mut receiver) = push_pull_pair();
        pump(&mut sender, &mut receiver);
        receiver.set_input_budget(true);

        for sequence in 0u32..frames {
            let mut body = vec![0; body_len];
            body[..4].copy_from_slice(&sequence.to_be_bytes());
            sender.send_message(&Message::single(body)).unwrap();
        }

        transfer(&mut sender, &mut receiver).unwrap();
        assert!(receiver.has_pending_input());
        let mut observed = 0u32;

        loop {
            let mut turn = 0;
            while let Some(message) = receiver.poll_message() {
                assert_eq!(
                    &message.part_bytes(0).unwrap()[..4],
                    &observed.to_be_bytes()
                );
                observed += 1;
                turn += 1;
            }

            assert!(turn <= 4096);
            if body_len == 8192 {
                assert!(turn <= 32);
            }

            if !receiver.has_pending_input() {
                break;
            }

            receiver.resume_input().unwrap();
        }

        assert_eq!(observed, frames);
        receiver.handle_input(Bytes::from_static(&[0])).unwrap();
        assert!(!receiver.has_pending_input());
        receiver.handle_input(Bytes::from_static(&[0])).unwrap();
        assert_eq!(receiver.poll_message(), Some(Message::single(Bytes::new())));
    }
}

#[test]
fn automatic_pong_accounting_survives_partial_writes_and_interleaved_data() {
    for (receiver, sender) in pair_configurations() {
        let mut receiver = Connection::new(receiver);
        let mut sender = Connection::new(sender);
        pump(&mut sender, &mut receiver);

        let message = Message::single(Bytes::from(vec![42; 128 * 1024]));
        receiver.send_message(&message).unwrap();
        receiver
            .send_command(&Command::Pong {
                context: Bytes::new(),
            })
            .unwrap();
        assert_eq!(receiver.pending_pong_size(), 0);

        let prefix = receiver.pending_transmit_size();
        let ping = Command::Ping {
            ttl_deciseconds: 0,
            context: Bytes::from_static(b"echo"),
        };
        sender.send_command(&ping).unwrap();

        transfer(&mut sender, &mut receiver).unwrap();
        let reply_size = receiver.pending_transmit_size() - prefix;
        assert!(reply_size > 1);
        assert_eq!(receiver.pending_pong_size(), reply_size);

        receiver.advance_transmit(prefix + 1);
        assert_eq!(receiver.pending_pong_size(), reply_size);
        receiver.send_message(&message).unwrap();
        sender.send_command(&ping).unwrap();
        transfer(&mut sender, &mut receiver).unwrap();
        assert_eq!(receiver.pending_pong_size(), reply_size * 2);
        let through_reply = receiver.pending_transmit_size();
        receiver.send_message(&message).unwrap();

        receiver.advance_transmit(through_reply - 1);
        assert_eq!(receiver.pending_pong_size(), reply_size * 2);
        receiver.advance_transmit(1);
        assert_eq!(receiver.pending_pong_size(), 0);
        assert!(receiver.has_pending_transmit());
        receiver.advance_transmit(receiver.pending_transmit_size());

        sender.send_command(&ping).unwrap();
        transfer(&mut sender, &mut receiver).unwrap();
        assert_eq!(receiver.pending_pong_size(), reply_size);
        receiver.advance_transmit(receiver.pending_transmit_size());
        assert_eq!(receiver.pending_pong_size(), 0);
    }
}

#[test]
fn small_message_limit_still_allows_heartbeats() {
    for (receiver, sender) in pair_configurations() {
        let mut receiver = Connection::new(receiver.max_message_size(size_of::<Payload>()));
        let mut sender = Connection::new(sender.max_message_size(size_of::<Payload>()));
        pump(&mut sender, &mut receiver);
        sender.send_message(&Message::single(Bytes::new())).unwrap();
        sender
            .send_command(&Command::Ping {
                ttl_deciseconds: 10,
                context: Bytes::from_static(b"0123456789abcdef"),
            })
            .unwrap();
        pump(&mut sender, &mut receiver);
        assert_eq!(receiver.poll_message(), Some(Message::single(Bytes::new())));
    }
}

#[test]
fn message_limit_counts_decoded_parts() {
    for message in [
        Message::single(Bytes::new()),
        Message::single("x"),
        Message::single(Bytes::from(vec![42; 1024])),
        Message::multipart([Bytes::new(), Bytes::from(vec![42; 256])]),
    ] {
        for (receiver, sender) in pair_configurations() {
            for over in [false, true] {
                let limit = message.max_message_size_len() - usize::from(over);
                let mut receiver = Connection::new(receiver.clone().max_message_size(limit));
                let mut sender = Connection::new(sender.clone());
                pump(&mut sender, &mut receiver);
                sender.send_message(&message).unwrap();
                let result = transfer(&mut sender, &mut receiver);

                if over {
                    assert!(result.is_err(), "oversized message accepted");
                    assert!(receiver.poll_message().is_none());
                } else {
                    result.unwrap();
                    assert_eq!(receiver.poll_message(), Some(message.clone()));
                }
            }
        }
    }
}

fn transfer(sender: &mut Connection, receiver: &mut Connection) -> Result<(), Error> {
    loop {
        let wire = sender.poll_transmit();
        if wire.is_empty() {
            return Ok(());
        }

        sender.advance_transmit(wire.len());
        receiver.handle_input(wire)?;
    }
}

#[test]
fn heartbeat_allowance_preserves_other_command_limits() {
    for (receiver, sender) in pair_configurations() {
        let mut receiver = Connection::new(receiver.max_message_size(size_of::<Payload>()));
        let mut sender = Connection::new(sender);
        pump(&mut sender, &mut receiver);
        while receiver.poll_event().is_some() {}
        sender
            .send_command(&Command::Subscribe(Bytes::new()))
            .unwrap();
        assert!(matches!(
            transfer(&mut sender, &mut receiver),
            Err(Error::MessageTooLarge { .. })
        ));
        assert!(receiver.poll_event().is_none());
    }
}

#[test]
fn oversized_handshake_command_rejected() {
    // A peer must not be able to make us buffer an unbounded amount of data
    // pre-authentication by declaring a huge handshake command frame. The
    // declared size is rejected from the header alone, before the body is
    // buffered. This holds even with no max_message_size configured (which
    // bounds user data, not protocol handshake commands).
    let mut a = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));
    let b = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Push));

    // Feed `a` a real greeting so it enters the mechanism-handshake state.
    let greeting = b.poll_transmit();
    assert_eq!(greeting.len(), 64, "full greeting in one transmit");
    let greeting = Bytes::copy_from_slice(&greeting);
    a.handle_input(greeting).unwrap();

    // Long-form COMMAND frame header declaring ~256 MiB, no body.
    let declared: u64 = 256 * 1024 * 1024;
    let mut hdr = vec![0x06u8]; // FLAG_COMMAND | FLAG_LONG
    hdr.extend_from_slice(&declared.to_be_bytes());

    let err = a.handle_input(Bytes::from(hdr)).unwrap_err();
    assert!(matches!(err, Error::HandshakeFailed(_)), "got {err:?}");
}

#[test]
fn streaming_one_byte_at_a_time_handshake() {
    let mut push = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Push));
    let mut pull = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));

    let mut push_to_pull: Vec<u8> = Vec::new();
    let mut pull_to_push: Vec<u8> = Vec::new();

    for _ in 0..10_000 {
        let a = push.poll_transmit().to_vec();
        let b = pull.poll_transmit().to_vec();
        push.advance_transmit(a.len());
        pull.advance_transmit(b.len());
        push_to_pull.extend(a);
        pull_to_push.extend(b);

        if !push_to_pull.is_empty() {
            let byte = push_to_pull.remove(0);
            pull.handle_input(Bytes::copy_from_slice(&[byte])).unwrap();
        }

        if !pull_to_push.is_empty() {
            let byte = pull_to_push.remove(0);
            push.handle_input(Bytes::copy_from_slice(&[byte])).unwrap();
        }

        if push.is_ready() && pull.is_ready() {
            break;
        }
    }

    assert!(push.is_ready() && pull.is_ready());
}

#[cfg(feature = "curve")]
#[test]
fn curve_handshake_and_message_roundtrip() {
    use omq_proto::proto::mechanism::{CurveKeypair, CurveServerOptions, MechanismSetup};
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let mut server = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Pull).mechanism(
            MechanismSetup::CurveServer {
                our_keypair: server_kp,
                options: CurveServerOptions::default(),
            },
        ),
    );

    let mut client = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Push).mechanism(
            MechanismSetup::CurveClient {
                our_keypair: client_kp,
                server_public: server_pub,
            },
        ),
    );

    for i in 0..10 {
        let s_out = server.poll_transmit();
        let c_out = client.poll_transmit();

        if s_out.is_empty() && c_out.is_empty() && (server.is_ready() || i > 0) {
            break;
        }

        server.advance_transmit(s_out.len());
        client.advance_transmit(c_out.len());

        if !s_out.is_empty() {
            client
                .handle_input(s_out)
                .expect("client accepts server bytes");
        }

        if !c_out.is_empty() {
            server
                .handle_input(c_out)
                .expect("server accepts client bytes");
        }
    }

    assert!(server.is_ready(), "server must reach Ready");
    assert!(client.is_ready(), "client must reach Ready");

    while server.poll_event().is_some() {}
    while client.poll_event().is_some() {}

    client
        .send_message(&Message::single("encrypted hello"))
        .unwrap();
    let c_out = client.poll_transmit();
    client.advance_transmit(c_out.len());
    server.handle_input(c_out).expect("server receives msg");

    let m = server.poll_message().expect("message");
    assert_eq!(m.part_bytes(0).unwrap(), &b"encrypted hello"[..]);
}

/// A connection whose CURVE transform the caller took must not fall back
/// to plaintext: a peer could then inject unauthenticated frames.
#[cfg(feature = "curve")]
#[test]
fn taken_curve_transform_blocks_input_and_sends_until_restored() {
    use omq_proto::proto::mechanism::{CurveKeypair, CurveServerOptions, MechanismSetup};
    let server_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;
    let mut server = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Pair).mechanism(
            MechanismSetup::CurveServer {
                our_keypair: server_kp,
                options: CurveServerOptions::default(),
            },
        ),
    );
    let mut client = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Pair).mechanism(
            MechanismSetup::CurveClient {
                our_keypair: CurveKeypair::generate(),
                server_public: server_pub,
            },
        ),
    );
    for _ in 0..10 {
        let (s_out, c_out) = (server.poll_transmit(), client.poll_transmit());
        server.advance_transmit(s_out.len());
        client.advance_transmit(c_out.len());
        if !s_out.is_empty() {
            client.handle_input(s_out).unwrap();
        }
        if !c_out.is_empty() {
            server.handle_input(c_out).unwrap();
        }
    }
    assert!(server.is_ready() && client.is_ready());

    let transform = server.take_transform().expect("CURVE installs a transform");
    // A plaintext data frame: short form, no flags, five bytes.
    let plaintext = Bytes::from_static(b"\x00\x05hello");
    assert!(matches!(
        server.handle_input(plaintext),
        Err(Error::Protocol(_))
    ));
    assert!(server.poll_message().is_none());
    assert!(matches!(
        server.send_message(&Message::single("leak")),
        Err(Error::Protocol(_))
    ));

    server.restore_transform(transform);
    client.send_message(&Message::single("sealed")).unwrap();
    let c_out = client.poll_transmit();
    client.advance_transmit(c_out.len());
    server.handle_input(c_out).unwrap();
    let message = server.poll_message().expect("message");
    assert_eq!(message.part_bytes(0).unwrap(), &b"sealed"[..]);
}

/// SUBSCRIBE sent through CURVE must arrive as `Event::Command` even when
/// the outer wire frame is DATA (not COMMAND). This simulates libzmq's
/// behavior: it wraps all post-handshake traffic in DATA frames and relies
/// on the encrypted inner flags byte (bit 0x02 = COMMAND) for demux.
///
/// Without the fix, the receiver trusted the outer frame's COMMAND bit,
/// which is never set by libzmq for CURVE traffic. SUBSCRIBE was then
/// misclassified as application data and silently dropped.
#[cfg(feature = "curve")]
#[test]
fn curve_command_demux() {
    use omq_proto::proto::command::Command;
    use omq_proto::proto::mechanism::{CurveKeypair, CurveServerOptions, MechanismSetup};

    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let mut pub_conn = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Pub).mechanism(
            MechanismSetup::CurveServer {
                our_keypair: server_kp,
                options: CurveServerOptions::default(),
            },
        ),
    );

    let mut sub_conn = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Sub).mechanism(
            MechanismSetup::CurveClient {
                our_keypair: client_kp,
                server_public: server_pub,
            },
        ),
    );

    pump(&mut pub_conn, &mut sub_conn);
    while pub_conn.poll_event().is_some() {}
    while sub_conn.poll_event().is_some() {}

    // SUB sends SUBSCRIBE "news." through CURVE. omq emits this as a wire
    // COMMAND frame (outer bit 0x04 set). Clear that bit to simulate what
    // libzmq sends: a DATA frame whose encrypted inner byte carries COMMAND.
    sub_conn
        .send_command(&Command::Subscribe(Bytes::from_static(b"news.")))
        .unwrap();
    let wire = sub_conn.poll_transmit();
    sub_conn.advance_transmit(wire.len());

    let mut libzmq_wire = wire.to_vec();
    assert_ne!(libzmq_wire[0] & 0x04, 0, "sanity: starts as COMMAND frame");
    libzmq_wire[0] &= !0x04; // clear COMMAND bit -> DATA frame

    pub_conn
        .handle_input(Bytes::from(libzmq_wire))
        .expect("pub accepts subscribe in DATA frame");

    let ev = pub_conn.poll_event().expect("expected command event");
    match ev {
        Event::Command(Command::Subscribe(prefix)) => {
            assert_eq!(&prefix[..], b"news.");
        }
        Event::Message(_) => panic!("SUBSCRIBE misclassified as data (COMMAND flag lost in CURVE)"),
        other => panic!("unexpected event: {other:?}"),
    }

    // Same for CANCEL.
    sub_conn
        .send_command(&Command::Cancel(Bytes::from_static(b"news.")))
        .unwrap();
    let wire = sub_conn.poll_transmit();
    sub_conn.advance_transmit(wire.len());

    let mut libzmq_wire = wire.to_vec();
    libzmq_wire[0] &= !0x04;

    pub_conn
        .handle_input(Bytes::from(libzmq_wire))
        .expect("pub accepts cancel in DATA frame");

    let ev = pub_conn.poll_event().expect("expected cancel event");
    match ev {
        Event::Command(Command::Cancel(prefix)) => {
            assert_eq!(&prefix[..], b"news.");
        }
        other => panic!("expected Cancel, got: {other:?}"),
    }
}

// --- Direct-recv codec API: peek / begin / supply -----------------

fn ready_pair() -> (Connection, Connection) {
    let (mut push, mut pull) = push_pull_pair();
    pump(&mut push, &mut pull);
    while push.poll_event().is_some() {}
    while pull.poll_event().is_some() {}

    (push, pull)
}

#[test]
fn peek_next_frame_payload_size_short_frame() {
    let (mut push, mut pull) = ready_pair();
    push.send_message(&Message::single("hi")).unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());

    pull.handle_input(wire.slice(..2)).unwrap();
    let info = pull.peek_next_frame_payload_size().unwrap().unwrap();
    assert_eq!(info.header_len, 2);
    assert_eq!(info.payload_len, 2);
    assert_eq!(info.buffered_payload_prefix, 0);
    assert!(!info.flags.command);
    assert!(!info.flags.more);
}

#[test]
fn peek_next_frame_payload_size_long_frame() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());

    pull.handle_input(wire.slice(..9)).unwrap();
    let info = pull.peek_next_frame_payload_size().unwrap().unwrap();
    assert_eq!(info.header_len, 9);
    assert_eq!(info.payload_len, 1024);
    assert_eq!(info.buffered_payload_prefix, 0);
}

#[test]
fn peek_reports_buffered_payload_prefix() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    // 9-byte header + 7 bytes of payload prefix.
    pull.handle_input(wire.slice(..16)).unwrap();
    let info = pull.peek_next_frame_payload_size().unwrap().unwrap();
    assert_eq!(info.buffered_payload_prefix, 7);
}

#[test]
fn peek_returns_none_on_partial_header() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    pull.handle_input(wire.slice(..3)).unwrap();
    assert!(pull.peek_next_frame_payload_size().unwrap().is_none());
}

#[test]
fn peek_returns_none_before_handshake() {
    let (_, pull) = push_pull_pair();
    assert!(pull.peek_next_frame_payload_size().unwrap().is_none());
}

#[test]
fn begin_returns_none_with_payload_prefix() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![7u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    pull.handle_input(wire.slice(..10)).unwrap();
    assert!(pull.begin_supplied_payload().is_none());
}

#[test]
fn begin_returns_none_without_full_header() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    pull.handle_input(wire.slice(..3)).unwrap();
    assert!(pull.begin_supplied_payload().is_none());
}

#[test]
fn supply_payload_emits_message() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0xABu8; 4096];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());

    pull.handle_input(wire.slice(..9)).unwrap();
    let payload_len = pull.begin_supplied_payload().expect("can switch");
    assert_eq!(payload_len, 4096);

    let payload = wire.slice(9..9 + payload_len);
    pull.supply_payload(payload).unwrap();
    let m = pull.poll_message().expect("message");
    assert_eq!(m.len(), 1);
    assert_eq!(m.part_bytes(0).unwrap(), big.as_slice());
}

#[test]
fn handle_input_rejected_during_supply() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    pull.handle_input(wire.slice(..9)).unwrap();
    pull.begin_supplied_payload().unwrap();
    let err = pull.handle_input(Bytes::from_static(b"x")).unwrap_err();
    assert!(matches!(err, Error::Protocol(_)));
}

#[test]
fn supplied_payload_keeps_reverse_messages_and_commands_ready() {
    let mut client = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Pair));
    let mut server = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pair));
    pump(&mut client, &mut server);
    while client.poll_event().is_some() {}
    while server.poll_event().is_some() {}

    let payload = Bytes::from(vec![7; 4096]);
    client
        .send_message(&Message::single(payload.clone()))
        .unwrap();
    let wire = client.poll_transmit();
    client.advance_transmit(wire.len());

    server.handle_input(wire.slice(..9)).unwrap();
    assert_eq!(server.begin_supplied_payload(), Some(payload.len()));
    assert!(server.is_ready(), "the handshake is still complete");
    assert!(server.poll_message().is_none(), "no partial delivery");

    server.send_message(&Message::single("reverse")).unwrap();
    server
        .send_command(&Command::Unknown {
            name: "CONTROL".into(),
            body: Bytes::from_static(b"live"),
        })
        .unwrap();

    let response = server.poll_transmit();
    server.advance_transmit(response.len());
    client.handle_input(response).unwrap();
    assert_eq!(
        client.poll_message().unwrap().part_slice(0),
        Some(b"reverse".as_slice())
    );
    assert!(
        matches!(client.poll_event(), Some(Event::Command(Command::Unknown { name, body }))
        if name == "CONTROL" && body == b"live"[..])
    );

    server.supply_payload(wire.slice(9..)).unwrap();
    assert_eq!(
        server.poll_message().unwrap().part_slice(0),
        Some(payload.as_ref())
    );
}

#[test]
fn supply_payload_rejects_size_mismatch() {
    let (mut push, mut pull) = ready_pair();
    let big = vec![0u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());
    pull.handle_input(wire.slice(..9)).unwrap();
    pull.begin_supplied_payload().unwrap();
    let err = pull
        .supply_payload(Bytes::from_static(b"too short"))
        .unwrap_err();
    assert!(matches!(err, Error::Protocol(_)));
}

#[test]
fn supply_payload_outside_state_errors() {
    let (_, mut pull) = ready_pair();
    let err = pull.supply_payload(Bytes::from_static(b"x")).unwrap_err();
    assert!(matches!(err, Error::Protocol(_)));
}

#[test]
fn ready_resumes_after_supply_payload() {
    // After a one-shot frame is supplied, the codec returns to Ready and
    // a subsequent in-buf-fed frame parses normally.
    let (mut push, mut pull) = ready_pair();
    let big = vec![1u8; 1024];
    push.send_message(&Message::single(Bytes::copy_from_slice(&big)))
        .unwrap();
    push.send_message(&Message::single("after")).unwrap();
    let wire = push.poll_transmit();
    push.advance_transmit(wire.len());

    // Frame 1: 9-byte header + 1024 = 1033 wire bytes.
    let frame1_total = 9 + 1024;
    pull.handle_input(wire.slice(..9)).unwrap();
    pull.begin_supplied_payload().unwrap();
    pull.supply_payload(wire.slice(9..frame1_total)).unwrap();
    pull.handle_input(wire.slice(frame1_total..)).unwrap();

    let m1 = pull.poll_message().expect("first message");
    let m2 = pull.poll_message().expect("second message");
    assert_eq!(m1.part_bytes(0).unwrap(), big.as_slice());
    assert_eq!(m2.part_bytes(0).unwrap(), &b"after"[..]);
}

#[cfg(feature = "curve")]
#[test]
fn supply_payload_through_curve() {
    use omq_proto::proto::mechanism::{CurveKeypair, CurveServerOptions, MechanismSetup};
    let server_kp = CurveKeypair::generate();
    let client_kp = CurveKeypair::generate();
    let server_pub = server_kp.public;

    let mut server = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Pull)
            .max_message_size(4096 + size_of::<Payload>())
            .mechanism(MechanismSetup::CurveServer {
                our_keypair: server_kp,
                options: CurveServerOptions::default(),
            }),
    );

    let mut client = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Push).mechanism(
            MechanismSetup::CurveClient {
                our_keypair: client_kp,
                server_public: server_pub,
            },
        ),
    );

    pump(&mut server, &mut client);
    while server.poll_event().is_some() {}
    while client.poll_event().is_some() {}

    let plaintext = vec![0xCDu8; 4096];
    client
        .send_message(&Message::single(Bytes::copy_from_slice(&plaintext)))
        .unwrap();
    let wire = client.poll_transmit();
    client.advance_transmit(wire.len());

    // The wire frame is a long-header data frame with curve-wrapped
    // ciphertext. Feed only the header and supply the ciphertext body.
    let info = {
        server.handle_input(wire.slice(..9)).unwrap();
        server.peek_next_frame_payload_size().unwrap().unwrap()
    };

    assert_eq!(info.header_len, 9);
    let payload_len = server.begin_supplied_payload().expect("can switch");
    assert_eq!(payload_len, info.payload_len);
    assert!(server.is_ready(), "CURVE handshake remains complete");

    server
        .send_command(&Command::Unknown {
            name: "CONTROL".into(),
            body: Bytes::from_static(b"encrypted reverse control"),
        })
        .unwrap();

    let response = server.poll_transmit();
    server.advance_transmit(response.len());
    client.handle_input(response).unwrap();
    assert!(
        matches!(client.poll_event(), Some(Event::Command(Command::Unknown { name, body }))
        if name == "CONTROL" && body == b"encrypted reverse control"[..])
    );

    server
        .supply_payload(wire.slice(9..9 + payload_len))
        .unwrap();
    let m = server.poll_message().expect("message after supply");
    assert_eq!(m.part_bytes(0).unwrap(), plaintext.as_slice());
}

#[test]
fn bad_signature_rejected() {
    let mut c = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));
    let wire = [0u8; 11];
    assert!(matches!(
        c.handle_input(Bytes::copy_from_slice(&wire)),
        Err(Error::Protocol(_))
    ));
}

// ---- ZWS (WebSocket mode) tests ----

#[cfg(feature = "ws")]
mod ws {
    use super::*;
    use omq_proto::proto::connection::WsRole;

    fn ws_push_pull_pair() -> (Connection, Connection) {
        let push = Connection::new(
            ConnectionConfig::new(Role::Client, SocketType::Push)
                .identity(Bytes::from_static(b"p"))
                .ws_role(WsRole::Client),
        );
        let pull = Connection::new(
            ConnectionConfig::new(Role::Server, SocketType::Pull).ws_role(WsRole::Server),
        );

        (push, pull)
    }

    fn pump_ws(a: &mut Connection, b: &mut Connection) {
        loop {
            let mut progress = false;
            let wire_a = a.poll_transmit();

            if !wire_a.is_empty() {
                b.handle_input(wire_a).expect("b accepts");
                a.advance_transmit(a.pending_transmit_size());
                progress = true;
            }

            let wire_b = b.poll_transmit();
            if !wire_b.is_empty() {
                a.handle_input(wire_b).expect("a accepts");
                b.advance_transmit(b.pending_transmit_size());
                progress = true;
            }

            if !progress {
                break;
            }
        }
    }

    #[test]
    fn ws_null_handshake() {
        let (mut push, mut pull) = ws_push_pull_pair();
        assert!(push.has_pending_transmit(), "mechanism start queues READY");
        pump_ws(&mut push, &mut pull);
        assert!(push.is_ready());
        assert!(pull.is_ready());
        let pev = push.poll_event().unwrap();
        let lev = pull.poll_event().unwrap();

        match (pev, lev) {
            (
                Event::HandshakeSucceeded {
                    peer_properties: p, ..
                },
                Event::HandshakeSucceeded {
                    peer_properties: l, ..
                },
            ) => {
                assert_eq!(p.socket_type, Some(SocketType::Pull));
                assert_eq!(l.socket_type, Some(SocketType::Push));
                assert_eq!(l.identity, Some(Bytes::from_static(b"p")));
            }
            other => panic!("expected HandshakeSucceeded, got {other:?}"),
        }
    }

    #[test]
    fn ws_message_roundtrip() {
        let (mut push, mut pull) = ws_push_pull_pair();
        pump_ws(&mut push, &mut pull);
        assert!(push.is_ready());

        push.send_message(&Message::from(Bytes::from_static(b"hello")))
            .unwrap();
        pump_ws(&mut push, &mut pull);
        let msg = pull.poll_message().unwrap();
        assert_eq!(msg.part_bytes(0).unwrap(), &b"hello"[..]);
    }

    #[test]
    fn ws_fast_path_enforces_message_overhead_limit() {
        let max = std::mem::size_of::<Payload>();
        let mut push = Connection::new(
            ConnectionConfig::new(Role::Client, SocketType::Push)
                .identity(Bytes::from_static(b"p"))
                .ws_role(WsRole::Client),
        );
        let mut pull = Connection::new(
            ConnectionConfig::new(Role::Server, SocketType::Pull)
                .max_message_size(max)
                .ws_role(WsRole::Server),
        );
        pump_ws(&mut push, &mut pull);
        assert!(push.is_ready());
        assert!(pull.is_ready());

        push.send_message(&Message::single("x")).unwrap();
        let bytes = push.poll_transmit();
        let err = pull.handle_input(bytes).unwrap_err();
        assert!(matches!(err, Error::MessageTooLarge { .. }));
    }

    #[test]
    fn ws_multipart_roundtrip() {
        let (mut push, mut pull) = ws_push_pull_pair();
        pump_ws(&mut push, &mut pull);

        let msg = Message::multipart([
            Bytes::from_static(b"frame1"),
            Bytes::from_static(b"frame2"),
            Bytes::from_static(b"frame3"),
        ]);
        push.send_message(&msg).unwrap();
        pump_ws(&mut push, &mut pull);
        let received = pull.poll_message().unwrap();
        assert_eq!(received.len(), 3);
        assert_eq!(received.part_bytes(0).unwrap(), &b"frame1"[..]);
        assert_eq!(received.part_bytes(1).unwrap(), &b"frame2"[..]);
        assert_eq!(received.part_bytes(2).unwrap(), &b"frame3"[..]);
    }

    #[test]
    fn ws_incompatible_types_rejected() {
        let mut a = Connection::new(
            ConnectionConfig::new(Role::Client, SocketType::Push).ws_role(WsRole::Client),
        );
        let mut b = Connection::new(
            ConnectionConfig::new(Role::Server, SocketType::Push).ws_role(WsRole::Server),
        );
        let wire_a = a.poll_transmit();

        if !wire_a.is_empty() {
            let _ = b.handle_input(wire_a);
            a.advance_transmit(a.pending_transmit_size());
        }

        let wire_b = b.poll_transmit();
        if !wire_b.is_empty() {
            let result = a.handle_input(wire_b);
            b.advance_transmit(b.pending_transmit_size());

            if let Err(Error::HandshakeFailed(msg)) = result {
                assert!(msg.contains("incompatible"));
                return;
            }
        }

        panic!("expected incompatible socket type rejection");
    }
}

#[test]
fn null_rejects_peer_as_server() {
    use bytes::BytesMut;
    use omq_proto::proto::greeting::{Greeting, MechanismName};

    let mut pull = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));
    // Drain the greeting pull wants to send
    let _ = pull.poll_transmit();

    // Craft a greeting with as_server=1 and NULL mechanism
    let bad_greeting = Greeting::current(MechanismName::NULL, true);
    let mut buf = BytesMut::new();
    bad_greeting.encode(&mut buf);

    let err = pull.handle_input(buf.freeze()).unwrap_err();
    assert!(
        matches!(err, Error::HandshakeFailed(ref msg) if msg.contains("as-server")),
        "expected as-server rejection, got: {err:?}"
    );
}

fn raw_ready_connection(
    socket_type: SocketType,
    peer_type: SocketType,
    version: (u8, u8),
) -> Connection {
    use bytes::BytesMut;
    use omq_proto::proto::{command, frame, greeting};

    let mut connection = Connection::new(ConnectionConfig::new(Role::Server, socket_type));
    let mut wire = BytesMut::new();
    greeting::Greeting {
        major: version.0,
        minor: version.1,
        mechanism: greeting::MechanismName::NULL,
        as_server: false,
    }
    .encode(&mut wire);

    let mut body = BytesMut::new();
    command::encode(
        &Command::Ready(command::PeerProperties::default().with_socket_type(peer_type)),
        &mut body,
    );
    frame::encode_frame(
        &omq_proto::message::Frame {
            flags: omq_proto::message::FrameFlags::COMMAND,
            payload: Payload::from_bytes(body.freeze()),
        },
        &mut wire,
    );

    connection.handle_input(wire.freeze()).unwrap();
    assert!(connection.is_ready());

    let pending = connection.pending_transmit_size();
    connection.advance_transmit(pending);
    while connection.poll_event().is_some() {}

    connection
}

#[test]
fn version_negotiation_preserves_our_minor_for_newer_major() {
    for (major, minor, expected) in [(3, 0, 0), (3, 1, 1), (3, 255, 1), (4, 0, 1), (255, 0, 1)] {
        let connection = raw_ready_connection(SocketType::Sub, SocketType::Pub, (major, minor));
        assert_eq!(connection.peer_minor(), expected, "version {major}.{minor}");
    }
}

#[test]
fn subscriptions_use_negotiated_wire_format() {
    for version in [(3, 0), (3, 1), (4, 0)] {
        let mut connection = raw_ready_connection(SocketType::Sub, SocketType::Pub, version);
        for prefix in [
            Bytes::new(),
            Bytes::from_static(b"topic"),
            Bytes::from(vec![b't'; 300]),
        ] {
            for (tag, cmd) in [
                (1, Command::Subscribe(prefix.clone())),
                (0, Command::Cancel(prefix.clone())),
            ] {
                connection.send_command(&cmd).unwrap();
                let wire = connection.poll_transmit();
                connection.advance_transmit(wire.len());
                let long = wire[0] & 2 != 0;
                let header_len = if long { 9 } else { 2 };

                if version == (3, 0) {
                    assert_eq!(wire[0] & 5, 0, "legacy subscriptions are final data frames");
                    assert_eq!(wire[header_len], tag);
                    assert_eq!(&wire[header_len + 1..], prefix.as_ref());
                } else {
                    assert_eq!(wire[0] & 5, 4);
                    let decoded =
                        omq_proto::proto::command::decode(wire.slice(header_len..)).unwrap();

                    match (decoded, tag) {
                        (Command::Subscribe(got), 1) | (Command::Cancel(got), 0) => {
                            assert_eq!(got, prefix);
                        }
                        (got, _) => panic!("wrong subscription: {got:?}"),
                    }
                }
            }
        }
    }
}

#[test]
fn single_frame_sockets_discard_whole_multipart_and_accept_next_message() {
    for (socket, peer) in [
        (SocketType::Client, SocketType::Server),
        (SocketType::Server, SocketType::Client),
        (SocketType::Gather, SocketType::Scatter),
        (SocketType::Channel, SocketType::Channel),
    ] {
        let mut receiver = raw_ready_connection(socket, peer, (3, 1));
        // Inline final frames and split reads must both stay inside the discarded message.
        for chunk_size in [1, 4096] {
            let mut wire = vec![1, 1, b'a', 1, 1, b'b'];
            wire.extend_from_slice(&[4, 8, 4, b'P', b'I', b'N', b'G', 0, 0, b'x']);
            wire.extend_from_slice(&[0, 1, b'c', 0, 2, b'o', b'k']);

            for chunk in wire.chunks(chunk_size) {
                receiver
                    .handle_input(Bytes::copy_from_slice(chunk))
                    .unwrap();
            }

            let message = receiver.poll_message().unwrap();
            assert_eq!(message.part_bytes(0).unwrap(), b"ok".as_slice());
            assert!(
                receiver.poll_message().is_none(),
                "leaked multipart for {socket:?}"
            );
            let pong = receiver.poll_transmit();
            assert_eq!(
                &pong[2..],
                b"\x04PONGx",
                "control survives multipart discard"
            );
            receiver.advance_transmit(pong.len());
        }
    }
}

#[test]
fn received_ping_ttl_is_cleared_by_subsequent_input() {
    use std::time::Duration;

    let mut receiver = raw_ready_connection(SocketType::Pair, SocketType::Pair, (3, 1));
    let ping = Bytes::from_static(b"\x04\x07\x04PING\x00\x02");
    receiver.handle_input(ping.clone()).unwrap();
    assert_eq!(
        receiver.peer_heartbeat_ttl(),
        Some(Duration::from_millis(200))
    );

    receiver.resume_input().unwrap();
    receiver.handle_input(Bytes::new()).unwrap();
    assert!(
        receiver.peer_heartbeat_ttl().is_some(),
        "empty input is not peer activity"
    );

    receiver.handle_input(Bytes::from_static(b"\x00")).unwrap();
    assert_eq!(
        receiver.peer_heartbeat_ttl(),
        None,
        "even partial input shows life"
    );
    receiver.handle_input(Bytes::from_static(b"\x01x")).unwrap();
    assert!(receiver.poll_message().is_some());

    let mut combined = ping.to_vec();
    combined.extend_from_slice(b"\x00\x01y");
    receiver.handle_input(Bytes::from(combined)).unwrap();
    assert_eq!(
        receiver.peer_heartbeat_ttl(),
        None,
        "coalesced traffic clears TTL"
    );

    receiver.handle_input(ping).unwrap();
    receiver
        .handle_input(Bytes::from_static(b"\x04\x07\x04PING\x00\x00"))
        .unwrap();
    assert_eq!(
        receiver.peer_heartbeat_ttl(),
        None,
        "zero TTL disables the peer timer"
    );
}

#[test]
fn an_announced_ttl_outlives_later_input() {
    use std::time::Duration;

    let mut receiver = raw_ready_connection(SocketType::Pair, SocketType::Pair, (3, 1));
    assert_eq!(receiver.peer_announced_ttl(), None);

    receiver
        .handle_input(Bytes::from_static(b"\x04\x07\x04PING\x00\x02"))
        .unwrap();
    receiver.resume_input().unwrap();

    receiver
        .handle_input(Bytes::from_static(b"\x00\x01x"))
        .unwrap();
    assert!(receiver.poll_message().is_some());
    assert_eq!(receiver.peer_heartbeat_ttl(), None);
    assert_eq!(
        receiver.peer_announced_ttl(),
        Some(Duration::from_millis(200)),
        "later input keeps the announcement"
    );

    receiver
        .handle_input(Bytes::from_static(b"\x04\x07\x04PING\x00\x00"))
        .unwrap();
    assert_eq!(receiver.peer_announced_ttl(), None, "zero TTL withdraws it");
}

#[test]
fn invalid_greeting_roles_are_rejected() {
    for flag in [2, 255] {
        let mut receiver = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pair));
        let peer = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Pair));
        let mut greeting = peer.poll_transmit().to_vec();
        greeting[32] = flag;
        assert!(matches!(
            receiver.handle_input(Bytes::from(greeting)),
            Err(Error::Protocol(_))
        ));
    }
}

#[test]
fn incompatible_peer_gets_error_before_close() {
    let mut receiver = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));
    let mut peer = Connection::new(ConnectionConfig::new(Role::Client, SocketType::Pub));

    let greeting = peer.poll_transmit();
    peer.advance_transmit(greeting.len());
    receiver.handle_input(greeting).unwrap();
    let response = receiver.poll_transmit();
    receiver.advance_transmit(response.len());
    let _ = peer.handle_input(response);

    let wire = peer.poll_transmit();
    assert!(matches!(
        receiver.handle_input(wire),
        Err(Error::HandshakeFailed(_))
    ));

    let error = receiver.poll_transmit();
    assert!(matches!(
        omq_proto::proto::command::decode(error.slice(2..)).unwrap(),
        Command::Error { .. }
    ));
}

#[cfg(feature = "plain")]
#[test]
fn plain_security_roles_are_independent_of_transport_roles() {
    use omq_proto::Options;
    let mut server = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Pull).mechanism(
            Options::default()
                .plain_server(|peer| {
                    peer.username.as_deref() == Some("alice")
                        && peer.password.as_deref() == Some("secret")
                })
                .mechanism,
        ),
    );

    let mut client = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Push)
            .mechanism(Options::default().plain_client("alice", "secret").mechanism),
    );
    assert_eq!(server.poll_transmit()[32], 1);
    assert_eq!(client.poll_transmit()[32], 0);
    pump(&mut server, &mut client);
    client
        .send_message(&Message::single("authenticated"))
        .unwrap();
    pump(&mut server, &mut client);
    assert_eq!(
        server.poll_message().unwrap().part_bytes(0).unwrap(),
        b"authenticated".as_slice()
    );
}

#[cfg(feature = "curve")]
#[test]
fn curve_security_roles_and_discard_preserve_encrypted_stream() {
    use omq_proto::{CurveKeypair, Options};

    let keypair = CurveKeypair::generate();
    let public = keypair.public;
    let mut server = Connection::new(
        ConnectionConfig::new(Role::Client, SocketType::Server)
            .mechanism(Options::default().curve_server(keypair).mechanism),
    );
    let mut client = Connection::new(
        ConnectionConfig::new(Role::Server, SocketType::Client).mechanism(
            Options::default()
                .curve_client(CurveKeypair::generate(), public)
                .mechanism,
        ),
    );

    assert_eq!(server.poll_transmit()[32], 1);
    assert_eq!(client.poll_transmit()[32], 0);
    pump(&mut server, &mut client);

    client
        .send_message(&Message::multipart(["discard", "both"]))
        .unwrap();
    client
        .send_command(&Command::Ping {
            ttl_deciseconds: 0,
            context: Bytes::new(),
        })
        .unwrap();
    client.send_message(&Message::single("encrypted")).unwrap();

    pump(&mut server, &mut client);
    assert_eq!(
        server.poll_message().unwrap().part_bytes(0).unwrap(),
        b"encrypted".as_slice()
    );
    assert!(server.poll_message().is_none());

    client.send_message(&Message::single("next nonce")).unwrap();
    pump(&mut server, &mut client);
    assert_eq!(
        server.poll_message().unwrap().part_bytes(0).unwrap(),
        b"next nonce".as_slice()
    );
}

mod deferred_authentication {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use omq_proto::proto::mechanism::MechanismSetup;
    use omq_proto::{AuthenticationResult, Authenticator};

    struct Counted {
        calls: Arc<AtomicUsize>,
        authenticator: Authenticator,
    }

    fn counted(result: AuthenticationResult) -> Counted {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();

        Counted {
            calls,
            authenticator: Authenticator::new_with_result(move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                result.clone()
            }),
        }
    }

    /// Pump both directions. Run each deferred call only after checking that
    /// the server neither called the authenticator inline nor sent anything
    /// past it.
    fn pump(
        client: &mut Connection,
        server: &mut Connection,
        calls: &AtomicUsize,
    ) -> Result<(), Error> {
        loop {
            // Like an I/O driver, hold input while the server waits.
            let c_out = if server.accepts_input() {
                client.poll_transmit()
            } else {
                Bytes::new()
            };

            let s_out = server.poll_transmit();
            let request = server.take_authentication_request();

            if c_out.is_empty() && s_out.is_empty() && request.is_none() {
                return Ok(());
            }

            if !c_out.is_empty() {
                client.advance_transmit(c_out.len());
                server.handle_input(c_out)?;
            }

            if !s_out.is_empty() {
                server.advance_transmit(s_out.len());
                client.handle_input(s_out)?;
            }

            if let Some(request) = request {
                assert_eq!(calls.load(Ordering::SeqCst), 0, "called inline");
                assert!(server.awaiting_authentication());
                assert!(!server.accepts_input());
                assert!(server.poll_transmit().is_empty(), "sent past the decision");
                assert!(server.take_authentication_request().is_none());
                server.complete_authentication(request.run())?;
            }
        }
    }

    fn pair(server: MechanismSetup, client: MechanismSetup) -> (Connection, Connection) {
        let server = Connection::new(
            ConnectionConfig::new(Role::Server, SocketType::Pull)
                .mechanism(server)
                .defer_authentication(true),
        );
        let client = Connection::new(
            ConnectionConfig::new(Role::Client, SocketType::Push).mechanism(client),
        );

        (client, server)
    }

    fn assert_admitted(server: MechanismSetup, client: MechanismSetup, calls: &AtomicUsize) {
        let (mut client, mut server) = pair(server, client);
        pump(&mut client, &mut server, calls).unwrap();
        assert!(client.is_ready() && server.is_ready());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let Some(Event::HandshakeSucceeded {
            peer_properties, ..
        }) = server.poll_event()
        else {
            panic!("server handshake event");
        };

        assert_eq!(
            peer_properties.authentication.user_id.as_deref(),
            Some(&b"alice"[..])
        );
    }

    fn allow() -> AuthenticationResult {
        AuthenticationResult::allow().with_user_id(Bytes::from_static(b"alice"))
    }

    #[test]
    fn null_server_waits_for_the_decision() {
        let auth = counted(allow());
        assert_admitted(
            MechanismSetup::NullServer {
                authenticator: auth.authenticator,
            },
            MechanismSetup::Null,
            &auth.calls,
        );
    }

    #[test]
    fn denied_decision_sends_error_and_fails_both_sides() {
        let auth = counted(AuthenticationResult::deny());
        let (mut client, mut server) = pair(
            MechanismSetup::NullServer {
                authenticator: auth.authenticator,
            },
            MechanismSetup::Null,
        );
        let err = pump(&mut client, &mut server, &auth.calls).unwrap_err();
        assert!(
            matches!(
                err,
                Error::AuthenticationFailed {
                    status: omq_proto::AuthenticationStatus::Denied,
                    ..
                }
            ),
            "{err:?}"
        );
        let error = server.poll_transmit();
        assert!(!error.is_empty(), "server must queue ERROR");
        assert!(matches!(
            client.handle_input(error),
            Err(Error::HandshakeRefused(_))
        ));
        assert!(!server.is_ready());
    }

    #[cfg(feature = "plain")]
    #[test]
    fn plain_server_waits_for_the_decision() {
        let auth = counted(allow());
        assert_admitted(
            MechanismSetup::PlainServer {
                authenticator: auth.authenticator,
            },
            MechanismSetup::PlainClient {
                username: "alice".into(),
                password: "secret".into(),
            },
            &auth.calls,
        );
    }

    #[cfg(feature = "curve")]
    #[test]
    fn curve_server_waits_for_the_decision() {
        use omq_proto::proto::mechanism::{CurveKeypair, CurveServerOptions};
        let auth = counted(allow());
        let server_kp = CurveKeypair::generate();
        let server_public = server_kp.public;
        let mut options = CurveServerOptions::default();
        options.authenticator = Some(auth.authenticator);

        assert_admitted(
            MechanismSetup::CurveServer {
                our_keypair: server_kp,
                options,
            },
            MechanismSetup::CurveClient {
                our_keypair: CurveKeypair::generate(),
                server_public,
            },
            &auth.calls,
        );
    }
}
