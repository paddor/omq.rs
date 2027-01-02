//! The test vectors of draft RFC 56.

use super::super::super::curve::MESSAGE_PREFIX;
use super::*;
use crate::message::FrameFlags;

/// SHA-256 of the public keys S, C, and C'.
const PUBLIC_KEYS_SHA256: [&str; 3] = [
    "c9a3565ffde4f72b51661be391ee13e46378d7f06dd5c8bf5af9d2cfb5b8336b",
    "a1f324bc0701f1234fbba7b11901023b3644f3bb8c6eb4ee4368d7e859eb6228",
    "16d45093092340243d45658677c5da16fdb08ba7cfdbfcf24f43f1535a84ab27",
];

const PROLOGUE: &str = "03024352595054000000000000000000000000000000000000000000000000000000000000000000\
    00000000000000000000000000000302435259505400000000000000000000000000000000000000\
    00000000000000000000000000000000000000000000000000000000";

const OFFER: &str = "054f4646455206537569746573000000095857494e472d4b4559";
const SELECT: &str = "0653454c454354055375697465000000095857494e472d4b4559";

/// Expected values of one handshake, in hex. Commands include their name.
struct Vectors {
    hello_sha256: &'static str,
    welcome_sha256: &'static str,
    client_key: &'static str,
    server_key: &'static str,
    initiate: &'static str,
    ready: &'static str,
    /// Sent in place of READY, with reason "400".
    error: &'static str,
    /// Two from the client, then one from the server.
    messages: [&'static str; 3],
}

/// The client has no permanent key.
const ANONYMOUS: Vectors = Vectors {
    hello_sha256: "925c9fbf5cb0de7f0f3ebc83a32138936268288c78f32be1c06aa97be597d4b9",
    welcome_sha256: "2054a803db3e088bafc7d8fd8dfaeb17b344a2ff89505669d824cd45067c909c",
    client_key: "3a7a6efda33cd31af04302112ef90e70ab01e336360918cb1ee012e547ce4b10",
    server_key: "d3d258504990a367d5d0aaaf298799abd1b085e8838146e0748f57ca1d1f1f54",
    initiate: "08494e495449415445e8d0df87e11d9252e4235260ed0def8d8b49212a5c6c39c54c6d516c9216c6\
        bf67de577d53855336313541ae29516903ab35fa",
    ready: "0552454144591fcfc1da436f3979db9146832a654ff266b27b0e568d107037b5cf666637a1b57314\
        1b52c72e",
    error: "054552524f52666a2b2e33d74be5a3ffdcdb3f7bea36310ca83c",
    messages: [
        "074d45535341474504e5d9d8cba51ee3a300d0ef3fe2ff8d8369bfaaab5c",
        "074d455353414745fd3e96a84f1fd6f1a9e0e050c9b58e6982ac99e13de6",
        "074d455353414745489e17eca81d73419306d55e732d86d213fcbb694303b712",
    ],
};

/// The client has the permanent key C.
const KEYED: Vectors = Vectors {
    hello_sha256: "a1809e5307d03ef9532606935a2e1edc167de4e0965896584797b2618b9d6ea4",
    welcome_sha256: "9f91f01b2f3cc6d69ea9542f238f3f071a008460c0b0e80435a44718d2448a18",
    client_key: "d337313ce38f2a4da92eb2458bbb3cd838d9fe10fb279009b35c60e858830d37",
    server_key: "fc9881f89303581689591850fd6c212d3a918237bf6ea33cd966b9e986e1bfaf",
    initiate: "08494e495449415445b2e8960e96c511714eaee2e1c968bf0f895042076f391c591dcb1e7a349bb1\
        7f86cb4d99b0367f3df456d364f7eda621411e56",
    ready: "05524541445915e27631371110a2fbb0529673102c58048057825c8708370b3f14331f90fc63ef63\
        c52cba80",
    error: "054552524f525bf11736e7ed2467d49dd16337eca7073499712c",
    messages: [
        "074d45535341474545c30c2d5cdf9500331bb7361e4bb81373f6036d8286",
        "074d455353414745af79e23587e8035fc5190cda2cf8d5d663a993bbd19a",
        "074d455353414745eb93efe5574d709930e2808746b277a7cc2142d954e01983",
    ],
};

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    bytes.iter().fold(String::new(), |mut out, byte| {
        write!(out, "{byte:02x}").unwrap();
        out
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn keypair(first: u8) -> XWingKeypair {
    XWingKeypair::from_secret(XWingSecretKey::from_bytes(std::array::from_fn(|i| {
        first + u8::try_from(i).unwrap()
    })))
}

/// A command as it goes over the wire, with its name.
fn octets(cmd: &Command) -> Vec<u8> {
    let (name, body) = parts(cmd);
    let len = u8::try_from(name.len()).unwrap();

    [&[len], name, body].concat()
}

fn greetings() -> Prologue {
    use crate::proto::greeting::{Greeting, ZMTP_MINOR_CRYPT};

    let mut greeting = BytesMut::new();
    Greeting {
        minor: ZMTP_MINOR_CRYPT,
        ..Greeting::current(MechanismName::CRYPT, false)
    }
    .encode(&mut greeting);
    let greeting = greeting.as_ref().try_into().unwrap();

    prologue(&greeting, &greeting, true)
}

#[test]
fn keys_and_prologue_match() {
    let keys = [0, 32, 64].map(|first| sha256_hex(keypair(first).public().as_bytes()));
    assert_eq!(keys, PUBLIC_KEYS_SHA256);
    assert_eq!(hex(&greetings()), PROLOGUE);
}

#[test]
fn anonymous_handshake_matches() {
    check_handshake(&ANONYMOUS, None);
}

#[test]
fn handshake_with_client_key_matches() {
    check_handshake(&KEYED, Some(keypair(32)));
}

fn check_handshake(expected: &Vectors, client_key: Option<XWingKeypair>) {
    let server_key = keypair(0);
    let mut client = CryptClient::new(server_key.public().clone(), client_key);
    let mut server = CryptServer::new(server_key, None, None);
    client.set_prologue(greetings());
    server.set_prologue(greetings());

    let mut client_props = props(SocketType::Dealer);
    client_props.identity = Some(Bytes::new());
    server.start(props(SocketType::Router)).unwrap();

    let (mut out, mut answer) = (Vec::new(), Vec::new());
    client.start(&mut out, client_props).unwrap();
    let offer = out.remove(0);
    assert_eq!(hex(&octets(&offer)), OFFER);

    server.on_command(offer, &mut answer).unwrap();
    let select = answer.remove(0);
    assert_eq!(hex(&octets(&select)), SELECT);

    let mut seeds = Seeds::sequences(&[(64, 32), (96, 64)]);
    client
        .on_command_with(select, &mut out, &mut seeds)
        .unwrap();
    let hello = out.remove(0);
    assert_eq!(sha256_hex(&octets(&hello)), expected.hello_sha256);

    let mut seeds = Seeds::sequences(&[(160, 64), (16, 64)]);
    server
        .on_command_with(hello, &mut answer, &mut seeds)
        .unwrap();
    let welcome = answer.remove(0);
    assert_eq!(sha256_hex(&octets(&welcome)), expected.welcome_sha256);

    client.on_command(welcome, &mut out).unwrap();
    let initiate = out.remove(0);
    assert_eq!(hex(&octets(&initiate)), expected.initiate);

    server.on_command(initiate, &mut answer).unwrap();
    let ready = answer.remove(0);
    assert_eq!(hex(&octets(&ready)), expected.ready);

    client.on_command(ready, &mut out).unwrap();
    check_messages(expected, client, server);
}

fn check_messages(expected: &Vectors, mut client: CryptClient, mut server: CryptServer) {
    let mut client = client.build_transform().unwrap();
    let mut server = server.build_transform().unwrap();

    let sent = [
        client.encrypt_message_frame(FrameFlags::MORE, b"Hello"),
        client.encrypt_message_frame(FrameFlags::LAST, b"World"),
        server.encrypt_message_frame(FrameFlags::COMMAND, b"\x04PING\x00\x00"),
    ]
    .map(|frame| frame.unwrap());
    assert_eq!(sent.each_ref().map(|frame| hex(frame)), expected.messages);

    for (frame, flags, text) in [
        (&sent[0], (true, false), &b"Hello"[..]),
        (&sent[1], (false, false), b"World"),
    ] {
        let body = &frame[MESSAGE_PREFIX.len()..];
        let (more, command, plaintext) = server.decrypt_message(body).unwrap();
        assert_eq!((more, command), flags);
        assert_eq!(plaintext.as_slice(), text);
    }
}

/// The keys that the RFC lists are enough to open and seal its boxes, so an
/// implementation can check each step alone.
#[test]
fn listed_keys_open_the_listed_boxes() {
    for expected in [&ANONYMOUS, &KEYED] {
        let key = |text| BoxKey::new(&unhex(text).try_into().unwrap());
        let (client, server) = (key(expected.client_key), key(expected.server_key));

        let initiate = unhex(expected.initiate);
        let text = client.open(NONCE_INITIATE, "INITIATE", &initiate[9..]);
        assert!(
            text.unwrap()
                .starts_with(b"\x0bSocket-Type\0\0\0\x06DEALER")
        );

        let error = unhex(expected.error);
        let refusal = client::open_refusal(&server, &error[6..]).unwrap();
        assert_eq!(refused_reason(&refusal), Some("400"));
        let sealed = server.seal(NONCE_ERROR, b"\x03400");
        assert_eq!(hex(&error[6..]), hex(&sealed));
    }
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}
