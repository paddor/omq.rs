use std::convert::Infallible;

use rand::rand_core::{TryCryptoRng, TryRng};
use sha2::{Digest, Sha256};
use x25519_dalek::{PublicKey, StaticSecret};

use super::super::{
    AuthenticationResult, AuthenticationStatus, Authenticator, MechanismPeerInfo, MechanismStep,
    XWingKeypair, XWingSecretKey,
};
use super::client::HELLO_HEADER_LEN;
use super::kem::{CIPHERTEXT_LEN, EncapsulationKey, LOW_ORDER_KEYS, PUBLIC_KEY_LEN};
use super::*;
use crate::proto::SocketType;

mod messages;
mod negotiation;
mod vectors;

/// Hands out fixed bytes in place of random ones.
struct Seeds(Vec<u8>);

impl Seeds {
    /// The RFC's `seq (a, n)` for each pair, in order.
    fn sequences(parts: &[(u8, u8)]) -> Self {
        let sequence = |&(first, len): &(u8, u8)| (0..len).map(move |i| first.wrapping_add(i));
        Self(parts.iter().flat_map(sequence).collect())
    }
}

impl TryRng for Seeds {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> std::result::Result<u32, Infallible> {
        unreachable!("keys and ciphertexts are drawn as bytes")
    }

    fn try_next_u64(&mut self) -> std::result::Result<u64, Infallible> {
        unreachable!("keys and ciphertexts are drawn as bytes")
    }

    fn try_fill_bytes(&mut self, out: &mut [u8]) -> std::result::Result<(), Infallible> {
        let rest = self.0.split_off(out.len());
        out.copy_from_slice(&self.0);
        self.0 = rest;
        Ok(())
    }
}

impl TryCryptoRng for Seeds {}

const PROLOGUE: Prologue = [7; 108];

fn props(socket_type: SocketType) -> PeerProperties {
    PeerProperties::default().with_socket_type(socket_type)
}

fn parts(cmd: &Command) -> (&[u8], &Bytes) {
    let Command::Unknown { name, body } = cmd else {
        panic!("handshake commands are raw, got {cmd:?}");
    };
    (name, body)
}

/// Flip one bit of a command body.
fn tampered(cmd: &Command, at: usize) -> Command {
    let Command::Unknown { name, body } = cmd else {
        panic!("handshake commands are raw, got {cmd:?}");
    };
    let mut body = body.to_vec();
    body[at] ^= 1;
    Command::Unknown {
        name: name.clone(),
        body: body.into(),
    }
}

/// A client and server that hold `PROLOGUE`, and the client's OFFER.
fn start(
    server_key: XWingKeypair,
    client_key: Option<XWingKeypair>,
    authenticator: Option<Authenticator>,
) -> (CryptClient, CryptServer, Command) {
    let mut client = CryptClient::new(server_key.public().clone(), client_key);
    let mut server = CryptServer::new(server_key, authenticator, None);
    client.set_prologue(PROLOGUE);
    server.set_prologue(PROLOGUE);
    server.start(props(SocketType::Pull)).unwrap();

    let mut out = Vec::new();
    client.start(&mut out, props(SocketType::Push)).unwrap();
    (client, server, out.remove(0))
}

/// Carry OFFER and SELECT. Returns the client's HELLO.
fn negotiate(client: &mut CryptClient, server: &mut CryptServer, offer: Command) -> Command {
    let (mut select, mut hello) = (Vec::new(), Vec::new());
    server.on_command(offer, &mut select).unwrap();
    client.on_command(select.remove(0), &mut hello).unwrap();
    hello.remove(0)
}

/// A client and server after the negotiation, and the client's HELLO.
struct Pair {
    client: CryptClient,
    server: CryptServer,
    hello: Command,
    client_key: Option<XWingKeypair>,
}

impl Pair {
    fn new(client_key: Option<XWingKeypair>, authenticator: Option<Authenticator>) -> Self {
        let (mut client, mut server, offer) =
            start(XWingKeypair::generate(), client_key.clone(), authenticator);
        let hello = negotiate(&mut client, &mut server, offer);

        Self {
            client,
            server,
            hello,
            client_key,
        }
    }

    fn keyed() -> Self {
        Self::new(Some(XWingKeypair::generate()), None)
    }

    fn welcome(&mut self) -> Command {
        let mut out = Vec::new();
        self.server
            .on_command(self.hello.clone(), &mut out)
            .unwrap();
        out.remove(0)
    }

    fn initiate(&mut self) -> Command {
        let welcome = self.welcome();
        let mut out = Vec::new();
        self.client.on_command(welcome, &mut out).unwrap();
        out.remove(0)
    }

    /// What the server answers to INITIATE, and how its step ended.
    fn answer(&mut self) -> (Vec<Command>, Result<MechanismStep>) {
        let initiate = self.initiate();
        let mut out = Vec::new();
        let step = self.server.on_command(initiate, &mut out);
        (out, step)
    }

    /// The transforms of client and server after the whole handshake.
    fn transforms(mut self) -> (CryptTransform, CryptTransform) {
        let (mut out, step) = self.answer();
        assert!(matches!(step, Ok(MechanismStep::Complete { .. })));
        self.client
            .on_command(out.remove(0), &mut Vec::new())
            .unwrap();

        (
            self.client.build_transform().unwrap(),
            self.server.build_transform().unwrap(),
        )
    }
}

fn is_soft_failure<T>(result: &Result<T>) -> bool {
    matches!(result, Err(Error::HandshakeFailed(_)))
}

#[test]
fn both_sides_learn_the_verified_keys() {
    for client_key in [None, Some(XWingKeypair::generate())] {
        let mut pair = Pair::new(client_key, None);
        let (mut out, step) = pair.answer();
        let Ok(MechanismStep::Complete { peer_properties }) = step else {
            panic!("server must complete, got {step:?}");
        };
        let authentication = &peer_properties.authentication;
        assert_eq!(authentication.mechanism, Some(MechanismName::CRYPT));
        assert_eq!(authentication.crypt_suite, Some(CryptSuite::XWingKey));
        let expected = pair.client_key.as_ref().map(|key| key.public().clone());
        assert_eq!(
            authentication.public_key,
            expected.map(crate::PeerPublicKey::XWing)
        );
        assert_eq!(peer_properties.socket_type, Some(SocketType::Push));

        let step = pair.client.on_command(out.remove(0), &mut out);
        let Ok(MechanismStep::Complete { peer_properties }) = step else {
            panic!("client must complete, got {step:?}");
        };
        assert!(matches!(
            peer_properties.authentication.public_key,
            Some(crate::PeerPublicKey::XWing(_))
        ));
        assert_eq!(peer_properties.socket_type, Some(SocketType::Pull));
    }
}

#[test]
fn a_changed_greeting_fails_the_first_box() {
    for side in ["client", "server"] {
        let mut changed = PROLOGUE;
        changed[1] ^= 1;

        let server_key = XWingKeypair::generate();
        let mut client = CryptClient::new(server_key.public().clone(), None);
        let mut server = CryptServer::new(server_key, None, None);
        client.set_prologue(if side == "client" { changed } else { PROLOGUE });
        server.set_prologue(if side == "server" { changed } else { PROLOGUE });
        server.start(props(SocketType::Pull)).unwrap();
        let mut out = Vec::new();
        client.start(&mut out, props(SocketType::Push)).unwrap();
        let hello = negotiate(&mut client, &mut server, out.remove(0));

        let mut answer = Vec::new();
        let step = server.on_command(hello, &mut answer);
        assert!(is_soft_failure(&step), "{side}: {step:?}");
        assert!(answer.is_empty(), "no ERROR answers a bad HELLO");
    }
}

#[test]
fn a_mechanism_without_greetings_does_not_start() {
    let key = XWingKeypair::generate();
    let mut client = CryptClient::new(key.public().clone(), None);
    let step = client.start(&mut Vec::new(), props(SocketType::Push));
    assert!(is_soft_failure(&step));

    let step = CryptServer::new(key, None, None).start(props(SocketType::Pull));
    assert!(is_soft_failure(&step));
}

#[test]
fn a_changed_hello_is_dropped_without_an_answer() {
    let transient = 0;
    let ciphertext = transient + PUBLIC_KEY_LEN;
    let hello_box = HELLO_HEADER_LEN;
    for at in [
        transient,
        ciphertext,
        ciphertext + CIPHERTEXT_LEN - 1,
        hello_box,
        hello_box + BOX_TAG_LEN,
    ] {
        let mut pair = Pair::keyed();
        let mut out = Vec::new();
        let step = pair.server.on_command(tampered(&pair.hello, at), &mut out);
        assert!(is_soft_failure(&step), "octet {at}: {step:?}");
        assert!(out.is_empty(), "octet {at}");

        // The failed step is final.
        let step = pair.server.on_command(pair.hello, &mut out);
        assert!(is_soft_failure(&step), "octet {at}");
    }
}

#[test]
fn a_hello_or_welcome_of_another_length_is_dropped() {
    let mut pair = Pair::keyed();
    let (_, body) = parts(&pair.hello);
    for len in [0, 1, 8, body.len() - 1, body.len() - PUBLIC_KEY_LEN + 1] {
        let (_, mut server, offer) = start(XWingKeypair::generate(), None, None);
        server.on_command(offer, &mut Vec::new()).unwrap();
        let short = command(command::NAME_HELLO, body.slice(..len));
        let step = server.on_command(short, &mut Vec::new());
        assert!(
            matches!(&step, Err(error) if error.to_string().contains("wrong length")),
            "{len}: {step:?}"
        );
    }

    // A client with a key gets the WELCOME of an anonymous one.
    let welcome = pair.welcome();
    let (_, body) = parts(&welcome);
    let anonymous = command(
        command::NAME_WELCOME,
        body.slice(..CIPHERTEXT_LEN + BOX_TAG_LEN),
    );
    let step = pair.client.on_command(anonymous, &mut Vec::new());
    assert!(
        matches!(&step, Err(error) if error.to_string().contains("wrong length")),
        "{step:?}"
    );
}

#[test]
fn a_changed_welcome_fails_on_the_client() {
    for at in [0, CIPHERTEXT_LEN, CIPHERTEXT_LEN + BOX_TAG_LEN] {
        let mut pair = Pair::keyed();
        let welcome = pair.welcome();
        let mut out = Vec::new();
        let step = pair.client.on_command(tampered(&welcome, at), &mut out);
        assert!(is_soft_failure(&step), "octet {at}: {step:?}");
        assert!(out.is_empty());
    }
}

#[test]
fn a_changed_initiate_is_dropped_without_an_error_command() {
    let mut pair = Pair::keyed();
    let initiate = pair.initiate();
    let mut out = Vec::new();
    let step = pair.server.on_command(tampered(&initiate, 0), &mut out);
    assert!(is_soft_failure(&step));
    assert!(out.is_empty());
}

/// An impostor that only knows the client's public key cannot answer.
#[test]
fn a_client_without_the_secret_key_is_not_admitted() {
    let server_key = XWingKeypair::generate();
    let victim = XWingKeypair::generate();
    let impostor = XWingKeypair::with_public(
        victim.public().clone(),
        XWingKeypair::generate().secret().clone(),
    );

    let (mut client, mut server, offer) = start(server_key, Some(impostor), None);
    let hello = negotiate(&mut client, &mut server, offer);
    let (mut out, mut answer) = (Vec::new(), Vec::new());
    server.on_command(hello, &mut answer).unwrap();
    client.on_command(answer.remove(0), &mut out).unwrap();
    let step = server.on_command(out.remove(0), &mut answer);
    assert!(is_soft_failure(&step), "{step:?}");
}

#[test]
fn low_order_table_matches_x25519() {
    let secret = StaticSecret::from([9; 32]);
    for key in LOW_ORDER_KEYS {
        for top_bit in [0, 0x80] {
            let mut key = key;
            key[31] |= top_bit;
            let shared = secret.diffie_hellman(&PublicKey::from(key));
            assert!(!shared.was_contributory(), "{key:02x?}");

            let mut public = *XWingKeypair::generate().public().as_bytes();
            assert!(EncapsulationKey::parse(&public).is_ok());
            public[PUBLIC_KEY_LEN - 32..].copy_from_slice(&key);
            assert_eq!(
                EncapsulationKey::parse(&public).err(),
                Some("low-order X25519 key")
            );
        }
    }
}

#[test]
fn a_low_order_ciphertext_is_rejected() {
    let pair = XWingKeypair::generate();
    let (mut ciphertext, secret) = EncapsulationKey::parse(pair.public().as_bytes())
        .unwrap()
        .encapsulate(&mut kem::os_rng());
    assert_eq!(
        kem::decapsulate(pair.secret(), &ciphertext).unwrap(),
        secret
    );

    ciphertext[CIPHERTEXT_LEN - 32..].fill(0);
    assert!(is_soft_failure(&kem::decapsulate(
        pair.secret(),
        &ciphertext
    )));
}

/// A HELLO whose box opens, but whose transient key is `transient`.
fn hello_with_transient(
    server: &XWingKeypair,
    (offer, select): (&Command, &Command),
    transient: &[u8; PUBLIC_KEY_LEN],
) -> Command {
    let negotiation = schedule::Negotiation {
        prologue: &PROLOGUE,
        offer: parts(offer).1,
        select: parts(select).1,
    };
    let mut schedule =
        schedule::KeySchedule::new(CryptSuite::XWingKey, &negotiation, server.public());
    let (ciphertext, secret) = EncapsulationKey::parse(server.public().as_bytes())
        .unwrap()
        .encapsulate(&mut kem::os_rng());
    schedule.mix_hash(&[HELLO_PREFIX, transient, &ciphertext]);
    schedule.mix_key(&secret);
    let hello_box = schedule.derive(b"HELLO").seal(NONCE_HELLO, &[]);

    let body = [&transient[..], &ciphertext, &hello_box].concat();
    command(command::NAME_HELLO, body)
}

#[test]
fn a_hello_with_an_invalid_transient_key_is_dropped() {
    let server_key = XWingKeypair::generate();
    let valid = *XWingKeypair::generate().public().as_bytes();
    let (mut low_order, mut out_of_range) = (valid, valid);
    low_order[PUBLIC_KEY_LEN - 32..].fill(0);
    out_of_range[..2].fill(0xff);

    for (key, accepted) in [(valid, true), (low_order, false), (out_of_range, false)] {
        let (_, mut server, offer) = start(server_key.clone(), None, None);
        let mut out = Vec::new();
        server.on_command(offer.clone(), &mut out).unwrap();
        let hello = hello_with_transient(&server_key, (&offer, &out.remove(0)), &key);
        let step = server.on_command(hello, &mut out);
        assert_eq!(step.is_ok(), accepted, "{step:?}");
        assert_eq!(out.len(), usize::from(accepted));
    }
}

fn refused_reason(error: &Error) -> Option<&str> {
    match error {
        Error::HandshakeRefused(refusal) => {
            assert_eq!(refusal.mechanism, MechanismName::CRYPT);
            Some(&refusal.reason)
        }
        _ => None,
    }
}

#[test]
fn a_denied_client_gets_a_sealed_error() {
    let denied = XWingKeypair::generate();
    let denied_public = denied.public().clone();
    let authenticator = Authenticator::new(move |peer: &MechanismPeerInfo| {
        assert_eq!(peer.mechanism, MechanismName::CRYPT);
        assert_eq!(peer.crypt_suite, Some(CryptSuite::XWingKey));
        assert_eq!(peer.public_key, [0; 32]);
        peer.xwing_public_key.as_ref() != Some(&denied_public)
    });

    let mut pair = Pair::new(Some(denied), Some(authenticator.clone()));
    let (mut out, step) = pair.answer();
    assert!(matches!(
        step,
        Err(Error::AuthenticationFailed {
            status: AuthenticationStatus::Denied,
            ..
        })
    ));
    let error = out.remove(0);
    let (name, body) = parts(&error);
    assert_eq!(name, command::NAME_ERROR);
    assert_eq!(body.len(), BOX_TAG_LEN + 1 + 3);

    let refusal = pair.client.on_command(error, &mut out).unwrap_err();
    assert_eq!(refused_reason(&refusal), Some("400"));

    let (_, step) = Pair::new(Some(XWingKeypair::generate()), Some(authenticator)).answer();
    assert!(matches!(step, Ok(MechanismStep::Complete { .. })));
}

#[test]
fn an_authenticator_sees_no_key_of_an_anonymous_client() {
    let known_only = Authenticator::new(|peer: &MechanismPeerInfo| peer.xwing_public_key.is_some());
    let (out, step) = Pair::new(None, Some(known_only)).answer();
    assert!(step.is_err());
    assert_eq!(parts(&out[0]).0, command::NAME_ERROR);
}

#[test]
fn a_failure_that_may_pass_sends_no_error() {
    for failure in [
        AuthenticationStatus::TemporaryFailure,
        AuthenticationStatus::InternalError,
    ] {
        let failing = Authenticator::new_with_result(move |_| AuthenticationResult {
            status: failure,
            user_id: None,
            metadata: Vec::new(),
        });
        let (out, step) = Pair::new(None, Some(failing)).answer();
        assert!(matches!(
            step,
            Err(Error::AuthenticationFailed { status, .. }) if status == failure
        ));
        assert!(out.is_empty());
    }
}

#[test]
fn a_deferred_decision_completes_the_handshake() {
    let mut pair = Pair::new(None, Some(Authenticator::new(|_| true)));
    pair.server.auth.as_mut().unwrap().defer = true;
    let (out, step) = pair.answer();
    assert!(matches!(step, Ok(MechanismStep::Continue)));
    assert!(out.is_empty());

    let mut out = Vec::new();
    let allow = AuthenticationResult::allow().with_user_id("alice");
    let step = pair.server.complete_authentication(allow, &mut out);
    let Ok(MechanismStep::Complete { peer_properties }) = step else {
        panic!("server must complete, got {step:?}");
    };
    assert_eq!(
        peer_properties.authentication.user_id.as_deref(),
        Some(&b"alice"[..])
    );
    let step = pair.client.on_command(out.remove(0), &mut out);
    assert!(matches!(step, Ok(MechanismStep::Complete { .. })));
}

#[test]
fn an_incompatible_socket_type_is_refused_before_ready() {
    let mut pair = Pair::keyed();
    pair.server.start(props(SocketType::Pub)).unwrap();
    let (mut out, step) = pair.answer();
    assert!(is_soft_failure(&step));
    assert_eq!(out.len(), 1);

    let refusal = pair.client.on_command(out.remove(0), &mut out).unwrap_err();
    assert_eq!(refused_reason(&refusal), Some("Invalid metadata"));
}

/// An attacker in the path can send a plaintext ERROR at any time. It must
/// not stop the client from trying again.
#[test]
fn a_forged_error_is_no_refusal() {
    let forged = || command(command::NAME_ERROR, &b"\x03400"[..]);

    let mut pair = Pair::keyed();
    let step = pair.client.on_command(forged(), &mut Vec::new());
    assert!(is_soft_failure(&step), "before WELCOME: {step:?}");

    let mut pair = Pair::keyed();
    pair.initiate();
    let step = pair.client.on_command(forged(), &mut Vec::new());
    assert!(is_soft_failure(&step), "before READY: {step:?}");

    // A client must not send one either.
    let mut pair = Pair::keyed();
    let step = pair.server.on_command(forged(), &mut Vec::new());
    assert!(is_soft_failure(&step), "to the server: {step:?}");
}

#[test]
fn an_error_with_a_wrong_reason_length_is_no_refusal() {
    let server = BoxKey::new(&[5; 32]);
    for text in [&b""[..], b"\x04400", b"\x02400"] {
        let body = server.seal(NONCE_ERROR, text);
        assert!(client::open_refusal(&server, &body).is_err(), "{text:?}");
    }
    let body = server.seal(NONCE_ERROR, b"\x00");
    let refusal = client::open_refusal(&server, &body).unwrap();
    assert_eq!(refused_reason(&refusal), Some(""));
}

#[test]
fn the_transform_is_handed_out_once() {
    let mut pair = Pair::keyed();
    assert!(pair.client.build_transform().is_err());
    assert!(pair.server.build_transform().is_err());

    let (mut out, _) = pair.answer();
    pair.client.on_command(out.remove(0), &mut out).unwrap();
    assert!(pair.client.build_transform().is_ok());
    assert!(pair.server.build_transform().is_ok());
    assert!(pair.client.build_transform().is_err());
    assert!(pair.server.build_transform().is_err());
}

/// WELCOME ends the use of the client's permanent and transient secrets,
/// HELLO that of the server's.
#[test]
fn finished_steps_drop_their_secrets() {
    let mut pair = Pair::keyed();
    pair.initiate();
    assert_eq!(
        format!("{:?}", pair.client),
        "CryptClient { state: AwaitingAnswer }"
    );
    assert_eq!(
        format!("{:?}", pair.server),
        "CryptServer { state: AwaitingInitiate, .. }"
    );
}
