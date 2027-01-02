//! CRYPT mechanism (draft RFC 56, experimental).
//!
//! OFFER and SELECT choose a suite. The handshake of that suite gives each
//! direction its own session key. INITIATE, READY or ERROR, and MESSAGE are
//! boxes under these keys, numbered from 0 and without the number on the wire.
//!
//! The one suite is XWING-KEY: HELLO and WELCOME carry X-Wing ciphertexts,
//! and client keys are optional. Both sides hash the greetings and every
//! command before INITIATE into the session keys, so a changed byte fails
//! the next box.
//!
//! As in CURVE, the state-enum variants hold the secrets, so each one is
//! wiped once the handshake no longer needs it.

use bytes::{Bytes, BytesMut};

use super::curve::{BOX_TAG_LEN, nonce_short};
use super::{MechanismName, XWingPublicKey};
use crate::error::{Error, Result};
use crate::proto::command::{self, Command, PeerProperties};
use crate::proto::greeting::{GREETING_LEN, SIGNATURE};

mod client;
pub(super) mod kem;
mod negotiation;
mod schedule;
mod server;
mod transform;

pub(crate) use client::CryptClient;
pub use negotiation::CryptSuite;
pub(crate) use server::CryptServer;
pub(crate) use transform::CryptTransform;

/// One greeting without its signature.
const GREETING_PART: usize = GREETING_LEN - SIGNATURE.len();

/// The client's greeting, then the server's, each without its signature.
pub(crate) type Prologue = [u8; 2 * GREETING_PART];

/// Largest handshake command body that we process, as the RFC suggests.
const MAX_COMMAND: usize = 65536;

const HELLO_PREFIX: &[u8; 6] = b"\x05HELLO";
const WELCOME_PREFIX: &[u8; 8] = b"\x07WELCOME";

const NONCE_HELLO: &[u8; 16] = &nonce_prefix(b"HELLO");
const NONCE_WELCOME: &[u8; 16] = &nonce_prefix(b"WELCOME");
const NONCE_INITIATE: &[u8; 16] = &nonce_prefix(b"INITIATE");
const NONCE_READY: &[u8; 16] = &nonce_prefix(b"READY");
const NONCE_ERROR: &[u8; 16] = &nonce_prefix(b"ERROR");
const NONCE_MESSAGE: &[u8; 16] = &nonce_prefix(b"MESSAGE");

/// Number of every handshake box: each is the first one under its key. The
/// first MESSAGE of each side follows with number 1.
const HANDSHAKE_NUMBER: u64 = 0;

/// The name of a command, padded with zeros.
const fn nonce_prefix(name: &[u8]) -> [u8; 16] {
    let mut prefix = [0; 16];
    let mut at = 0;
    while at < name.len() {
        prefix[at] = name[at];
        at += 1;
    }

    prefix
}

/// The prologue of a connection whose server is us (`as_server`) or the peer.
pub(crate) fn prologue(
    ours: &[u8; GREETING_LEN],
    theirs: &[u8; GREETING_LEN],
    as_server: bool,
) -> Prologue {
    let (client, server) = if as_server {
        (theirs, ours)
    } else {
        (ours, theirs)
    };

    let mut out = [0; 2 * GREETING_PART];
    out[..GREETING_PART].copy_from_slice(&client[SIGNATURE.len()..]);
    out[GREETING_PART..].copy_from_slice(&server[SIGNATURE.len()..]);
    out
}

/// XSalsa20-Poly1305 under a key that a single peer seals with. A box is
/// `tag(16) || ciphertext`.
struct BoxKey(salsabox::SecretBox);

impl BoxKey {
    fn new(key: &[u8; 32]) -> Self {
        Self(salsabox::SecretBox::from_key(key))
    }

    /// Seal the first box under this key. `prefix` is the padded name of the
    /// command that holds it.
    fn seal(&self, prefix: &[u8; 16], text: &[u8]) -> Vec<u8> {
        let mut out = vec![0; BOX_TAG_LEN + text.len()];
        let (tag, body) = out.split_at_mut(BOX_TAG_LEN);
        body.copy_from_slice(text);
        let nonce = nonce_short(prefix, HANDSHAKE_NUMBER);
        tag.copy_from_slice(&self.0.encrypt_detached(&nonce, body));

        out
    }

    /// Open the first box under this key, which `command` holds.
    fn open(&self, prefix: &[u8; 16], command: &str, boxed: &[u8]) -> Result<Vec<u8>> {
        let (tag, body) = boxed
            .split_first_chunk::<BOX_TAG_LEN>()
            .ok_or_else(|| failed(format!("{command} is too short")))?;
        let mut text = body.to_vec();
        self.0
            .decrypt_detached(&nonce_short(prefix, HANDSHAKE_NUMBER), &mut text, tag)
            .map_err(|_| failed(format!("{command} decrypt failed")))?;

        Ok(text)
    }
}

/// What survives the handshake.
struct SessionKeys {
    /// Seals what the client sends.
    client: BoxKey,
    /// Seals what the server sends.
    server: BoxKey,
}

fn failed(problem: impl std::fmt::Display) -> Error {
    Error::HandshakeFailed(format!("CRYPT {problem}"))
}

fn command(name: &'static [u8], body: impl Into<Bytes>) -> Command {
    Command::Unknown {
        name: Bytes::from_static(name),
        body: body.into(),
    }
}

/// Name and body of a handshake command.
fn split_command(cmd: Command) -> Result<(Bytes, Bytes)> {
    match cmd {
        Command::Unknown { name, body } if body.len() <= MAX_COMMAND => Ok((name, body)),
        Command::Unknown { body, .. } => Err(failed(format!(
            "handshake command is too large: {} octets",
            body.len()
        ))),
        other => Err(failed(format!("got unexpected command {:?}", other.kind()))),
    }
}

fn unexpected(name: &[u8], state: &dyn std::fmt::Debug) -> Error {
    failed(format!(
        "state {state:?} cannot consume command {:?}",
        std::str::from_utf8(name).unwrap_or("<binary>")
    ))
}

/// The properties in `metadata`. No two may have the same name.
fn split_metadata(mut metadata: Bytes) -> Result<Vec<(Bytes, Bytes)>> {
    let mut properties: Vec<(Bytes, Bytes)> = Vec::new();
    while !metadata.is_empty() {
        let (name, value) = command::split_property(&mut metadata)?;
        if properties
            .iter()
            .any(|(other, _)| other.eq_ignore_ascii_case(&name))
        {
            return Err(failed("metadata has two properties with the same name"));
        }

        properties.push((name, value));
    }

    Ok(properties)
}

/// The properties of the peer in the opened box of INITIATE or READY.
fn peer_properties(
    metadata: Vec<u8>,
    public_key: Option<XWingPublicKey>,
) -> Result<PeerProperties> {
    let mut properties = command::decode_properties(&metadata)?;
    // Decoding has limited their number.
    split_metadata(metadata.into())?;

    let authentication = std::sync::Arc::make_mut(&mut properties.authentication);
    authentication.mechanism = Some(MechanismName::CRYPT);
    authentication.crypt_suite = Some(CryptSuite::XWingKey);
    authentication.public_key = public_key.map(crate::PeerPublicKey::XWing);

    Ok(properties)
}

/// Error for a mechanism that started on a transport without greetings.
fn no_prologue() -> Error {
    failed("needs the ZMTP greetings of both peers")
}

/// Error for a transform requested before the handshake completed, or twice.
fn transform_unavailable() -> Error {
    failed("transform requested before handshake complete")
}

#[cfg(test)]
mod tests;
