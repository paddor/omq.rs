//! Transcript hash and key derivation.

use bytes::Bytes;
use hkdf::Hkdf;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::super::XWingPublicKey;
use super::kem::SharedSecret;
use super::{BoxKey, CryptSuite, Prologue, SessionKeys};

const OFFER_PREFIX: &[u8] = b"\x05OFFER";
const SELECT_PREFIX: &[u8] = b"\x06SELECT";

/// What the peers sent before the handshake of the suite.
pub(super) struct Negotiation<'a> {
    pub(super) prologue: &'a Prologue,
    /// Body of the OFFER command, as it went over the wire.
    pub(super) offer: &'a Bytes,
    /// Body of the SELECT command, as it went over the wire.
    pub(super) select: &'a Bytes,
}

/// The running transcript hash H and chaining key CK of one handshake.
pub(super) struct KeySchedule {
    hash: [u8; 32],
    chaining_key: Zeroizing<[u8; 32]>,
}

impl KeySchedule {
    pub(super) fn new(
        suite: CryptSuite,
        negotiation: &Negotiation<'_>,
        server_public: &XWingPublicKey,
    ) -> Self {
        let mut schedule = Self {
            hash: Sha256::new_with_prefix(b"CRYPT ")
                .chain_update(suite.name())
                .finalize()
                .into(),
            chaining_key: Zeroizing::new([0; 32]),
        };
        schedule.mix_hash(&[negotiation.prologue]);
        schedule.mix_hash(&[OFFER_PREFIX, negotiation.offer]);
        schedule.mix_hash(&[SELECT_PREFIX, negotiation.select]);

        schedule.chaining_key = Zeroizing::new(schedule.hash);
        schedule.mix_hash(&[server_public.as_bytes()]);

        schedule
    }

    /// Hash the concatenation of `parts` into the transcript.
    pub(super) fn mix_hash(&mut self, parts: &[&[u8]]) {
        let mut hasher = Sha256::new_with_prefix(self.hash);
        for part in parts {
            hasher.update(part);
        }

        self.hash = hasher.finalize().into();
    }

    /// Mix a shared secret into the chaining key, which itself only keys
    /// `expand`, each time with another label.
    pub(super) fn mix_key(&mut self, secret: &SharedSecret) {
        let salt = self.expand(&[b"CHAIN"]);
        let (key, _) = Hkdf::<Sha256>::extract(Some(&salt[..]), &secret[..]);
        self.chaining_key = Zeroizing::new(key.into());
    }

    /// HKDF-Expand with the chaining key and the concatenation of `info`.
    fn expand(&self, info: &[&[u8]]) -> Zeroizing<[u8; 32]> {
        let mut key = Zeroizing::new([0; 32]);
        Hkdf::<Sha256>::from_prk(&self.chaining_key[..])
            .expect("a chaining key is as long as the hash")
            .expand_multi_info(info, &mut key[..])
            .expect("32 bytes is a valid HKDF output length");

        key
    }

    pub(super) fn derive(&self, label: &[u8]) -> BoxKey {
        BoxKey::new(&self.expand(&[label, &self.hash]))
    }

    /// The session keys, once every secret is mixed in.
    pub(super) fn finish(self) -> SessionKeys {
        SessionKeys {
            client: self.derive(b"CLIENT"),
            server: self.derive(b"SERVER"),
        }
    }
}
