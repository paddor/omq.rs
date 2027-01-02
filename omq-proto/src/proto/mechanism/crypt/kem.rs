//! X-Wing (ML-KEM-768 and X25519) as the XWING-KEY suite uses it. Low-order X25519 keys
//! are an error on both sides, as in libsodium.

use rand::CryptoRng;
use rand::rand_core::UnwrapErr;
use rand::rngs::SysRng;
use x_wing::{
    Ciphertext, DecapsulationKeyRejectNonContrib, Decapsulator, Encapsulate, KeyExport,
    TryDecapsulate,
};
use zeroize::Zeroizing;

use super::super::XWingSecretKey;
use crate::error::{Error, Result};

/// X-Wing public key: ML-KEM-768 part(1184), X25519 part(32).
pub(in crate::proto::mechanism) const PUBLIC_KEY_LEN: usize = x_wing::ENCAPSULATION_KEY_SIZE;

pub(super) const CIPHERTEXT_LEN: usize = x_wing::CIPHERTEXT_SIZE;

const X25519_OFFSET: usize = PUBLIC_KEY_LEN - 32;

pub(super) type SharedSecret = Zeroizing<[u8; 32]>;

/// Every encoding of a low-order X25519 key, without the top bit that X25519
/// ignores. They give an all-zero shared secret with any secret key.
#[rustfmt::skip]
pub(super) const LOW_ORDER_KEYS: [[u8; 32]; 7] = [
    // 0
    [0; 32],
    // 1
    filled(0x01, 0, 0),
    // The two u-coordinates of order 8
    [
        0xe0, 0xeb, 0x7a, 0x7c, 0x3b, 0x41, 0xb8, 0xae, 0x16, 0x56, 0xe3, 0xfa, 0xf1, 0x9f, 0xc4, 0x6a,
        0xda, 0x09, 0x8d, 0xeb, 0x9c, 0x32, 0xb1, 0xfd, 0x86, 0x62, 0x05, 0x16, 0x5f, 0x49, 0xb8, 0x00,
    ],
    [
        0x5f, 0x9c, 0x95, 0xbc, 0xa3, 0x50, 0x8c, 0x24, 0xb1, 0xd0, 0xb1, 0x55, 0x9c, 0x83, 0xef, 0x5b,
        0x04, 0x44, 0x5c, 0xc4, 0x58, 0x1c, 0x8e, 0x86, 0xd8, 0x22, 0x4e, 0xdd, 0xd0, 0x9f, 0x11, 0x57,
    ],
    // p - 1, p, p + 1
    filled(0xec, 0xff, 0x7f),
    filled(0xed, 0xff, 0x7f),
    filled(0xee, 0xff, 0x7f),
];

const fn filled(first: u8, middle: u8, last: u8) -> [u8; 32] {
    let mut key = [middle; 32];
    key[0] = first;
    key[31] = last;
    key
}

/// The OS random number generator. It panics when the OS has no entropy, as
/// key generation for CURVE does.
pub(in crate::proto::mechanism) fn os_rng() -> UnwrapErr<SysRng> {
    UnwrapErr(SysRng)
}

/// The public key that belongs to `secret`.
pub(in crate::proto::mechanism) fn public_key(secret: &XWingSecretKey) -> [u8; PUBLIC_KEY_LEN] {
    decapsulation_key(secret)
        .encapsulation_key()
        .to_bytes()
        .into()
}

fn decapsulation_key(secret: &XWingSecretKey) -> DecapsulationKeyRejectNonContrib {
    DecapsulationKeyRejectNonContrib::from(*secret.as_bytes())
}

/// A checked public key, ready to encapsulate to.
pub(in crate::proto::mechanism) struct EncapsulationKey(x_wing::EncapsulationKey);

impl EncapsulationKey {
    /// Check `key`. The error names the invalid part.
    pub(in crate::proto::mechanism) fn parse(
        key: &[u8; PUBLIC_KEY_LEN],
    ) -> std::result::Result<Self, &'static str> {
        let mut x25519 = [0; 32];
        x25519.copy_from_slice(&key[X25519_OFFSET..]);
        x25519[31] &= 0x7f;
        if LOW_ORDER_KEYS.contains(&x25519) {
            return Err("low-order X25519 key");
        }

        x_wing::EncapsulationKey::try_from(&key[..])
            .map(Self)
            .map_err(|_| "ML-KEM-768 key out of range")
    }

    /// A new secret, and the ciphertext that carries it to the key's owner.
    pub(super) fn encapsulate(
        &self,
        rng: &mut impl CryptoRng,
    ) -> ([u8; CIPHERTEXT_LEN], SharedSecret) {
        let (ciphertext, secret) = self.0.encapsulate_with_rng(rng);

        (ciphertext.into(), Zeroizing::new(secret.into()))
    }
}

/// The secret in `ciphertext`. A forged ciphertext mostly gives a random
/// secret, so only a box that opens proves anything about the peer.
pub(super) fn decapsulate(
    secret: &XWingSecretKey,
    ciphertext: &[u8; CIPHERTEXT_LEN],
) -> Result<SharedSecret> {
    decapsulation_key(secret)
        .try_decapsulate(&Ciphertext::from(*ciphertext))
        .map(|secret| Zeroizing::new(secret.into()))
        .map_err(|_| Error::HandshakeFailed("CRYPT ciphertext has a low-order X25519 key".into()))
}
