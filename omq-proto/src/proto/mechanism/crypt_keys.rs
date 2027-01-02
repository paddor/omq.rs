//! X-Wing keys of the CRYPT suite XWING-KEY: long-term keys + Z85 helpers.

use std::sync::Arc;

use rand::CryptoRng;
use subtle::ConstantTimeEq;
use zeroize::ZeroizeOnDrop;

use super::crypt::kem::{self, EncapsulationKey};
use crate::error::{Error, Result};
use crate::proto::z85;

/// Z85 characters of a public key that `Debug` shows.
const DEBUG_PREFIX: usize = 20;

/// 1216-byte X-Wing public key. Always a valid key; clones share its storage.
#[derive(Clone, PartialEq, Eq)]
pub struct XWingPublicKey(Arc<[u8; Self::LEN]>);

/// 32-byte X-Wing secret key. Zeroed on drop.
///
/// It looks like a [`CurveSecretKey`](super::CurveSecretKey), but one key
/// must never serve both mechanisms.
#[derive(Clone, ZeroizeOnDrop)]
pub struct XWingSecretKey([u8; 32]);

/// A long-term X-Wing keypair.
#[derive(Clone)]
pub struct XWingKeypair {
    public: XWingPublicKey,
    secret: XWingSecretKey,
}

impl XWingPublicKey {
    /// Length of the raw key in bytes.
    pub const LEN: usize = kem::PUBLIC_KEY_LEN;

    /// Check and copy a raw key.
    ///
    /// # Errors
    /// Rejects a wrong length, an ML-KEM-768 part out of range, and a
    /// low-order X25519 part.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let key = <&[u8; Self::LEN]>::try_from(bytes).map_err(|_| {
            Error::Protocol(format!(
                "X-Wing public key must be {} bytes, got {}",
                Self::LEN,
                bytes.len()
            ))
        })?;
        EncapsulationKey::parse(key)
            .map_err(|problem| Error::Protocol(format!("invalid X-Wing public key: {problem}")))?;

        Ok(Self::from_valid(key))
    }

    /// A key that [`EncapsulationKey::parse`] accepted.
    pub(super) fn from_valid(key: &[u8; Self::LEN]) -> Self {
        Self(Arc::new(*key))
    }

    /// Borrow the raw key.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; Self::LEN] {
        &self.0
    }

    /// Decode from a 1520-char Z85 string.
    ///
    /// # Errors
    /// Rejects invalid Z85 and the keys that [`Self::from_bytes`] rejects.
    pub fn from_z85(s: &str) -> Result<Self> {
        Self::from_bytes(&z85::decode(s)?)
    }

    /// Encode to a 1520-char Z85 string.
    #[must_use]
    pub fn to_z85(&self) -> String {
        z85::encode(&self.0[..]).expect("1216 bytes is a multiple of 4")
    }
}

impl std::fmt::Debug for XWingPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "XWingPublicKey({}...)", &self.to_z85()[..DEBUG_PREFIX])
    }
}

impl XWingSecretKey {
    /// Construct a key from its raw 32-byte representation.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the raw 32-byte key representation.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Decode from a 40-char Z85 string.
    ///
    /// # Errors
    /// Rejects invalid Z85 and a key that is not 32 bytes long.
    pub fn from_z85(s: &str) -> Result<Self> {
        let raw = zeroize::Zeroizing::new(z85::decode(s)?);
        <[u8; 32]>::try_from(raw.as_slice()).map(Self).map_err(|_| {
            Error::Protocol(format!(
                "X-Wing secret key must decode to 32 bytes, got {}",
                raw.len()
            ))
        })
    }

    /// Encode to a 40-char Z85 string. Use only when persisting keys.
    #[must_use]
    pub fn to_z85(&self) -> String {
        z85::encode(&self.0).expect("32 bytes is a multiple of 4")
    }
}

impl std::fmt::Debug for XWingSecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("XWingSecretKey(<redacted>)")
    }
}

impl PartialEq for XWingSecretKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.ct_eq(&other.0).into()
    }
}

impl Eq for XWingSecretKey {}

impl XWingKeypair {
    /// Generate a fresh long-term keypair using the OS RNG.
    #[must_use]
    pub fn generate() -> Self {
        Self::generate_from(&mut kem::os_rng())
    }

    pub(super) fn generate_from(rng: &mut impl CryptoRng) -> Self {
        let mut secret = XWingSecretKey([0; 32]);
        rng.fill_bytes(&mut secret.0);

        Self::from_secret(secret)
    }

    /// The keypair of a stored secret key.
    #[must_use]
    pub fn from_secret(secret: XWingSecretKey) -> Self {
        Self {
            public: XWingPublicKey::from_valid(&kem::public_key(&secret)),
            secret,
        }
    }

    /// A pair that does not belong together, as an impostor has.
    #[cfg(test)]
    pub(super) const fn with_public(public: XWingPublicKey, secret: XWingSecretKey) -> Self {
        Self { public, secret }
    }

    /// The public key, shared with peers.
    #[must_use]
    pub const fn public(&self) -> &XWingPublicKey {
        &self.public
    }

    /// The secret key.
    #[must_use]
    pub const fn secret(&self) -> &XWingSecretKey {
        &self.secret
    }
}

impl std::fmt::Debug for XWingKeypair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XWingKeypair")
            .field("public", &self.public)
            .field("secret", &"<redacted>")
            .finish()
    }
}

#[cfg(test)]
mod tests;
