//! Server-side cookie key for CURVE (RFC 26).
//!
//! The cookie seals `(C', s')` with XSalsa20-Poly1305. Each server
//! connection gets its own key so a cookie issued on one TCP connection
//! cannot be replayed on another. The key expires after a short
//! lifetime and is consumed when INITIATE is processed.

use std::time::{Duration, Instant};

use rand::Rng;
use salsabox::SecretBox;
use zeroize::Zeroizing;

use super::nonce_long;
use crate::error::{Error, Result};

const NONCE_COOKIE_PREFIX: &[u8; 8] = b"COOKIE--";
pub(crate) const DEFAULT_COOKIE_LIFETIME: Duration = Duration::from_mins(1);

/// Cookie length: nonce suffix(16), tag(16), ciphertext(64).
pub(super) const COOKIE_LEN: usize = 96;

/// Cookie offset of the ciphertext, after nonce suffix and tag.
const COOKIE_BOX_OFFSET: usize = 32;

#[derive(Debug)]
pub(super) struct CurveCookieKey {
    key: SecretBox,
    created_at: Instant,
    lifetime: Duration,
}

impl CurveCookieKey {
    pub(super) fn with_lifetime(lifetime: Duration) -> Self {
        let mut k = Zeroizing::new([0u8; 32]);
        rand::rng().fill_bytes(k.as_mut());
        Self {
            key: SecretBox::from_key(&k),
            created_at: Instant::now(),
            lifetime,
        }
    }

    /// Seal `C'(32) || s'(32)` under the key.
    pub(super) fn encrypt_cookie(&self, cp: &[u8; 32], sn_secret: &[u8; 32]) -> [u8; COOKIE_LEN] {
        let mut suffix = [0u8; 16];
        rand::rng().fill_bytes(&mut suffix);
        let nonce = nonce_long(NONCE_COOKIE_PREFIX, &suffix);

        let mut out = [0u8; COOKIE_LEN];
        out[..16].copy_from_slice(&suffix);
        out[COOKIE_BOX_OFFSET..64].copy_from_slice(cp);
        out[64..].copy_from_slice(sn_secret);

        let tag = self
            .key
            .encrypt_detached(&nonce, &mut out[COOKIE_BOX_OFFSET..]);
        out[16..COOKIE_BOX_OFFSET].copy_from_slice(&tag);

        out
    }

    /// Open a cookie. Returns `(C', s')` on success.
    pub(super) fn decrypt_cookie(
        &self,
        cookie: &[u8; COOKIE_LEN],
    ) -> Result<([u8; 32], Zeroizing<[u8; 32]>)> {
        if self.created_at.elapsed() >= self.lifetime {
            return Err(Error::HandshakeFailed("CURVE cookie expired".into()));
        }

        let invalid = || Error::HandshakeFailed("CURVE cookie invalid".into());
        let (suffix, rest) = cookie.split_first_chunk::<16>().ok_or_else(invalid)?;
        let (tag, sealed) = rest.split_first_chunk::<16>().ok_or_else(invalid)?;
        let nonce = nonce_long(NONCE_COOKIE_PREFIX, suffix);

        let mut plaintext = Zeroizing::new([0u8; COOKIE_LEN - COOKIE_BOX_OFFSET]);
        plaintext.copy_from_slice(sealed);
        self.key
            .decrypt_detached(&nonce, &mut *plaintext, tag)
            .map_err(|_| invalid())?;

        let mut cp = [0u8; 32];
        let mut sn_secret = Zeroizing::new([0u8; 32]);
        cp.copy_from_slice(&plaintext[..32]);
        sn_secret.copy_from_slice(&plaintext[32..]);

        Ok((cp, sn_secret))
    }

    #[cfg(test)]
    pub(super) fn expire_now(&mut self) {
        self.lifetime = Duration::ZERO;
    }
}

#[cfg(test)]
mod tests;
