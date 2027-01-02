//! Encryption and decryption of MESSAGE commands after the handshake.

use std::ops::Range;

use bytes::{Bytes, BytesMut};
use smallvec::SmallVec;

#[cfg(feature = "crypt")]
use super::CryptTransform;
use super::CurveTransform;
use crate::error::Result;
use crate::message::{FrameFlags, Message, Payload};

/// Per-connection frame transform installed after a security
/// mechanism's handshake completes. CURVE and CRYPT wrap each part, and
/// each later command, as a `MESSAGE` command whose box holds the real
/// MORE and COMMAND flags - see Connection's send/recv dispatch.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "created once per connection, inline avoids per-frame indirection"
)]
pub enum FrameTransform {
    /// Authenticated CURVE encryption and decryption state.
    Curve(CurveTransform),
    /// Authenticated CRYPT encryption and decryption state.
    #[cfg(feature = "crypt")]
    Crypt(CryptTransform),
}

impl FrameTransform {
    /// Encrypt all parts of a message, returning `(flags, encrypted_payload)`
    /// pairs ready for [`crate::proto::Connection::emit_encrypted_frames`]. Advances the
    /// internal counter. The caller must hold `&mut self` exclusively.
    pub fn encrypt_message(&mut self, msg: &Message) -> Result<SmallVec<[(FrameFlags, Bytes); 4]>> {
        let parts = msg.parts_payload();
        let n = parts.len();
        let mut out = SmallVec::with_capacity(n);

        for (i, part) in parts.iter().enumerate() {
            let flags = if i + 1 < n {
                FrameFlags::MORE
            } else {
                FrameFlags::LAST
            };
            let wire = self.encrypt_message_frame(flags, part.as_slice())?;
            out.push((self.outer_flags(flags), wire));
        }

        Ok(out)
    }

    /// Flags for the header of the ZMTP frame that carries a MESSAGE with
    /// `flags` in its box. CRYPT always sends a message frame without MORE
    /// (draft RFC 56).
    pub(crate) const fn outer_flags(&self, flags: FrameFlags) -> FrameFlags {
        match self {
            Self::Curve(_) => flags,
            #[cfg(feature = "crypt")]
            Self::Crypt(_) => FrameFlags::LAST,
        }
    }

    /// MESSAGE frame payload length for `plaintext_len` bytes of frame data.
    pub(crate) const fn message_frame_len(&self, plaintext_len: usize) -> usize {
        match self {
            Self::Curve(_) => CurveTransform::message_frame_len(plaintext_len),
            #[cfg(feature = "crypt")]
            Self::Crypt(_) => CryptTransform::message_frame_len(plaintext_len),
        }
    }

    /// Reserve the nonce counter of the next outgoing MESSAGE.
    pub(crate) fn next_out_counter(&mut self) -> Result<u64> {
        match self {
            Self::Curve(tx) => tx.next_out_counter(),
            #[cfg(feature = "crypt")]
            Self::Crypt(tx) => tx.next_number(),
        }
    }

    /// Append one MESSAGE frame payload with nonce `counter` to `out`. The
    /// plaintext is copied once and encrypted in place.
    pub(crate) fn seal_message_into(
        &self,
        counter: u64,
        flags: FrameFlags,
        plaintext: &[u8],
        out: &mut BytesMut,
    ) {
        match self {
            Self::Curve(tx) => tx.seal_message_into(counter, flags, plaintext, out),
            #[cfg(feature = "crypt")]
            Self::Crypt(tx) => tx.seal_message_into(counter, flags, plaintext, out),
        }
    }

    /// Encrypt a single frame into a new MESSAGE frame payload.
    pub(crate) fn encrypt_message_frame(
        &mut self,
        flags: FrameFlags,
        plaintext: &[u8],
    ) -> Result<Bytes> {
        match self {
            Self::Curve(tx) => tx.encrypt_message_frame(flags, plaintext),
            #[cfg(feature = "crypt")]
            Self::Crypt(tx) => tx.encrypt_message_frame(flags, plaintext),
        }
    }

    /// Decrypt a MESSAGE command body (post-`\x07MESSAGE` prefix). Returns
    /// `(more, command, plaintext)`.
    pub(crate) fn decrypt_message(&mut self, body: &[u8]) -> Result<(bool, bool, Payload)> {
        match self {
            Self::Curve(tx) => tx.decrypt_message(body),
            #[cfg(feature = "crypt")]
            Self::Crypt(tx) => tx.decrypt_message(body),
        }
    }

    /// Decrypt a MESSAGE command body in place, as [`Self::decrypt_message`]
    /// does into a new buffer. Returns `(more, command, plaintext)`, where
    /// `plaintext` is the range of the frame data in `body`.
    pub(crate) fn decrypt_message_in_place(
        &mut self,
        body: &mut [u8],
    ) -> Result<(bool, bool, Range<usize>)> {
        match self {
            Self::Curve(tx) => tx.decrypt_message_in_place(body),
            #[cfg(feature = "crypt")]
            Self::Crypt(tx) => tx.decrypt_message_in_place(body),
        }
    }
}
