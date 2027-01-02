//! Post-handshake CURVE MESSAGE encryption and decryption (hot path).

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::ops::Range;

use super::{
    MESSAGE_BOX_OFFSET, MESSAGE_PREFIX, MESSAGE_TAG_OFFSET, NONCE_MESSAGE_C, NONCE_MESSAGE_S, Role,
    next_counter, nonce_short,
};
use crate::error::{Error, Result};
use crate::message::{FrameFlags, MAX_INLINE_PAYLOAD, Payload};

/// Offset of the box in a MESSAGE command body: nonce counter(8), tag(16).
const BODY_BOX_OFFSET: usize = MESSAGE_BOX_OFFSET - MESSAGE_PREFIX.len();

/// Per-direction frame transform: encrypts outgoing application frames as
/// MESSAGE commands, decrypts incoming MESSAGE commands.
pub struct CurveTransform {
    /// Box keyed on (our transient secret, peer transient public).
    salsa: salsabox::BoxKey,
    /// Outgoing MESSAGE nonce counter.
    out_counter: u64,
    /// Nonce counter of the last command the peer sent. Its handshake
    /// nonce at first: nonces increase over the whole connection (RFC 26).
    in_counter: u64,
    /// 16-byte prefix for outgoing MESSAGE nonces.
    out_prefix: [u8; 16],
    /// 16-byte prefix for incoming MESSAGE nonces.
    in_prefix: [u8; 16],
}

impl std::fmt::Debug for CurveTransform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CurveTransform")
            .field("out_counter", &self.out_counter)
            .field("in_counter", &self.in_counter)
            .finish_non_exhaustive()
    }
}

impl CurveTransform {
    /// Transform for `role` under the box key of both transient keys.
    /// `out_counter` and `in_counter` are the last handshake nonces we and
    /// the peer used.
    pub(super) const fn new(
        salsa: salsabox::BoxKey,
        role: Role,
        out_counter: u64,
        in_counter: u64,
    ) -> Self {
        let (out_prefix, in_prefix) = match role {
            Role::Server => (*NONCE_MESSAGE_S, *NONCE_MESSAGE_C),
            Role::Client => (*NONCE_MESSAGE_C, *NONCE_MESSAGE_S),
        };

        Self {
            salsa,
            out_counter,
            in_counter,
            out_prefix,
            in_prefix,
        }
    }

    /// MESSAGE frame payload length for `plaintext_len` bytes of frame data.
    pub(crate) const fn message_frame_len(plaintext_len: usize) -> usize {
        MESSAGE_BOX_OFFSET + 1 + plaintext_len
    }

    /// Reserve the nonce counter of the next outgoing MESSAGE.
    pub(crate) fn next_out_counter(&mut self) -> Result<u64> {
        next_counter(
            &mut self.out_counter,
            "CURVE outbound nonce counter exhausted",
        )
    }

    /// Append one MESSAGE frame payload with nonce `counter` to `out`:
    /// `\x07MESSAGE || nonce(8) || tag(16) || box(flags(1) || plaintext)`.
    /// The flags byte lives *inside* the box per RFC 26 / libzmq and carries
    /// MORE (0x01) and COMMAND (0x02), so a wrapped ZMTP command (e.g.
    /// SUBSCRIBE) is told apart from application data by the peer. The
    /// plaintext is copied once and encrypted in place.
    pub(crate) fn seal_message_into(
        &self,
        counter: u64,
        flags: FrameFlags,
        plaintext: &[u8],
        out: &mut BytesMut,
    ) {
        let start = out.len();
        out.reserve(Self::message_frame_len(plaintext.len()));
        out.put_slice(MESSAGE_PREFIX);
        out.put_slice(&counter.to_be_bytes());
        out.put_bytes(0, 16); // placeholder for tag
        out.put_u8(u8::from(flags.more) | (u8::from(flags.command) << 1));
        out.extend_from_slice(plaintext);

        let nonce = nonce_short(&self.out_prefix, counter);
        let tag = self
            .salsa
            .encrypt_detached(&nonce, &mut out[start + MESSAGE_BOX_OFFSET..]);
        out[start + MESSAGE_TAG_OFFSET..start + MESSAGE_BOX_OFFSET].copy_from_slice(&tag);
    }

    /// Encrypt a single frame into a new MESSAGE frame payload. See
    /// [`Self::seal_message_into`] for the layout.
    pub(crate) fn encrypt_message_frame(
        &mut self,
        flags: FrameFlags,
        plaintext: &[u8],
    ) -> Result<Bytes> {
        let counter = self.next_out_counter()?;
        let mut out = BytesMut::with_capacity(Self::message_frame_len(plaintext.len()));
        self.seal_message_into(counter, flags, plaintext, &mut out);

        Ok(out.freeze())
    }

    /// Decrypt a MESSAGE command body (post-`\x07MESSAGE` prefix). Returns
    /// `(more, command, plaintext)`. Body layout: `nonce(8) || box(flags(1) || data)`.
    /// The inner flags byte carries libzmq's msg flags — MORE (0x01) and COMMAND
    /// (0x02) — so a CURVE-wrapped ZMTP command (e.g. SUBSCRIBE) can be told apart
    /// from application data. Small plaintexts decrypt on the stack into an
    /// inline payload.
    pub(crate) fn decrypt_message(&mut self, body: &[u8]) -> Result<(bool, bool, Payload)> {
        let (counter, nonce, tag) = self.open_body(body)?;
        let (flags, plaintext) = open_payload(&body[BODY_BOX_OFFSET..], |buf| {
            self.salsa
                .decrypt_detached(&nonce, buf, &tag)
                .map_err(decrypt_failed)
        })?;

        self.in_counter = counter;
        let (more, command) = inner_flags(flags);
        Ok((more, command, plaintext))
    }

    /// Decrypt a MESSAGE command body (post-`\x07MESSAGE` prefix) in place,
    /// as [`Self::decrypt_message`] does into a new buffer. Returns
    /// `(more, command, plaintext)`, where `plaintext` is the range of the
    /// frame data in `body`.
    pub(crate) fn decrypt_message_in_place(
        &mut self,
        body: &mut [u8],
    ) -> Result<(bool, bool, Range<usize>)> {
        let (counter, nonce, tag) = self.open_body(body)?;
        self.salsa
            .decrypt_detached(&nonce, &mut body[BODY_BOX_OFFSET..], &tag)
            .map_err(decrypt_failed)?;

        self.in_counter = counter;
        let (more, command) = inner_flags(body[BODY_BOX_OFFSET]);
        Ok((more, command, BODY_BOX_OFFSET + 1..body.len()))
    }

    /// Nonce counter, nonce, and tag of a MESSAGE command body, once its
    /// length and increasing counter check out.
    fn open_body(&self, body: &[u8]) -> Result<(u64, [u8; 24], [u8; 16])> {
        if body.len() < BODY_BOX_OFFSET + 1 {
            return Err(Error::Protocol("MESSAGE command too short".into()));
        }

        let counter = u64::from_be_bytes(body[..8].try_into().unwrap());
        if counter <= self.in_counter {
            return Err(Error::Protocol(
                "CURVE MESSAGE nonce counter not monotonically increasing".into(),
            ));
        }

        // NaCl wire layout: nonce(8) || tag(16) || ciphertext.
        let nonce = nonce_short(&self.in_prefix, counter);
        let tag = body[8..BODY_BOX_OFFSET].try_into().unwrap();

        Ok((counter, nonce, tag))
    }
}

/// Decrypt a copy of `ciphertext`, which holds at least the flags byte, with
/// `decrypt`. Returns the flags byte and the frame data. Small ones decrypt on
/// the stack into an inline payload.
#[inline]
pub(in super::super) fn open_payload(
    ciphertext: &[u8],
    decrypt: impl FnOnce(&mut [u8]) -> Result<()>,
) -> Result<(u8, Payload)> {
    const INLINE_BOX: usize = 1 + MAX_INLINE_PAYLOAD;

    if ciphertext.len() <= INLINE_BOX {
        let mut stack = [0u8; INLINE_BOX];
        let buf = &mut stack[..ciphertext.len()];
        buf.copy_from_slice(ciphertext);
        decrypt(buf)?;

        return Ok((buf[0], Payload::from_slice(&buf[1..])));
    }

    let mut buf = BytesMut::from(ciphertext);
    decrypt(&mut buf)?;
    let flags = buf[0];
    buf.advance(1);

    Ok((flags, Payload::from_bytes(buf.freeze())))
}

/// MORE and COMMAND bits of a decrypted MESSAGE's inner flags byte.
const fn inner_flags(flags: u8) -> (bool, bool) {
    (flags & 0x01 != 0, flags & 0x02 != 0)
}

fn decrypt_failed<E>(_: E) -> Error {
    Error::Protocol("CURVE decrypt failed".into())
}
