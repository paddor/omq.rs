//! Post-handshake CRYPT MESSAGE encryption and decryption (hot path).

use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};

use super::super::curve::{MESSAGE_PREFIX, next_counter, open_payload};
use super::{BOX_TAG_LEN, HANDSHAKE_NUMBER, NONCE_MESSAGE, SessionKeys, nonce_short};
use crate::error::{Error, Result};
use crate::message::{FrameFlags, Payload};

/// MESSAGE payload offset of the encrypted part, after prefix and tag.
const TEXT_OFFSET: usize = MESSAGE_PREFIX.len() + BOX_TAG_LEN;

const MORE: u8 = 1;
const COMMAND: u8 = 2;

/// Per-direction frame transform: encrypts outgoing application frames as
/// MESSAGE commands, decrypts incoming MESSAGE commands. The commands do not
/// carry their numbers: the transport keeps their order, so a box that was
/// replayed, moved, or dropped makes the next one fail.
pub struct CryptTransform {
    ours: salsabox::SecretBox,
    theirs: salsabox::SecretBox,
    /// Number of the last box that we sealed.
    sealed: u64,
    /// Number of the last box of the peer that opened.
    opened: u64,
}

impl std::fmt::Debug for CryptTransform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CryptTransform")
            .field("sealed", &self.sealed)
            .field("opened", &self.opened)
            .finish_non_exhaustive()
    }
}

impl CryptTransform {
    pub(super) fn of_client(keys: SessionKeys) -> Self {
        Self::new(keys.client.0, keys.server.0)
    }

    pub(super) fn of_server(keys: SessionKeys) -> Self {
        Self::new(keys.server.0, keys.client.0)
    }

    const fn new(ours: salsabox::SecretBox, theirs: salsabox::SecretBox) -> Self {
        Self {
            ours,
            theirs,
            sealed: HANDSHAKE_NUMBER,
            opened: HANDSHAKE_NUMBER,
        }
    }

    /// MESSAGE frame payload length for `plaintext_len` bytes of frame data.
    pub(crate) const fn message_frame_len(plaintext_len: usize) -> usize {
        TEXT_OFFSET + 1 + plaintext_len
    }

    /// Reserve the number of the next outgoing box.
    pub(crate) fn next_number(&mut self) -> Result<u64> {
        next_counter(&mut self.sealed, "CRYPT outbound box numbers exhausted")
    }

    /// Append one MESSAGE frame payload with box `number` to `out`:
    /// `\x07MESSAGE || tag(16) || box(flags(1) || plaintext)`. The plaintext
    /// is copied once and encrypted in place.
    pub(crate) fn seal_message_into(
        &self,
        number: u64,
        flags: FrameFlags,
        plaintext: &[u8],
        out: &mut BytesMut,
    ) {
        let start = out.len();
        out.reserve(Self::message_frame_len(plaintext.len()));
        out.put_slice(MESSAGE_PREFIX);
        out.put_bytes(0, BOX_TAG_LEN); // placeholder for tag
        out.put_u8(if flags.more { MORE } else { 0 } | if flags.command { COMMAND } else { 0 });
        out.extend_from_slice(plaintext);

        let (head, text) = out[start..].split_at_mut(TEXT_OFFSET);
        let nonce = nonce_short(NONCE_MESSAGE, number);
        head[MESSAGE_PREFIX.len()..].copy_from_slice(&self.ours.encrypt_detached(&nonce, text));
    }

    /// Encrypt a single frame into a new MESSAGE frame payload. See
    /// [`Self::seal_message_into`] for the layout.
    pub(crate) fn encrypt_message_frame(
        &mut self,
        flags: FrameFlags,
        plaintext: &[u8],
    ) -> Result<Bytes> {
        let number = self.next_number()?;
        let mut out = BytesMut::with_capacity(Self::message_frame_len(plaintext.len()));
        self.seal_message_into(number, flags, plaintext, &mut out);

        Ok(out.freeze())
    }

    /// Decrypt a MESSAGE command body (post-`\x07MESSAGE` prefix). Returns
    /// `(more, command, plaintext)`.
    pub(crate) fn decrypt_message(&mut self, body: &[u8]) -> Result<(bool, bool, Payload)> {
        let (tag, text) = split_body(body)?;
        let (number, nonce) = self.next_opened()?;
        let (flags, plaintext) = open_payload(text, |text| {
            self.theirs
                .decrypt_detached(&nonce, text, tag)
                .map_err(decrypt_failed)
        })?;

        self.opened = number;
        let (more, command) = payload_flags(flags)?;
        Ok((more, command, plaintext))
    }

    /// Decrypt a MESSAGE command body (post-`\x07MESSAGE` prefix) in place.
    /// Returns `(more, command, plaintext)`, where `plaintext` is the range
    /// of the frame data in `body`.
    pub(crate) fn decrypt_message_in_place(
        &mut self,
        body: &mut [u8],
    ) -> Result<(bool, bool, Range<usize>)> {
        let (tag, _) = split_body(body)?;
        let tag = *tag;
        let (number, nonce) = self.next_opened()?;
        self.theirs
            .decrypt_detached(&nonce, &mut body[BOX_TAG_LEN..], &tag)
            .map_err(decrypt_failed)?;

        self.opened = number;
        let (more, command) = payload_flags(body[BOX_TAG_LEN])?;
        Ok((more, command, BOX_TAG_LEN + 1..body.len()))
    }

    /// Act as if `number` was the last box of both sides.
    #[cfg(test)]
    pub(super) const fn skip_to(&mut self, number: u64) {
        self.sealed = number;
        self.opened = number;
    }

    /// Number and nonce of the next box of the peer.
    fn next_opened(&self) -> Result<(u64, [u8; 24])> {
        let mut number = self.opened;
        next_counter(&mut number, "CRYPT inbound box numbers exhausted")?;

        Ok((number, nonce_short(NONCE_MESSAGE, number)))
    }
}

/// The tag and the encrypted part, which holds at least the flags byte.
fn split_body(body: &[u8]) -> Result<(&[u8; BOX_TAG_LEN], &[u8])> {
    body.split_first_chunk()
        .filter(|(_, text)| !text.is_empty())
        .ok_or_else(|| Error::Protocol("MESSAGE command too short".into()))
}

/// The MORE and COMMAND bits. A command is never part of a longer message.
fn payload_flags(flags: u8) -> Result<(bool, bool)> {
    let (more, command) = (flags & MORE != 0, flags & COMMAND != 0);
    if more && command {
        return Err(Error::Protocol(
            "CRYPT MESSAGE has both MORE and COMMAND".into(),
        ));
    }

    Ok((more, command))
}

fn decrypt_failed<E>(_: E) -> Error {
    Error::Protocol("CRYPT decrypt failed".into())
}
