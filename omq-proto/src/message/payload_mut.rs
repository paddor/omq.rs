//! Payloads that alone own their bytes, open for writing.

use std::fmt;
use std::ops::{Deref, DerefMut};

use bytes::{Bytes, BytesMut};

use super::{MAX_INLINE_PAYLOAD, Payload, PayloadInner, SharedOwner};

/// A payload that alone owns its bytes, open for writing.
///
/// [`Payload::try_into_mut`] returns one without copying when nothing else
/// shares the payload's bytes. `Payload::from` turns it back without copying.
///
/// ```
/// use omq_proto::{Payload, PayloadMut};
///
/// let mut body: PayloadMut = Payload::from(vec![0u8; 100]).try_into_mut().unwrap();
/// body[0] = 7;
/// assert_eq!(Payload::from(body).as_slice()[0], 7);
/// ```
pub struct PayloadMut {
    inner: PayloadMutInner,
}

enum PayloadMutInner {
    Inline {
        len: u8,
        data: [u8; MAX_INLINE_PAYLOAD],
    },
    Bytes {
        bytes: BytesMut,
        retained: Option<usize>,
    },
    /// The last reference to an owner that allows writes.
    Shared(SharedOwner),
}

impl PayloadMut {
    pub(super) const fn inline(len: u8, data: [u8; MAX_INLINE_PAYLOAD]) -> Self {
        Self {
            inner: PayloadMutInner::Inline { len, data },
        }
    }

    pub(super) const fn bytes(bytes: BytesMut, retained: Option<usize>) -> Self {
        Self {
            inner: PayloadMutInner::Bytes { bytes, retained },
        }
    }

    /// `owner` must hold the last reference to an owner that allows writes.
    pub(super) const fn shared(owner: SharedOwner) -> Self {
        Self {
            inner: PayloadMutInner::Shared(owner),
        }
    }
}

impl Deref for PayloadMut {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.inner {
            PayloadMutInner::Inline { len, data } => &data[..usize::from(*len)],
            PayloadMutInner::Bytes { bytes, .. } => bytes,
            PayloadMutInner::Shared(owner) => owner.as_ref(),
        }
    }
}

impl DerefMut for PayloadMut {
    fn deref_mut(&mut self) -> &mut [u8] {
        match &mut self.inner {
            PayloadMutInner::Inline { len, data } => &mut data[..usize::from(*len)],
            PayloadMutInner::Bytes { bytes, .. } => bytes,
            // `try_into_mut` checked the owner, and this value never clones it.
            PayloadMutInner::Shared(owner) => owner.get_mut().expect("writable payload owner"),
        }
    }
}

impl AsRef<[u8]> for PayloadMut {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl AsMut<[u8]> for PayloadMut {
    fn as_mut(&mut self) -> &mut [u8] {
        self
    }
}

impl From<Vec<u8>> for PayloadMut {
    fn from(bytes: Vec<u8>) -> Self {
        // A unique `Bytes` converts without copying.
        Self::bytes(BytesMut::from(Bytes::from(bytes)), None)
    }
}

impl From<BytesMut> for PayloadMut {
    fn from(bytes: BytesMut) -> Self {
        Self::bytes(bytes, None)
    }
}

impl From<PayloadMut> for Payload {
    fn from(payload: PayloadMut) -> Self {
        let inner = match payload.inner {
            PayloadMutInner::Inline { len: 0, .. } => PayloadInner::Empty,
            PayloadMutInner::Inline { len, data } => PayloadInner::Inline { len, data },
            PayloadMutInner::Bytes {
                bytes,
                retained: None,
            } => PayloadInner::Single(bytes.freeze()),
            PayloadMutInner::Bytes {
                bytes,
                retained: Some(retained),
            } => PayloadInner::Accounted {
                bytes: bytes.freeze(),
                retained,
            },
            PayloadMutInner::Shared(owner) => PayloadInner::Shared(owner),
        };

        Self { inner }
    }
}

impl fmt::Debug for PayloadMut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PayloadMut").field(&&**self).finish()
    }
}
