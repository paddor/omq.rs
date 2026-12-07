//! Bounded copies of small received payloads, packed into shared slabs.
//!
//! One allocation serves several payloads, so the driver that copies them
//! and the application that drops them meet in the allocator once per slab
//! instead of once per message. Each copy is charged its own length. A slab
//! is replaced only when the next copy does not fit, so a connection's queue
//! keeps about twice its charge at most. An application keeping a message
//! keeps its whole slab.

use bytes::{Bytes, BytesMut};
use omq_proto::Payload;

/// First slab of a connection. Small, so a quiet connection stays small.
const FIRST_SLAB_BYTES: usize = 1024;
/// Largest slab. Slabs double toward it while they keep filling up.
pub(super) const SLAB_BYTES: usize = 16 * 1024;
/// Largest payload copied into a slab. Larger payloads get their own copy.
const SLAB_MAX_COPY: usize = SLAB_BYTES / 4;

#[derive(Debug)]
pub(super) struct CopySlab {
    /// Unused tail of the current slab.
    free: BytesMut,
    /// Capacity of the next slab.
    next: usize,
}

impl Default for CopySlab {
    fn default() -> Self {
        Self {
            free: BytesMut::new(),
            next: FIRST_SLAB_BYTES,
        }
    }
}

impl CopySlab {
    /// A copy of `src` with known retained size.
    pub(super) fn copy(&mut self, src: &[u8]) -> Payload {
        if src.len() > SLAB_MAX_COPY {
            return Payload::from_bytes_with_retained_size(Bytes::copy_from_slice(src), src.len());
        }

        if self.free.capacity() < src.len() {
            self.free = BytesMut::with_capacity(self.next.max(src.len()));
            self.next = (self.next * 2).min(SLAB_BYTES);
        }

        self.free.extend_from_slice(src);
        Payload::from_bytes_with_retained_size(self.free.split().freeze(), src.len())
    }
}

#[cfg(test)]
mod tests;
