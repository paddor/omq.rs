//! Persistent partial writes and direct-writer ownership.

use super::{
    DriverWrite, OUTBOUND_BATCH_TIME, PAUSE_CHECK_BYTES, WRITE_PAUSE_TIME, control::HeartbeatProbe,
};
use crate::engine::transmit_slot::PeerTransmitSlot;
use bytes::Bytes;
use omq_proto::{
    copy_stats::{self, Site},
    flow::DrainBudget,
    frame_buffer::FrameBuffer,
    proto::Connection,
};
use smallvec::SmallVec;
use std::{
    cell::Cell,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    runtime::{Handle, RuntimeMetrics},
};

/// Owned chunks at least this long reach the writer uncopied.
pub(super) const OWNED_COALESCE_BELOW: usize = 16 * 1024;

/// Upper bound for one merged run of smaller chunks.
pub(super) const OWNED_COALESCE_TARGET: usize = 64 * 1024;

/// Wire chunks removed from a [`FrameBuffer`] but not yet accepted by the
/// transport. Keeping them in driver state makes the write future safe to
/// cancel when control work wins the outer `select!`.
#[derive(Debug, Default)]
pub(super) struct PendingWrite {
    pub(super) chunks: Vec<Bytes>,
    pub(super) first: usize,
    pub(super) offset: usize,
    pub(super) remaining: usize,
    pub(super) arena: Vec<u8>,
    pub(super) arena_offset: usize,
    /// The transport accepted bytes since its last flush. TLS keeps
    /// ciphertext after a partial socket write and sends it only on a later
    /// write or flush.
    pub(super) unflushed: bool,
    /// A short write left codec output, maybe half a frame, unsent. Its
    /// tail goes out before any output framed since.
    pub(super) codec_started: bool,
    /// When steady output pauses next.
    pub(super) pause: OutputPause,
}

/// Source of [`OutputPause::id`]. Zero means no driver.
static NEXT_DRIVER: AtomicU64 = AtomicU64::new(1);

/// Busy periods a driver may start in a row before it stops taking turns.
/// The first driver to run after a reactor poll is often the one that ran
/// last before it, so one period in a row does not mean it is alone.
const TURN_PERIODS: u32 = 1;

/// Tasks woken from other threads that may wait while drivers take turns.
/// Tokio serves its local queue first and the shared one about every 31st
/// task. Drivers that keep yielding keep the local queue busy, so past this
/// many waiting tasks, more turns would only delay those tasks.
pub(super) const TURN_QUEUE_LIMIT: usize = 32;

thread_local! {
    /// The driver that started the last busy period on this thread, and how
    /// many periods it has started in a row since following another driver.
    static THREAD_WRITER: Cell<(u64, u32)> = const { Cell::new((0, u32::MAX)) };
}

/// Pauses steady output for one turn, so the driver gives its thread back.
///
/// Drivers with output on one thread take turns: one write, then a pause.
/// A driver sees the others when its busy period follows another driver's,
/// or when a task woken from another thread waits for the runtime. Turns
/// stop while more than `TURN_QUEUE_LIMIT` such tasks wait. A driver that
/// takes no turns pauses once it has kept the thread for `WRITE_PAUSE_TIME`;
/// that clock is read once per `PAUSE_CHECK_BYTES` of output.
#[derive(Debug, Default)]
pub(super) struct OutputPause {
    /// Bytes written since the last clock read.
    unchecked: usize,
    /// Start of the first write since the driver last gave its thread back.
    busy_since: Option<Instant>,
    /// Names this driver in `THREAD_WRITER`. Zero until its first write.
    id: u64,
    /// Another driver writes on this thread, as of the start of this busy
    /// period.
    shared: bool,
    /// The runtime this driver writes on, known from its first write.
    runtime: Option<RuntimeMetrics>,
}

impl OutputPause {
    /// Count `written` bytes of a write call that started at `started`.
    pub(super) fn note_written(&mut self, started: Instant, written: usize) {
        if self.busy_since.is_none() {
            self.busy_since = Some(started);
            self.start_busy_period();
        }

        self.unchecked += written;
    }

    /// Record this driver as the thread's writer and learn whether another
    /// driver writes here too. A task that moved to another thread looks
    /// like a new writer there and takes a turn or two: harmless.
    fn start_busy_period(&mut self) {
        if self.id == 0 {
            // Relaxed: the ids only need to differ.
            self.id = NEXT_DRIVER.fetch_add(1, Ordering::Relaxed);
            self.runtime = Handle::try_current().ok().map(|handle| handle.metrics());
        }

        let (last, in_a_row) = THREAD_WRITER.get();
        let in_a_row = match last {
            0 => u32::MAX,
            last if last == self.id => in_a_row.saturating_add(1),
            _ => 0,
        };

        THREAD_WRITER.set((self.id, in_a_row));
        self.shared = in_a_row <= TURN_PERIODS;
    }

    /// Whether output should pause. With more output to write
    /// (`want_write`), a driver pauses for another task that wants the
    /// thread, unless more than `TURN_QUEUE_LIMIT` tasks woken from other
    /// threads wait. Any driver pauses once it has kept the thread for
    /// `WRITE_PAUSE_TIME`.
    pub(super) fn due(&mut self, want_write: bool) -> bool {
        if want_write && self.busy_since.is_some() {
            let woken = self.woken_tasks();
            if (self.shared || woken != 0) && woken <= TURN_QUEUE_LIMIT {
                return true;
            }
        }

        if self.unchecked < PAUSE_CHECK_BYTES {
            return false;
        }

        self.unchecked = 0;
        self.busy_since
            .is_some_and(|since| since.elapsed() >= WRITE_PAUSE_TIME)
    }

    /// Tasks woken from other threads that wait to run. A driver that keeps
    /// its thread never sees such a task write.
    fn woken_tasks(&self) -> usize {
        self.runtime
            .as_ref()
            .map_or(0, RuntimeMetrics::global_queue_depth)
    }

    /// The driver gave its thread back.
    pub(super) fn restart(&mut self) {
        self.unchecked = 0;
        self.busy_since = None;
        self.shared = false;
    }
}

/// Merges runs of small owned chunks into one buffer each, in order.
///
/// Quinn's send buffer keeps one segment per written chunk until the peer
/// acknowledges it, and finds the data for each STREAM frame by walking
/// those segments linearly. Many small chunks in flight make packet
/// assembly quadratic, so small frames and shared fan-out payloads are
/// copied into larger runs. A run of one chunk is kept as is.
pub(super) fn coalesce_small_chunks(chunks: &mut Vec<Bytes>) {
    let mut write = 0;
    let mut read = 0;

    while read < chunks.len() {
        if chunks[read].len() >= OWNED_COALESCE_BELOW {
            chunks.swap(write, read);
            write += 1;
            read += 1;
            continue;
        }

        let start = read;
        let mut run_len = 0;

        while read < chunks.len()
            && chunks[read].len() < OWNED_COALESCE_BELOW
            && (read == start || run_len + chunks[read].len() <= OWNED_COALESCE_TARGET)
        {
            run_len += chunks[read].len();
            read += 1;
        }

        let merged = if read - start == 1 {
            std::mem::take(&mut chunks[start])
        } else {
            copy_stats::record(Site::Coalesce, run_len);
            let mut merged = bytes::BytesMut::with_capacity(run_len);

            for chunk in &chunks[start..read] {
                merged.extend_from_slice(chunk);
            }

            merged.freeze()
        };

        chunks[write] = merged;
        write += 1;
    }

    chunks.truncate(write);
}

impl PendingWrite {
    pub(super) fn is_empty(&self) -> bool {
        self.first == self.chunks.len() && self.arena_offset == self.arena.len()
    }

    pub(super) fn stage(&mut self, eq: &mut FrameBuffer) {
        debug_assert!(self.is_empty());
        debug_assert!(!eq.has_arena_only());
        self.chunks.clear();
        self.first = 0;
        self.offset = 0;
        eq.drain(&mut self.chunks, 1024);
        self.remaining = self.chunks.iter().map(Bytes::len).sum();
    }

    /// Stage one slot batch. With `owned`, arena bytes move into the chunks
    /// without a copy and small chunks are merged for the owned-chunk writer.
    pub(super) fn stage_slot(&mut self, slot: &PeerTransmitSlot, owned: bool) -> bool {
        debug_assert!(self.is_empty());
        self.arena.clear();
        self.arena_offset = 0;

        if let Some(outcome) = slot.try_drain_arena_only(&mut self.arena) {
            self.remaining = self.arena.len();
            return outcome.space_available;
        }

        self.chunks.clear();
        self.first = 0;
        self.offset = 0;

        // Take the whole slot: codec output is written between two slot
        // batches, so a batch must not end inside a frame. The slot's byte
        // and message caps bound the batch.
        let outcome = if owned {
            let outcome = slot.drain_owned(&mut self.chunks, usize::MAX);
            coalesce_small_chunks(&mut self.chunks);
            outcome
        } else {
            slot.drain(&mut self.chunks, usize::MAX)
        };

        self.remaining = self.chunks.iter().map(Bytes::len).sum();
        if !slot.is_empty() {
            slot.data_signal.reschedule();
        }

        outcome.space_available
    }

    /// Stage for a writer that takes owned chunks. Arena bytes move into
    /// the chunks without a copy.
    pub(super) fn stage_owned(&mut self, eq: &mut FrameBuffer) {
        debug_assert!(self.is_empty());
        self.chunks.clear();
        self.first = 0;
        self.offset = 0;
        eq.drain_owned(&mut self.chunks, 1024);
        coalesce_small_chunks(&mut self.chunks);
        self.remaining = self.chunks.iter().map(Bytes::len).sum();
    }

    pub(super) fn has_chunks(&self) -> bool {
        self.arena_offset == self.arena.len() && self.first < self.chunks.len()
    }

    /// Unwritten chunks for an owned-chunk writer, which trims them in place.
    pub(super) fn chunks_mut(&mut self) -> &mut [Bytes] {
        debug_assert_eq!(self.offset, 0);
        &mut self.chunks[self.first..]
    }

    /// Account an owned-chunk write. The writer emptied accepted chunks and
    /// trimmed a partly accepted one.
    pub(super) fn advance_owned(&mut self, written: usize) {
        debug_assert!(written <= self.remaining);
        self.remaining -= written;

        while self.first < self.chunks.len() && self.chunks[self.first].is_empty() {
            self.first += 1;
        }

        if self.is_empty() {
            self.chunks.clear();
            self.first = 0;
            self.remaining = 0;
        }
    }

    pub(super) fn io_slices(&self) -> SmallVec<[io::IoSlice<'_>; 64]> {
        if self.arena_offset < self.arena.len() {
            return smallvec::smallvec![io::IoSlice::new(&self.arena[self.arena_offset..])];
        }

        self.chunks
            .iter()
            .skip(self.first)
            .enumerate()
            .map(|(index, chunk)| {
                if index == 0 {
                    io::IoSlice::new(&chunk[self.offset..])
                } else {
                    io::IoSlice::new(chunk)
                }
            })
            .collect()
    }

    pub(super) fn advance(&mut self, mut written: usize) {
        debug_assert!(written <= self.remaining);
        self.remaining -= written;

        if self.arena_offset < self.arena.len() {
            self.arena_offset += written;
            if self.arena_offset == self.arena.len() {
                self.arena.clear();
                self.arena_offset = 0;
            }

            return;
        }

        while written > 0 {
            let available = self.chunks[self.first].len() - self.offset;
            if written < available {
                self.offset += written;
                return;
            }

            written -= available;
            self.first += 1;
            self.offset = 0;
        }

        if self.is_empty() {
            self.chunks.clear();
            self.first = 0;
            self.remaining = 0;
        }
    }
}

/// Make bounded wire progress. This future is polled directly by the main
/// `select!`; if control wins, all destructively drained chunks remain owned
/// by `pending` and the write can safely resume later. Once all output is
/// written, flush whatever the transport still holds.
pub(super) async fn write_driver_progress<W: DriverWrite>(
    writer: &mut W,
    eq: &mut FrameBuffer,
    pending: &mut PendingWrite,
    connection: &mut Connection,
    heartbeat: &mut HeartbeatProbe,
) -> io::Result<()> {
    let started = Instant::now();
    let mut budget = DrainBudget::WIRE_DRAIN;
    let owned = writer.chunk_writer().is_some();

    loop {
        pending.codec_started &= connection.has_pending_transmit();
        let written = if owned && pending.has_chunks() {
            let owned_writer = writer.chunk_writer().expect("owned-chunk writer");
            let chunks = pending.chunks_mut();
            let written = check_written(
                std::future::poll_fn(|cx| owned_writer.poll_write_chunks(cx, chunks)).await?,
            )?;
            pending.advance_owned(written);

            written
        } else if !pending.is_empty() {
            let iovecs = pending.io_slices();
            let written = check_written(writer.write_vectored(&iovecs).await?)?;
            drop(iovecs);
            pending.advance(written);

            written
        } else if pending.codec_started {
            flush_codec(writer, connection, pending, heartbeat).await?
        } else if owned && !eq.is_empty() {
            pending.stage_owned(eq);
            continue;
        } else if eq.has_arena_only() {
            let written = {
                let data = eq.arena_bytes();
                check_written(writer.write_vectored(&[io::IoSlice::new(data)]).await?)?
            };

            eq.advance_arena(written);
            written
        } else if !eq.is_empty() {
            pending.stage(eq);
            continue;
        } else if connection.has_pending_transmit() {
            flush_codec(writer, connection, pending, heartbeat).await?
        } else if pending.unflushed {
            writer.flush().await?;
            pending.unflushed = false;
            return Ok(());
        } else {
            return Ok(());
        };

        pending.unflushed = true;
        pending.pause.note_written(started, written);

        if !budget.account(written) || started.elapsed() >= OUTBOUND_BATCH_TIME {
            return Ok(());
        }
    }
}

/// One write of codec output. A short write can stop inside a frame, so
/// `codec_started` keeps output framed meanwhile behind its tail.
async fn flush_codec<W: DriverWrite>(
    writer: &mut W,
    connection: &mut Connection,
    pending: &mut PendingWrite,
    heartbeat: &mut HeartbeatProbe,
) -> io::Result<usize> {
    let written = flush_once(writer, connection).await?;
    // Record successful writes before any further await. The main select
    // may cancel this future on its next pending write.
    heartbeat.advance(written);
    pending.codec_started = connection.has_pending_transmit();
    Ok(written)
}

/// Write queued handshake output, then flush once everything is written:
/// a TLS writer may still hold the end of the handshake.
pub(super) async fn write_handshake_progress<W>(
    writer: &mut W,
    connection: &mut Connection,
    unflushed: &mut bool,
) -> io::Result<usize>
where
    W: AsyncWrite + Unpin,
{
    if !connection.has_pending_transmit() {
        writer.flush().await?;
        *unflushed = false;
        return Ok(0);
    }

    *unflushed = true;
    flush_once(writer, connection).await
}

/// A write that accepts no bytes cannot make progress: fail it.
#[inline]
pub(crate) fn check_written(n: usize) -> io::Result<usize> {
    if n == 0 {
        Err(io::Error::new(io::ErrorKind::WriteZero, "write returned 0"))
    } else {
        Ok(n)
    }
}

/// One write attempt. Uses `write_vectored` so multi-chunk frame
/// payloads (compression sentinels, CURVE nonces, etc.) hit the kernel
/// as a single gather-write - no userspace memcpy. Partial writes are
/// fine; we loop and try again.
pub(super) async fn flush_once<W>(writer: &mut W, connection: &mut Connection) -> io::Result<usize>
where
    W: AsyncWrite + Unpin,
{
    let chunks = connection.transmit_chunks_capped(128);
    if chunks.is_empty() {
        return Ok(0);
    }

    let n = check_written(writer.write_vectored(&chunks).await?)?;
    drop(chunks);
    connection.advance_transmit(n);

    Ok(n)
}

/// Every driver exit retires its transmit slot, including errors, timeouts,
/// and a dropped `run()`. A live-looking slot of a dead peer would keep
/// fan-out and nodrop senders waiting for space that never frees.
pub(super) struct TransmitSlotLifetime(pub(super) Option<Arc<PeerTransmitSlot>>);

impl Drop for TransmitSlotLifetime {
    fn drop(&mut self) {
        if let Some(slot) = &self.0 {
            slot.mark_dead();
        }
    }
}

pub(super) fn claim_direct_writer(slot: Option<&PeerTransmitSlot>) -> bool {
    slot.and_then(PeerTransmitSlot::direct_writer)
        .is_none_or(|writer| writer.claim_driver())
}

pub(super) fn enable_transmit_slot_after_handshake(
    slot: Option<&PeerTransmitSlot>,
    connection: &Connection,
) {
    if let Some(slot) = slot
        && connection.is_ready()
        && !slot.is_handshake_done()
        && !connection.has_frame_transform()
    {
        slot.mark_handshake_done();
    }
}

pub(super) fn mark_peer_dead(slot: Option<&PeerTransmitSlot>) {
    if let Some(slot) = slot {
        slot.mark_dead();
    }
}
