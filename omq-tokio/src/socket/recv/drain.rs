//! Drain per-peer yrings and the shared pipe under a `DrainBudget`.

use super::{
    RECV_BATCH_BYTES, RECV_BATCH_MESSAGES, SpscAwareRecv, TcpYringConsumer, recv_budget_bytes,
};
use crate::engine::RingDrain;
use crate::socket::fanin::Fanin;
use omq_proto::error::Error;
use omq_proto::flow::DrainBudget;
use omq_proto::message::Message;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[derive(Debug)]
pub(super) struct DrainState {
    pub(super) generation: u64,
    pub(super) recv_cursor: usize,
    pub(super) tcp: Vec<Arc<TcpYringConsumer>>,
    pub(super) batch: VecDeque<Message>,
    pub(super) recv_consumer: yring::Consumer<Message>,
    pub(super) recv_batch: RingDrain,
    pub(super) latency: bool,
}

/// As `!is_empty()`, which also asks the producer for a wake.
#[expect(clippy::len_zero, reason = "`is_empty` has a side effect")]
fn holds_message(ring: &yring::Consumer<Message>) -> bool {
    ring.len() > 0
}

/// Messages and rings that a closed socket no longer reads.
pub(super) struct Unread {
    _rings: Vec<Arc<TcpYringConsumer>>,
    _batch: VecDeque<Message>,
    _shared: Vec<Message>,
}

impl DrainState {
    /// Take everything out, to be dropped without the lock.
    pub(super) fn take_unread(&mut self) -> Unread {
        let mut shared = Vec::new();
        while self.recv_consumer.prefetch() > 0 {
            shared.extend(std::iter::from_fn(|| self.recv_consumer.pop()));
            self.recv_consumer.release();
        }

        self.generation = u64::MAX;
        Unread {
            _rings: std::mem::take(&mut self.tcp),
            _batch: std::mem::take(&mut self.batch),
            _shared: shared,
        }
    }
}

pub(super) enum DrainResult {
    Message(Message),
    Empty,
    Closed,
}

#[derive(Default)]
pub(super) struct SourceDrain {
    pub(super) message: Option<Message>,
    pub(super) disconnected: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecvSource {
    Stream(usize),
    Shared,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DrainLimit {
    One,
    Budget,
}

pub(super) fn recv_source_at(index: usize, stream_len: usize) -> RecvSource {
    if index < stream_len {
        RecvSource::Stream(index)
    } else {
        RecvSource::Shared
    }
}

pub(super) fn drain_peer_source(
    peer: &TcpYringConsumer,
    latency: bool,
    batch: &mut Vec<Message>,
    budget: &mut DrainBudget,
    limit: DrainLimit,
) -> SourceDrain {
    let Some(mut consumer) = peer.consumer.try_lock() else {
        return SourceDrain::default();
    };

    let mut progress = RingDrain {
        remaining: peer.batch_remaining.load(Ordering::Relaxed),
        popped: peer.batch_popped.load(Ordering::Relaxed),
        max_lwm: peer.max_lwm,
    };

    let message = if latency {
        let (item, wake) = progress.pop(&mut consumer);
        if wake {
            peer.space.notify_changed();
        }

        item
    } else {
        match limit {
            DrainLimit::One => {
                let (_, wake) =
                    drain_yring_one_into_batch(&mut consumer, batch, &mut progress, budget);

                if wake {
                    peer.space.notify_changed();
                }
            }
            DrainLimit::Budget => {
                drain_yring(&mut consumer, batch, &mut progress, budget, || {
                    peer.space.notify_changed();
                });
            }
        }

        None
    };

    peer.batch_remaining
        .store(progress.remaining, Ordering::Relaxed);
    peer.batch_popped.store(progress.popped, Ordering::Relaxed);

    SourceDrain {
        message,
        disconnected: consumer.is_disconnected(),
    }
}

pub(super) fn drain_yring_one_into_batch(
    consumer: &mut yring::Consumer<Message>,
    batch: &mut Vec<Message>,
    progress: &mut RingDrain,
    budget: &mut DrainBudget,
) -> (usize, bool) {
    if budget.exhausted() {
        return (0, false);
    }

    let (item, released) = progress.pop(consumer);
    let Some(item) = item else {
        return (0, released);
    };

    let _ = budget.account(recv_budget_bytes(&item));
    batch.push(item);
    (1, released)
}

pub(super) fn drain_yring(
    consumer: &mut yring::Consumer<Message>,
    batch: &mut Vec<Message>,
    progress: &mut RingDrain,
    budget: &mut DrainBudget,
    mut on_release: impl FnMut(),
) -> usize {
    let mut drained = 0;
    let lwm = progress.watermark(consumer.capacity());

    while !budget.exhausted() {
        if progress.remaining == 0 {
            progress.remaining = consumer.prefetch();
            if progress.remaining == 0 {
                break;
            }
        }

        let count = consumer.pop_into_while(
            batch,
            budget.remaining_msgs().min(lwm - progress.popped),
            |message| {
                if budget.exhausted() {
                    return false;
                }

                // Admit the item exhausting the byte budget, even if oversized.
                let _ = budget.account(recv_budget_bytes(message));
                true
            },
        );

        progress.remaining -= count;
        progress.popped += count;
        drained += count;

        if (progress.remaining == 0 || progress.popped >= lwm) && progress.release(consumer) {
            // Publish and wake at LWM while this drain continues on its other
            // half. Deferring the wake until return prevents overlap.
            on_release();
        }

        if count == 0 {
            break;
        }
    }

    // A budget boundary hands control elsewhere. Publish partial credits.
    if progress.release(consumer) {
        on_release();
    }

    drained
}

impl SpscAwareRecv {
    pub(super) fn try_drain(&self) -> DrainResult {
        self.note_receive();
        if let Some(fanin) = self.active_fanin() {
            if !self.has_queue_sources() {
                return match fanin.try_recv() {
                    Ok(message) => DrainResult::Message(message),
                    Err(Error::Closed) => DrainResult::Closed,
                    Err(_) => DrainResult::Empty,
                };
            }

            return self.try_drain_both(fanin);
        }

        self.try_drain_queues()
    }

    /// Both are checked before reporting an empty socket, and before reporting
    /// a closed one.
    fn try_drain_both(&self, fanin: &Fanin) -> DrainResult {
        let queues_first = self.queues_first();
        if queues_first && let DrainResult::Message(message) = self.try_drain_queues() {
            self.turns.took(queues_first, 0, 1);
            return DrainResult::Message(message);
        }

        let closed = match fanin.try_recv() {
            Ok(message) => {
                if self.queues_pending() {
                    self.turns.took(queues_first, 1, 0);
                }

                return DrainResult::Message(message);
            }
            Err(error) => matches!(error, Error::Closed),
        };

        if (closed || (!queues_first && self.queues_pending()))
            && let DrainResult::Message(message) = self.try_drain_queues()
        {
            self.turns.took(queues_first, 0, 1);
            return DrainResult::Message(message);
        }

        if closed {
            DrainResult::Closed
        } else {
            DrainResult::Empty
        }
    }

    fn try_drain_queues(&self) -> DrainResult {
        if let Some(peer) = &self.handles.peer_recv {
            return match peer.lock().try_recv() {
                Ok(message) => DrainResult::Message(message),
                Err(Error::Closed) => DrainResult::Closed,
                Err(_) => DrainResult::Empty,
            };
        }

        if let Some(msg) = self.take_conflate_message() {
            return DrainResult::Message(msg);
        }

        let mut guard = self.drain_state.lock();

        if let Some(msg) = guard.batch.pop_front() {
            return DrainResult::Message(msg);
        }

        self.refresh_snapshot(&mut guard);
        let state = &mut *guard;

        if let Some(msg) = Self::try_single_peer(state).and_then(|drained| drained.message) {
            return DrainResult::Message(msg);
        }

        // Only enter a signaling drain when no single ready item was returned.
        // A failed fast probe is followed by another queue check after these
        // fences, before clearing signals or allowing the caller to park.
        self.handles.recv_signal.begin_drain();
        self.recv_pipe_notify.begin_drain();

        if let Some(msg) = self.take_conflate_message() {
            return DrainResult::Message(msg);
        }

        let (result, has_disconnected) = self.drain_fenced(state);
        let pipe_disconnected = state.recv_consumer.is_disconnected();
        let all_empty = Self::state_is_empty(state) && self.conflate_slot_empty();

        if result.is_none() {
            self.release_partial_batches(state);
        }

        if result.is_none()
            && all_empty
            && (self.handles.recv_signal.clear_after(all_empty)
                || self
                    .recv_pipe_notify
                    .clear_after(state.recv_consumer.is_empty()))
        {
            self.handles.blocking_recv_waker.wake();
        }

        drop(guard);

        if has_disconnected {
            self.cleanup_disconnected();
        }

        match result {
            Some(msg) => DrainResult::Message(msg),
            // The pipe closes with the socket. Connections still holding a
            // ring drop it later without a wake, so do not wait for them.
            None if pipe_disconnected && all_empty => DrainResult::Closed,
            None => DrainResult::Empty,
        }
    }

    pub(super) fn refresh_snapshot(&self, state: &mut DrainState) {
        let current_gen = self.handles.consumer_generation.load(Ordering::Acquire);
        if state.generation == current_gen {
            return;
        }

        state
            .tcp
            .clone_from(&self.handles.tcp_consumers.read().unwrap());
        state.generation = current_gen;
    }

    /// One ready source needs no application staging vector. LWM progress
    /// remains in the peer consumer; bulk calls keep their bounded scanner.
    /// `None` when the socket is not served by exactly one eligible peer.
    fn try_single_peer(state: &DrainState) -> Option<SourceDrain> {
        if state.tcp.len() != 1
            || (!state.latency && state.tcp[0].capacity < RECV_BATCH_MESSAGES)
            || !state.recv_consumer.is_empty()
        {
            return None;
        }

        let mut budget = DrainBudget::new(1, RECV_BATCH_BYTES);
        Some(drain_peer_source(
            &state.tcp[0],
            true,
            &mut Vec::new(),
            &mut budget,
            DrainLimit::One,
        ))
    }

    /// The queue check after the signal fences. An eligible single peer keeps
    /// taking one message from its ring, so an arrival racing the fast probe
    /// never reaches the staging deque. Other sockets drain in bulk.
    fn drain_fenced(&self, state: &mut DrainState) -> (Option<Message>, bool) {
        if let Some(drained) = Self::try_single_peer(state) {
            return (drained.message, drained.disconnected);
        }

        let mut budget = DrainBudget::new(RECV_BATCH_MESSAGES, RECV_BATCH_BYTES);
        // The staging deque is empty here. Reuse its allocation for the
        // queues' contiguous bulk output, then restore FIFO single receives.
        let mut batch = Vec::from(std::mem::take(&mut state.batch));
        let (latency_result, has_disconnected) =
            self.drain_sources(state, &mut budget, false, &mut batch);
        state.batch = batch.into();

        (
            latency_result.or_else(|| state.batch.pop_front()),
            has_disconnected,
        )
    }

    pub(super) fn drain_sources(
        &self,
        state: &mut DrainState,
        budget: &mut DrainBudget,
        bulk: bool,
        batch: &mut Vec<Message>,
    ) -> (Option<Message>, bool) {
        let latency = state.latency && !bulk;
        if self.tuning.one_peer && state.tcp.len() > 1 {
            return self.drain_oldest_first(state, budget, latency, batch);
        }

        let mut result = None;
        let mut has_disconnected = false;
        let tcp_len = state.tcp.len();
        let source_count = tcp_len + 1;
        let peer_source_count = tcp_len;
        // Batching bulk calls take one peer's whole window before moving
        // on. Everything else rotates peers after each message.
        let batching = bulk && self.tuning.batching;

        let limit = if !latency && peer_source_count > 1 && !batching {
            DrainLimit::One
        } else {
            DrainLimit::Budget
        };

        loop {
            let start = state.recv_cursor % source_count;
            let before = budget.msgs();

            // One logical round-robin space covers all sources. Bulk calls
            // repeat fair rounds with one aggregate budget, never waiting for
            // arrivals. Advance the cursor even when a limit cuts a round short.
            for offset in 0..source_count {
                if result.is_some() || budget.exhausted() {
                    break;
                }

                let source = (start + offset) % source_count;
                state.recv_cursor = (source + 1) % source_count;

                let outcome = match recv_source_at(source, tcp_len) {
                    RecvSource::Stream(index) => {
                        drain_peer_source(&state.tcp[index], latency, batch, budget, limit)
                    }
                    RecvSource::Shared if latency => self.drain_shared_one(state),
                    RecvSource::Shared => self.drain_shared_batch(state, budget, limit, batch),
                };

                result = outcome.message;
                has_disconnected |= outcome.disconnected;
            }

            if !bulk || budget.exhausted() || budget.msgs() == before {
                break;
            }
        }

        (result, has_disconnected)
    }

    /// Empty the rings of earlier peers before the current one's. Nothing but
    /// such leftovers makes a PAIR or CHANNEL have several rings with messages.
    fn drain_oldest_first(
        &self,
        state: &mut DrainState,
        budget: &mut DrainBudget,
        latency: bool,
        batch: &mut Vec<Message>,
    ) -> (Option<Message>, bool) {
        let mut has_disconnected = false;
        while let Some(index) = self.oldest_ready_ring(state) {
            let before = budget.msgs();
            let ring = &state.tcp[index];
            let outcome = drain_peer_source(ring, latency, batch, budget, DrainLimit::Budget);
            has_disconnected |= outcome.disconnected;
            if outcome.message.is_some() || budget.exhausted() || budget.msgs() == before {
                return (outcome.message, has_disconnected);
            }
        }

        // An empty ring whose sender ended since shows only here.
        let mut rings = state.tcp.iter();
        has_disconnected |= rings.any(|ring| ring.consumer.lock().is_disconnected());

        let outcome = if latency {
            self.drain_shared_one(state)
        } else {
            self.drain_shared_batch(state, budget, DrainLimit::Budget, batch)
        };

        (outcome.message, has_disconnected)
    }

    /// The first ring with messages. A peer is ready only after the one before
    /// it left. So once a ring has messages, a second look at the rings ahead
    /// of it finds whatever arrived there since the first.
    fn oldest_ready_ring(&self, state: &mut DrainState) -> Option<usize> {
        loop {
            let mut oldest = None;
            let mut end = state.tcp.len();
            while let Some(index) = state.tcp[..end]
                .iter()
                .position(|ring| !ring.consumer.lock().is_empty())
            {
                oldest = Some(index);
                end = index;
            }

            let generation = state.generation;
            self.refresh_snapshot(state);
            if state.generation == generation {
                return oldest;
            }
        }
    }

    /// Latency path: take one message from the shared pipe straight to the
    /// caller, bypassing the batch.
    fn drain_shared_one(&self, state: &mut DrainState) -> SourceDrain {
        let (item, wake) = state.recv_batch.pop(&mut state.recv_consumer);
        if wake {
            self.recv_pipe_space.notify_changed();
        }

        SourceDrain {
            message: item,
            disconnected: false,
        }
    }

    /// Throughput path: move shared-pipe messages into `batch`, one or up to
    /// the budget depending on `limit`.
    fn drain_shared_batch(
        &self,
        state: &mut DrainState,
        budget: &mut DrainBudget,
        limit: DrainLimit,
        batch: &mut Vec<Message>,
    ) -> SourceDrain {
        match limit {
            DrainLimit::One => {
                let (_, wake) = drain_yring_one_into_batch(
                    &mut state.recv_consumer,
                    batch,
                    &mut state.recv_batch,
                    budget,
                );

                if wake {
                    self.recv_pipe_space.notify_changed();
                }
            }
            DrainLimit::Budget => {
                drain_yring(
                    &mut state.recv_consumer,
                    batch,
                    &mut state.recv_batch,
                    budget,
                    || self.recv_pipe_space.notify_changed(),
                );
            }
        }

        SourceDrain::default()
    }

    /// Whether a message may wait in the rings or the shared pipe. The senders
    /// mark their signals, and only a receive that finds nothing clears them.
    /// Unlike such a receive, this does not ask for a wake.
    pub(in crate::socket) fn may_have_message(&self) -> bool {
        if self.handles.recv_signal.is_idle() && self.recv_pipe_notify.is_idle() {
            return false;
        }

        let state = self.drain_state.lock();
        state.generation != self.handles.consumer_generation.load(Ordering::Acquire)
            || !state.batch.is_empty()
            || holds_message(&state.recv_consumer)
            || state
                .tcp
                .iter()
                .any(|tc| holds_message(&tc.consumer.lock()))
    }

    /// Waits for a ring that another handle or the actor holds, which they do
    /// only to look at it. A guess would let a receive sleep through a close.
    pub(super) fn state_is_empty(state: &DrainState) -> bool {
        state.batch.is_empty()
            && state.recv_consumer.is_empty()
            && state.tcp.iter().all(|tc| tc.consumer.lock().is_empty())
    }

    /// A fair round can leave a prefetched window partly consumed. Publish
    /// those slots before returning a bulk result so blocked producers resume.
    pub(super) fn release_partial_batches(&self, state: &mut DrainState) {
        for peer in &state.tcp {
            if peer.batch_popped.load(Ordering::Relaxed) > 0 {
                let mut consumer = peer.consumer.lock();
                if peer.batch_popped.swap(0, Ordering::Relaxed) > 0 && consumer.release_with_full()
                {
                    peer.space.notify_changed();
                }
            }
        }

        if state.recv_batch.release(&mut state.recv_consumer) {
            self.recv_pipe_space.notify_changed();
        }
    }
}
