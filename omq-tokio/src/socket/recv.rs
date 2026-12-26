//! Socket recv mux: shared recv pipe (yring + receive ownership) plus per-peer
//! yring fast paths. Zero heap allocations per message.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use futures::future::OptionFuture;
use omq_proto::error::{Error, Result};
use omq_proto::flow::DrainBudget;
use omq_proto::message::Message;

use crate::engine::receive_cell::ReceiveCell;
use crate::engine::signal::{DataSignal, StateSignal};

mod blocking;
mod drain;
pub(crate) mod latest;
mod pipe;
mod turns;

use crate::engine::RingDrain;
use drain::{DrainLimit, DrainResult, DrainState, drain_peer_source};
use latest::LatestReceiver;
pub(crate) use pipe::{
    ABANDONED_AFTER, ConflateRecvSlot, ReceiveHandle, ReceiveNotes, RecvPipeEnds, SharedRecvPipe,
    recv_pipe,
};
use turns::Turns;

pub use crate::engine::signal::BlockingRecvCancel;
pub(crate) use crate::engine::signal::BlockingSignal as BlockingRecvWaker;

/// Data signal of the receive queues other than the fan-in queue and the
/// shared pipe.
pub(crate) type SpscRecvSignal = Arc<DataSignal>;

/// Notified by the actor when the consumers Vec changes. Wakes
/// any `recv()` that's blocked so it re-drains with the updated list.
pub(crate) type SpscActivated = Arc<StateSignal>;

pub(crate) const RECV_BATCH_MESSAGES: usize = 256;
const RECV_BATCH_BYTES: usize = 2 * 1024 * 1024;

/// Preserve conservative receive budgets without storing metadata per slot.
pub(crate) fn recv_budget_bytes(message: &Message) -> usize {
    match message.byte_len() {
        0..=1024 => 1024,
        1025..=4096 => 4096,
        4097..=65_536 => 65_536,
        _ => RECV_BATCH_BYTES + 1,
    }
}

/// Bumped by the actor whenever the consumers Vec changes. Lets
/// `SpscAwareRecv` skip re-cloning the Vec when nothing changed.
pub(crate) type SpscConsumerGeneration = Arc<AtomicU64>;

/// Per-TCP-peer yring consumer entry. The driver pushes decoded messages
/// into its yring producer; the recv side drains the consumer here.
pub(crate) struct TcpYringConsumer {
    pub consumer: ReceiveCell<yring::Consumer<Message>>,
    pub batch_remaining: AtomicUsize,
    pub batch_popped: AtomicUsize,
    /// See [`RingDrain::max_lwm`].
    pub max_lwm: usize,
    pub capacity: usize,
    /// Direct receive rings allow idle probes without resetting data signals.
    pub spin_probe: bool,
    pub space: Arc<StateSignal>,
    pub peer_id: u64,
}

impl Drop for TcpYringConsumer {
    fn drop(&mut self) {
        // Disconnect the ring first, then wake a driver waiting for space so
        // its recheck observes the dropped consumer.
        drop(self.consumer.take());
        self.space.notify_changed();
    }
}

impl std::fmt::Debug for TcpYringConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpYringConsumer")
            .field("peer_id", &self.peer_id)
            .finish_non_exhaustive()
    }
}

pub(crate) type TcpConsumers = Arc<RwLock<Vec<Arc<TcpYringConsumer>>>>;

/// Receive-path settings fixed when the socket is built.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RecvTuning {
    /// Hand out one message per receive instead of draining batches.
    pub(crate) latency_profile: bool,
    pub(crate) batching: bool,
    /// PAIR and CHANNEL: read what earlier peers left before the messages of
    /// the current one, not in turn.
    pub(crate) one_peer: bool,
    pub(crate) spin: Duration,
}

// ---------------------------------------------------------------------------
// SpscHandles / SpscAwareRecv
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(crate) struct SpscHandles {
    pub receive_handles: Weak<()>,
    pub fanin: Option<Arc<super::fanin::Fanin>>,
    /// DISH: SHM and DART peers deliver to the fan-in queue, and the actor puts
    /// the messages of the others into the shared pipe.
    pub pipe_beside_fanin: bool,
    pub peer_recv: Option<Arc<ReceiveCell<super::peer_recv::PeerReceiver>>>,
    /// Generation counter. Bumped by the actor on any consumer add/remove
    /// (inproc or TCP).
    pub consumer_generation: SpscConsumerGeneration,
    /// Marked for messages in the per-peer rings, the conflate slots and PEER's
    /// queues. The fan-in queue has its own.
    pub recv_signal: SpscRecvSignal,
    /// Notified when consumers Vec changes (new peer added).
    pub activated: SpscActivated,
    /// Per-peer yring consumers: byte-stream peers and inproc
    /// connections. Actor appends.
    pub tcp_consumers: TcpConsumers,
    /// Waker for blocking `recv()` callers.
    pub blocking_recv_waker: Arc<BlockingRecvWaker>,
    /// The latest message of each peer, on a conflating socket. Nothing goes
    /// into the other queues then.
    pub conflate_slot: Option<Arc<ConflateRecvSlot>>,
}

impl SpscHandles {
    pub(crate) fn set_receive_handles(&mut self, handle: &ReceiveHandle) {
        self.receive_handles = handle.downgrade();
        if let Some(fanin) = self.fanin.as_mut() {
            Arc::get_mut(fanin)
                .expect("new fan-in is not shared")
                .set_receive_handles(self.receive_handles.clone());
        }
    }

    pub(crate) fn init_peer_recv(
        &mut self,
        hwm: usize,
        options: &omq_proto::Options,
    ) -> super::peer_recv::PeerRecvRoutes {
        let (mut routes, receive) = super::peer_recv::PeerRecvRoutes::new(hwm, self, options);
        let receiver = Arc::new(ReceiveCell::new(receive, self.receive_handles.clone()));
        routes.set_receiver(&receiver);
        self.peer_recv = Some(receiver);

        routes
    }

    pub(crate) fn new(blocking_recv_waker: Arc<BlockingRecvWaker>, conflate_recv: bool) -> Self {
        let recv_signal = Arc::new(DataSignal::new());
        let conflate_slot = conflate_recv
            .then(|| ConflateRecvSlot::new(recv_signal.clone(), blocking_recv_waker.clone()));

        Self {
            receive_handles: Weak::new(),
            fanin: None,
            pipe_beside_fanin: false,
            peer_recv: None,
            consumer_generation: Arc::new(AtomicU64::new(0)),
            recv_signal,
            activated: Arc::new(StateSignal::new()),
            tcp_consumers: Arc::new(RwLock::new(Vec::new())),
            blocking_recv_waker,
            conflate_slot,
        }
    }

    /// Move the ring of a peer that is ready now behind those of earlier ones.
    /// It exists since the peer's handshake began, and another peer may have
    /// come and gone in the meantime.
    pub(crate) fn queue_ring_last(&self, peer_id: u64) {
        let mut rings = self.tcp_consumers.write().unwrap();
        let index = rings.iter().position(|ring| ring.peer_id == peer_id);
        let Some(index) = index.filter(|index| index + 1 < rings.len()) else {
            return;
        };

        let ring = rings.remove(index);
        rings.push(ring);
        drop(rings);
        self.consumer_generation.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn remove_empty_tcp_consumer(&self, peer_id: u64) {
        let mut removed = false;
        self.tcp_consumers.write().unwrap().retain(|tc| {
            if tc.peer_id != peer_id {
                return true;
            }

            let keep = tc
                .consumer
                .try_lock()
                .is_none_or(|consumer| !consumer.is_empty());
            removed |= !keep;

            keep
        });

        if removed {
            self.consumer_generation.fetch_add(1, Ordering::Release);
            self.activated.notify_changed();
        }
    }
}

/// Recv channel that integrates per-peer SPSC awareness. Fair-queues
/// across per-peer yring consumers (inproc + TCP) and the shared recv
/// pipe, returning messages one at a time.
#[derive(Debug)]
pub(crate) struct SpscAwareRecv {
    /// Receive sources and signals shared with the actor.
    handles: SpscHandles,
    /// Batching and spin settings fixed when the socket is built.
    tuning: RecvTuning,
    /// Data arrival signal from the shared recv pipe.
    recv_pipe_notify: Arc<DataSignal>,
    /// Space-available signal for the shared recv pipe.
    recv_pipe_space: Arc<StateSignal>,
    receive_notes: Arc<ReceiveNotes>,
    /// Drain state: cached consumer snapshots, message batch buffer,
    /// and the shared recv pipe consumer.
    drain_state: ReceiveCell<DrainState>,
    /// Single-source receives can probe without preparing a signal drain.
    spin_single: bool,
    /// Which queue a receive of a fan-in socket with others tries first.
    turns: Turns,
}

impl SpscAwareRecv {
    /// The fan-in queue, if its lanes can be claimed one by one.
    fn source_aware_fanin(&self) -> Option<&Arc<super::fanin::Fanin>> {
        self.handles
            .fanin
            .as_ref()
            .filter(|fanin| fanin.source_aware())
    }

    fn receipt_receiver(&self) -> Result<&ReceiveCell<super::peer_recv::PeerReceiver>> {
        self.note_receive();
        self.handles.peer_recv.as_deref().ok_or_else(|| {
            Error::Protocol(
                "receipt receive requires native PEER, PULL, or GATHER without conflate".into(),
            )
        })
    }

    pub(crate) async fn recv_with_receipt(
        &self,
        source: Option<&super::peer_recv::ReceiveLane>,
    ) -> Result<(super::peer_recv::ReceiveReceipt, Message)> {
        super::recv_budget::cooperate().await;

        if let Some(fanin) = self.source_aware_fanin() {
            return fanin.recv_with_receipt(source).await;
        }

        let peer = self.receipt_receiver()?;

        super::peer_recv::PeerReceiver::recv_with_receipt(peer, source).await
    }

    pub(crate) fn try_recv_with_receipt(
        &self,
        source: Option<&super::peer_recv::ReceiveLane>,
    ) -> Result<(super::peer_recv::ReceiveReceipt, Message)> {
        if let Some(fanin) = self.source_aware_fanin() {
            return fanin.try_recv_with_receipt(source);
        }

        let peer = self.receipt_receiver()?;

        peer.lock().try_recv_with_receipt(source)
    }

    pub(crate) fn unshift(
        &self,
        receipt: super::peer_recv::ReceiveReceipt,
        message: Message,
    ) -> std::result::Result<(), super::peer_recv::UnshiftError> {
        if let Some(fanin) = self.source_aware_fanin() {
            return fanin.unshift(receipt, message);
        }

        let Some(peer) = &self.handles.peer_recv else {
            return Err(super::peer_recv::UnshiftError {
                error: Error::Protocol(
                    "unshift requires native PEER, PULL, or GATHER without conflate".into(),
                ),
                message,
            });
        };

        peer.lock().unshift(receipt, message)
    }

    pub(crate) fn new(pipe: RecvPipeEnds, handles: SpscHandles, tuning: RecvTuning) -> Self {
        // Only per-peer rings and the shared pipe allow the single-source probe.
        let spin_single = handles.fanin.is_none()
            && handles.peer_recv.is_none()
            && handles.conflate_slot.is_none();

        let drain_state = ReceiveCell::new(
            DrainState {
                generation: u64::MAX,
                recv_cursor: 0,
                tcp: Vec::new(),
                batch: VecDeque::new(),
                recv_consumer: pipe.consumer,
                recv_batch: RingDrain::default(),
                latency: tuning.latency_profile,
            },
            handles.receive_handles.clone(),
        );

        Self {
            handles,
            tuning,
            recv_pipe_notify: pipe.notify,
            recv_pipe_space: pipe.space,
            receive_notes: pipe.notes,
            drain_state,
            spin_single,
            turns: Turns::default(),
        }
    }

    /// Some drivers wait for space only while somebody receives, and slots
    /// come free only per batch.
    #[inline]
    fn note_receive(&self) {
        self.receive_notes.note(&self.recv_pipe_space);
    }

    fn buffered_sources_empty(&self) -> bool {
        // Fanring returns directly, without application-side staging.
        if self.handles.fanin.is_some() && !self.has_queue_sources() {
            return true;
        }

        if self.handles.peer_recv.is_some() {
            // The PEER drain clears or rearms its signal before reporting
            // empty. Its message count includes claimed messages and paused
            // lanes, which no drain returns, so it must not prevent parking.
            return true;
        }

        let guard = self.drain_state.lock();
        Self::state_is_empty(&guard) && self.conflate_slot_empty()
    }

    /// Per-peer rings were registered at some point. Fan-in sockets then
    /// drain those next to the fan-in queue.
    fn has_ring_sources(&self) -> bool {
        self.handles.consumer_generation.load(Ordering::Acquire) > 0
    }

    /// A fan-in socket may get messages through the shared pipe or per-peer
    /// rings, too.
    fn has_queue_sources(&self) -> bool {
        self.handles.pipe_beside_fanin || self.has_ring_sources()
    }

    /// Whether to look at the rings and the shared pipe before the fan-in
    /// queue. They take turns, so that neither starves the other. An idle pipe
    /// can wait until the fan-in queue is empty.
    fn queues_first(&self) -> bool {
        self.queues_pending() && self.turns.queues_first()
    }

    /// A message in the pipe shows here once its sender has marked the signal,
    /// and wakes sleeping receives only then. So a receive may take the socket
    /// for empty without this. Before it blocks its thread, it looks into the
    /// pipe itself.
    fn queues_pending(&self) -> bool {
        self.has_ring_sources() || !self.recv_pipe_notify.is_idle()
    }

    /// The fan-in queue, once a wire peer registered a producer. A socket
    /// whose peers all deliver through rings never probes it.
    fn active_fanin(&self) -> Option<&Arc<super::fanin::Fanin>> {
        self.handles
            .fanin
            .as_ref()
            .filter(|fanin| fanin.has_registered())
    }

    fn take_conflate_message(&self) -> Option<Message> {
        self.handles
            .conflate_slot
            .as_ref()
            .and_then(|slot| slot.take())
            .map(|latest| latest.message)
    }

    /// The receiving end for a binding, if the socket conflates. `signal` runs
    /// whenever a peer without a waiting message sent one.
    pub(crate) fn latest_receiver(
        &self,
        signal: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<LatestReceiver> {
        let slot = self.handles.conflate_slot.as_ref()?;
        slot.signal_external(signal);
        Some(LatestReceiver(slot.clone()))
    }

    /// Whether a message waits, if the socket conflates.
    pub(crate) fn latest_waits(&self) -> Option<bool> {
        let slot = self.handles.conflate_slot.as_ref()?;
        Some(!slot.is_empty())
    }

    fn conflate_slot_empty(&self) -> bool {
        self.handles
            .conflate_slot
            .as_ref()
            .is_none_or(|slot| slot.is_empty())
    }

    fn cleanup_disconnected(&self) {
        self.handles
            .tcp_consumers
            .write()
            .unwrap()
            .retain(|tc| tc.consumer.try_lock().is_none_or(|c| !c.is_disconnected()));
        self.handles
            .consumer_generation
            .fetch_add(1, Ordering::Release);
        self.drain_state.lock().generation = u64::MAX;
    }

    pub(crate) async fn recv(&self) -> Result<Message> {
        super::recv_budget::cooperate().await;

        // Set once a signal wake led here. A woken receiver that takes a
        // message passes the wake on to other parked receivers.
        let mut woken = false;

        loop {
            if let Some(result) = self.try_deliver(woken) {
                return result;
            }

            // Arm the wake futures before the second drain, so a push between
            // that drain and the select still wakes this receiver.
            let recv_ready = self.handles.recv_signal.ready();
            let fanin_ready = self.handles.fanin.as_ref();
            let fanin_ready = OptionFuture::from(fanin_ready.map(|fanin| fanin.signal().ready()));
            let pipe_ready = self.recv_pipe_notify.ready();
            let activated_seen = self.handles.activated.generation();
            let activated = self.handles.activated.changed_after(activated_seen);
            tokio::pin!(recv_ready);
            tokio::pin!(fanin_ready);
            tokio::pin!(pipe_ready);
            tokio::pin!(activated);

            if self.has_signaled_sources() {
                if let Some(result) = self.try_deliver(woken) {
                    return result;
                }

                let _peer_waiter = self
                    .handles
                    .peer_recv
                    .as_deref()
                    .map(super::peer_recv::PeerReceiver::wait);
                let _fanin_waiter = self.source_aware_fanin().map(|fanin| fanin.wait());

                tokio::select! {
                    biased;
                    Some(()) = &mut fanin_ready => {}
                    () = &mut recv_ready => {}
                    () = &mut pipe_ready => {}
                    () = &mut activated => {}
                }

                woken = true;
                continue;
            }

            if let Some(result) = self.try_deliver(woken) {
                return result;
            }

            tokio::select! {
                biased;
                () = &mut pipe_ready => {}
                () = &mut activated => {}
            }

            woken = true;
        }
    }

    /// One drain attempt. `None` means nothing is ready yet.
    #[expect(
        clippy::inline_always,
        reason = "Measured scalar receives, a compiler may split them up"
    )]
    #[inline(always)]
    fn try_deliver(&self, woken: bool) -> Option<Result<Message>> {
        match self.try_drain() {
            DrainResult::Message(msg) => Some(Ok(self.delivered(msg, woken))),
            DrainResult::Closed => Some(Err(Error::Closed)),
            DrainResult::Empty => None,
        }
    }

    /// Fan-in, PEER, per-peer rings, and the conflate slots have signals besides
    /// the one of the shared pipe. Without them only that can wake a receive.
    #[inline]
    fn has_signaled_sources(&self) -> bool {
        self.handles.fanin.is_some()
            || self.handles.peer_recv.is_some()
            || self.handles.consumer_generation.load(Ordering::Acquire) > 0
            || self.handles.conflate_slot.is_some()
    }

    #[inline]
    fn delivered(&self, msg: Message, woken: bool) -> Message {
        if woken {
            if let Some(fanin) = &self.handles.fanin {
                fanin.signal().hand_off();
            }

            self.handles.recv_signal.hand_off();
            self.recv_pipe_notify.hand_off();
        }

        msg
    }

    #[inline]
    pub(crate) fn try_recv(&self) -> Result<Message> {
        if let Some(fanin) = self.active_fanin()
            && !self.has_queue_sources()
        {
            return fanin.try_recv();
        }

        match self.try_drain() {
            DrainResult::Message(msg) => Ok(msg),
            DrainResult::Closed => Err(Error::Closed),
            DrainResult::Empty => Err(Error::WouldBlock),
        }
    }

    pub(crate) fn try_recv_many_into(&self, max: usize, out: &mut Vec<Message>) -> Result<usize> {
        let budget = DrainBudget::new(max.min(RECV_BATCH_MESSAGES), RECV_BATCH_BYTES);
        self.try_recv_many_into_budget(max, out, budget)
    }

    pub(crate) fn try_recv_many_after_first(
        &self,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize> {
        if let Some(peer) = &self.handles.peer_recv {
            return peer.lock().try_recv_many_after_first(max, out);
        }
        if self.handles.conflate_slot.is_some() {
            return Ok(0);
        }

        let mut budget = DrainBudget::new(max.min(RECV_BATCH_MESSAGES), RECV_BATCH_BYTES);
        let first = out.last().expect("first message already received");

        if !budget.account(recv_budget_bytes(first)) {
            self.release_partial_batches(&mut self.drain_state.lock());
            return Ok(0);
        }

        self.try_recv_many_into_budget(max - 1, out, budget)
    }

    fn try_recv_many_into_budget(
        &self,
        max: usize,
        out: &mut Vec<Message>,
        budget: DrainBudget,
    ) -> Result<usize> {
        self.note_receive();
        if let Some(fanin) = self.active_fanin() {
            if max == 0 {
                return Ok(0);
            }

            if !self.has_queue_sources() {
                return fanin.recv_into(out, budget, self.tuning.batching);
            }

            return self.try_recv_many_both(fanin, out, budget);
        }

        self.try_recv_many_queues(max, out, budget)
    }

    /// Split the call's budget between the fan-in queue and the other queues,
    /// alternating which one goes first. Report a closed socket only once both
    /// are empty.
    fn try_recv_many_both(
        &self,
        fanin: &super::fanin::Fanin,
        out: &mut Vec<Message>,
        budget: DrainBudget,
    ) -> Result<usize> {
        let limit = budget.remaining_msgs();
        let start_len = out.len();
        let queues_first = self.queues_first();

        if queues_first {
            match self.try_recv_many_queues(limit, out, budget) {
                Ok(_) | Err(Error::WouldBlock | Error::Closed) => {}
                Err(error) => return Err(error),
            }
        }

        let mut closed = false;
        let mut from_fanin = 0;
        let taken = out.len() - start_len;
        if taken < limit {
            let rest = DrainBudget::new(limit - taken, RECV_BATCH_BYTES);
            match fanin.recv_into(out, rest, self.tuning.batching) {
                Ok(count) => from_fanin = count,
                Err(Error::WouldBlock) => {}
                Err(Error::Closed) => closed = true,
                Err(error) => return Err(error),
            }
        }

        let taken = out.len() - start_len;
        if taken < limit && (closed || (!queues_first && self.queues_pending())) {
            let rest = DrainBudget::new(limit - taken, RECV_BATCH_BYTES);
            match self.try_recv_many_queues(limit - taken, out, rest) {
                Ok(_) | Err(Error::WouldBlock | Error::Closed) => {}
                Err(error) => return Err(error),
            }
        }

        let taken = out.len() - start_len;
        if self.queues_pending() {
            self.turns
                .took(queues_first, from_fanin, taken - from_fanin);
        }

        match taken {
            0 if closed => Err(Error::Closed),
            0 => Err(Error::WouldBlock),
            count => Ok(count),
        }
    }

    fn try_recv_many_queues(
        &self,
        max: usize,
        out: &mut Vec<Message>,
        mut budget: DrainBudget,
    ) -> Result<usize> {
        if let Some(peer) = &self.handles.peer_recv {
            return peer.lock().try_recv_many_into(max, out);
        }

        let start_len = out.len();
        if max == 0 {
            return Ok(0);
        }

        // One at a time. The others would get old while the application handles
        // the first.
        if self.handles.conflate_slot.is_some() {
            out.push(self.try_recv()?);
            return Ok(1);
        }

        let mut guard = self.drain_state.lock();
        while !budget.exhausted() {
            let Some(msg) = guard.batch.pop_front() else {
                break;
            };

            let _ = budget.account(recv_budget_bytes(&msg));
            out.push(msg);
        }

        if budget.exhausted() {
            self.release_partial_batches(&mut guard);
            return Ok(out.len() - start_len);
        }

        self.handles.recv_signal.begin_drain();
        self.recv_pipe_notify.begin_drain();
        self.refresh_snapshot(&mut guard);

        let state = &mut *guard;
        let (_, has_disconnected) = self.drain_sources(state, &mut budget, true, out);
        self.release_partial_batches(state);

        let pipe_disconnected = state.recv_consumer.is_disconnected();
        let all_empty = Self::state_is_empty(state);

        if out.len() == start_len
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

        let drained = out.len() - start_len;
        if drained != 0 {
            Ok(drained)
        } else if pipe_disconnected && all_empty {
            Err(Error::Closed)
        } else {
            Err(Error::WouldBlock)
        }
    }

    pub(crate) fn shutdown(&self) {
        if let Some(fanin) = &self.handles.fanin {
            fanin.close();
        }

        // The messages that nobody reads any more end after the locks, for that
        // can run code of the application.
        if let Some(peer) = &self.handles.peer_recv {
            let unread = peer.lock().shutdown();
            drop(unread);
        }

        let rings = std::mem::take(&mut *self.handles.tcp_consumers.write().unwrap());
        let unread = self.drain_state.lock().take_unread();
        drop((rings, unread));
        if let Some(slot) = &self.handles.conflate_slot {
            slot.close();
        }

        self.recv_pipe_space.notify_changed();
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod two_queue_tests;
