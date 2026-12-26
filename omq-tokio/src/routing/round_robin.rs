//! Round-robin send with fair deactivation.
//!
//! Peers register active per-peer yring pipes. The socket submitter
//! scans active pipes from a moving cursor and sends to the first pipe
//! with capacity. Full pipes move to an inactive list and are reactivated
//! when the consumer drains below LWM. Active order stays stable so a full
//! pipe cannot reorder and bias the cursor toward another peer.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;

use crate::engine::drop_later::DropLater;
use crate::engine::signal::StateSignal;
use crate::engine::{ActorPeerDriverHandle, SendPipeError, SendPipeMode, SendPipeProducer};
use crate::routing::ConnectPipe;
use omq_proto::error::Result;
use omq_proto::flow::DrainBudget;
use omq_proto::message::Message;
use omq_proto::options::Options;

#[derive(Debug)]
struct ActivePipe {
    peer_id: u64,
    tx: SendPipeProducer,
}

#[derive(Debug)]
struct ActivePipes {
    active: Vec<ActivePipe>,
    inactive: Vec<ActivePipe>,
    /// Pipes that a send found closed. Their messages end with them, which can
    /// run code of the application, so the socket driver drops them unlocked.
    closed: Vec<ActivePipe>,
    /// Whether a pipe [`discards`](SendPipeProducer::discards).
    discards: bool,
    pipe_peers: HashSet<u64>,
    cursor: usize,
    random_state: u64,
    inactive_cursor: usize,
}

impl Default for ActivePipes {
    fn default() -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_secs() ^ u64::from(d.subsec_nanos()))
            .max(1);

        Self {
            active: Vec::new(),
            inactive: Vec::new(),
            closed: Vec::new(),
            discards: false,
            pipe_peers: HashSet::new(),
            cursor: 0,
            random_state: seed,
            inactive_cursor: 0,
        }
    }
}

impl ActivePipes {
    #[inline]
    fn try_send<const DEFERRED: bool>(
        &mut self,
        message: Message,
    ) -> core::result::Result<u64, omq_proto::TrySendError> {
        if self.active.len() == 1 && self.inactive.is_empty() {
            return self
                .send_to_pipe::<DEFERRED>(0, message)
                .map(|()| self.active[0].peer_id)
                .map_err(|error| self.reject(0, error));
        }

        if !self.has_any_pipe() {
            return Err(omq_proto::TrySendError::Full(message));
        }

        let probed_all = self.active.is_empty();
        if probed_all {
            self.try_reactivate_when_empty();
        } else if !self.inactive.is_empty() {
            self.try_reactivate_one();
        }

        match self.scan_active::<DEFERRED>(message) {
            // Only one inactive pipe was probed. Another may have drained.
            Err(omq_proto::TrySendError::Full(returned)) if !probed_all => {
                self.try_reactivate_when_empty();
                self.scan_active::<DEFERRED>(returned)
            }
            result => result,
        }
    }

    /// Send to the first active pipe with space, from the cursor on. Pipes
    /// found full leave the rotation.
    #[inline]
    fn scan_active<const DEFERRED: bool>(
        &mut self,
        mut message: Message,
    ) -> core::result::Result<u64, omq_proto::TrySendError> {
        let mut scanned = 0;
        while scanned < self.active.len() {
            let index = self.cursor;
            self.cursor += 1;

            if self.cursor == self.active.len() {
                self.cursor = 0;
            }

            scanned += 1;
            match self.send_to_pipe::<DEFERRED>(index, message) {
                Ok(()) => return Ok(self.active[index].peer_id),
                Err(error) => {
                    message = match self.reject(index, error) {
                        omq_proto::TrySendError::Full(returned) => returned,
                        error => return Err(error),
                    };

                    if self.active.is_empty() {
                        break;
                    }

                    // Removal leaves the next stable-order pipe at index.
                    scanned = scanned.saturating_sub(1);
                }
            }
        }

        Err(omq_proto::TrySendError::Full(message))
    }

    #[inline]
    fn send_to_pipe<const DEFERRED: bool>(
        &mut self,
        index: usize,
        message: Message,
    ) -> core::result::Result<(), SendPipeError> {
        if DEFERRED {
            self.active[index].tx.try_send_deferred(message)
        } else {
            self.active[index].tx.try_send(message)
        }
    }

    fn reject(&mut self, index: usize, error: SendPipeError) -> omq_proto::TrySendError {
        match error {
            SendPipeError::Full(message) => {
                self.deactivate(index);
                omq_proto::TrySendError::Full(message)
            }
            SendPipeError::Closed(message) => {
                let pipe = self.remove_active(index);
                self.pipe_peers.remove(&pipe.peer_id);
                self.closed.push(pipe);
                omq_proto::TrySendError::Full(message)
            }
            #[cfg(feature = "dart")]
            SendPipeError::Invalid(error) => omq_proto::TrySendError::Error(error),
        }
    }

    fn try_send_batch(
        &mut self,
        messages: &mut VecDeque<Message>,
        max: usize,
        closed: &AtomicBool,
    ) -> core::result::Result<usize, omq_proto::TrySendError> {
        let mut budget = DrainBudget::WORKER;
        while budget.msgs() < max && !budget.exhausted() {
            if closed.load(Ordering::Acquire) {
                // Report what this batch queued before the close.
                if budget.msgs() > 0 {
                    break;
                }
                return Err(omq_proto::TrySendError::Closed);
            }

            let Some(message) = messages.pop_front() else {
                break;
            };

            match self.try_send::<true>(message) {
                Ok(_) => {
                    let _ = budget.account(std::mem::size_of::<Message>());
                }
                Err(omq_proto::TrySendError::Full(returned)) if budget.msgs() > 0 => {
                    messages.push_front(returned);
                    break;
                }
                Err(error) => return Err(error),
            }
        }

        Ok(budget.msgs())
    }

    /// Take all pipes out, to be dropped without the lock.
    fn take_all(&mut self) -> [Vec<ActivePipe>; 3] {
        for pipe in self.active.iter().chain(&self.inactive) {
            pipe.tx.space_available().notify_changed();
        }

        self.pipe_peers.clear();
        self.cursor = 0;
        self.inactive_cursor = 0;
        [&mut self.active, &mut self.inactive, &mut self.closed].map(std::mem::take)
    }

    fn deactivate(&mut self, pos: usize) {
        let was_empty = self.inactive.is_empty();
        let pipe = self.remove_active(pos);
        self.inactive.push(pipe);

        if was_empty {
            self.inactive_cursor = self.random_index(self.inactive.len());
        }
    }

    /// Remove an active pipe, keeping the cursor on the pipe it pointed at.
    fn remove_active(&mut self, pos: usize) -> ActivePipe {
        let pipe = self.active.remove(pos);
        if pos < self.cursor {
            self.cursor -= 1;
        }

        if self.cursor >= self.active.len() {
            self.cursor = 0;
        }

        pipe
    }

    fn try_reactivate_one(&mut self) {
        let Some(len) = (!self.inactive.is_empty()).then_some(self.inactive.len()) else {
            return;
        };

        let i = self.inactive_cursor % len;
        self.inactive_cursor = (i + 1) % len;

        if !self.inactive[i].tx.reactivate() {
            return;
        }

        let pipe = self.inactive.remove(i);
        self.active.push(pipe);

        if self.inactive.is_empty() {
            self.inactive_cursor = 0;
        } else if i < self.inactive_cursor {
            self.inactive_cursor -= 1;
        }
    }

    fn try_reactivate_when_empty(&mut self) {
        let probes = self.inactive.len();
        for _ in 0..probes {
            self.try_reactivate_one();
            if !self.active.is_empty() {
                break;
            }
        }
    }

    fn remove_peer(&mut self, peer_id: u64) -> Option<SendPipeProducer> {
        self.pipe_peers.remove(&peer_id);
        if let Some(pos) = self.active.iter().position(|p| p.peer_id == peer_id) {
            return Some(self.remove_active(pos).tx);
        }

        let pos = self.inactive.iter().position(|p| p.peer_id == peer_id)?;
        let pipe = self.inactive.remove(pos);
        if self.inactive.is_empty() {
            self.inactive_cursor = 0;
        } else {
            self.inactive_cursor %= self.inactive.len();
        }

        Some(pipe.tx)
    }

    fn has_pipe(&self, peer_id: u64) -> bool {
        self.pipe_peers.contains(&peer_id)
    }

    /// Add a peer's pipe and hand back the one it replaces.
    fn insert_pipe(&mut self, peer_id: u64, tx: SendPipeProducer) -> Option<SendPipeProducer> {
        let replaced = self.remove_peer(peer_id);
        self.pipe_peers.insert(peer_id);
        self.discards |= tx.discards();

        let pos = {
            let len = self.active.len() + 1;
            self.random_index(len)
        };

        self.active.insert(pos, ActivePipe { peer_id, tx });
        replaced
    }

    fn has_any_pipe(&self) -> bool {
        !self.active.is_empty() || !self.inactive.is_empty()
    }

    fn random_index(&mut self, len: usize) -> usize {
        let mut x = self.random_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random_state = x.max(1);

        (x as usize) % len
    }
}

/// Cloneable handle for submitting messages into a [`RoundRobinSend`].
#[derive(Debug, Clone)]
pub(crate) struct Submitter {
    active: Arc<Mutex<ActivePipes>>,
    active_changed: Arc<StateSignal>,
    closed: Arc<AtomicBool>,
}

impl Submitter {
    pub(crate) fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let pipes = self.active.lock().take_all();
        self.active_changed.notify_changed();
        drop(pipes);
    }

    /// Change the pipes. What a send found closed is dropped as well.
    fn update<R>(&self, change: impl FnOnce(&mut ActivePipes) -> R) -> R {
        let mut active = self.active.lock();
        let result = change(&mut active);
        let closed = std::mem::take(&mut active.closed);
        drop(active);
        self.active_changed.notify_changed();
        drop(closed);
        result
    }

    pub(crate) async fn send(&self, mut msg: Message) -> Result<()> {
        while let Some(returned) = super::unsent(self.try_send(msg))? {
            msg = returned;
            self.wait_send_ready().await;
        }

        Ok(())
    }

    /// Whether `try_send` would find a pipe with space. A closed socket is
    /// ready: sending reports the error.
    pub(crate) fn send_ready(&self) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return true;
        }

        let mut guard = self.active.lock();
        let pipes = &mut *guard;
        pipes.active.iter_mut().any(|pipe| pipe.tx.can_accept())
            || pipes
                .inactive
                .iter_mut()
                .any(|pipe| pipe.tx.can_reactivate() && pipe.tx.can_accept())
    }

    pub(crate) async fn wait_send_ready(&self) {
        loop {
            let changed = {
                let active = self.active.lock();
                let pipes = active.active.iter().chain(&active.inactive);
                crate::engine::signal::changed_since(
                    std::iter::once(crate::engine::signal::observe(self.active_changed.clone()))
                        .chain(pipes.flat_map(|pipe| pipe.tx.readiness())),
                )
            };

            if self.send_ready() {
                return;
            }

            changed.wait().await;
        }
    }

    /// Wait until a send may succeed. Any pipe can free space first, so this
    /// watches every pipe and rechecks after registering.
    pub(crate) async fn wait_send_progress(&self) {
        self.wait_send_ready().await;
    }

    #[inline]
    pub(crate) fn try_send(
        &self,
        message: Message,
    ) -> core::result::Result<(), omq_proto::TrySendError> {
        self.try_send_routed(message).map(|_| ())
    }

    pub(crate) fn try_send_routed(
        &self,
        message: Message,
    ) -> core::result::Result<u64, omq_proto::TrySendError> {
        let _later;
        let mut active = self.active.lock();
        // Checked under the lock: once a close has stopped admission and seen
        // the pipes empty, no send may add a message.
        if self.closed.load(Ordering::Acquire) {
            return Err(omq_proto::TrySendError::Closed);
        }

        if active.discards {
            _later = DropLater::begin();
        }

        active.try_send::<false>(message)
    }

    pub(crate) fn try_send_many(
        &self,
        messages: &mut VecDeque<Message>,
        max: usize,
    ) -> core::result::Result<usize, omq_proto::TrySendError> {
        if messages.is_empty() || max == 0 {
            return Ok(0);
        }

        let _later;
        let mut active = self.active.lock();
        // Under the lock, as in `try_send_routed`.
        if self.closed.load(Ordering::Acquire) {
            return Err(omq_proto::TrySendError::Closed);
        }

        if active.discards {
            _later = DropLater::begin();
        }

        if !active.has_any_pipe() {
            return Err(omq_proto::TrySendError::Full(
                messages.pop_front().expect("message present"),
            ));
        }

        if active.active.is_empty() {
            active.try_reactivate_when_empty();
        } else if !active.inactive.is_empty() {
            active.try_reactivate_one();
        }

        if active.active.len() != 1 || !active.inactive.is_empty() {
            let result = active.try_send_batch(messages, max, &self.closed);
            for pipe in &mut active.active {
                pipe.tx.flush_deferred();
            }

            return result;
        }

        let result = active.active[0]
            .tx
            .try_send_many(messages, max.min(DrainBudget::WORKER.remaining_msgs()));

        result.map_err(|error| active.reject(0, error))
    }
}

/// Round-robin send strategy.
#[derive(Debug)]
pub(crate) struct RoundRobinSend {
    submitter: Submitter,
    /// Capacity of the next connect route's pipe.
    pub(super) pipe_cap: usize,
    pipe_mode: SendPipeMode,
}

impl RoundRobinSend {
    pub(crate) fn new(options: &Options) -> Self {
        let (pipe_cap, pipe_mode) = super::connect_pipe_shape(options);
        Self {
            submitter: Submitter {
                active: Arc::new(Mutex::new(ActivePipes::default())),
                active_changed: Arc::new(StateSignal::new()),
                closed: Arc::new(AtomicBool::new(false)),
            },
            pipe_cap,
            pipe_mode,
        }
    }

    /// Allocate a connect-side pre-ready pipe. DART sockets pass their type so
    /// the pipe validates messages.
    pub(crate) fn make_connect_pipe(
        &mut self,
        route_id: u64,
        held: bool,
        #[cfg(feature = "dart")] dart: Option<omq_proto::SocketType>,
    ) -> ConnectPipe {
        let (tx, rx) = crate::engine::send_pipe_with_mode(self.pipe_cap, self.pipe_mode);
        #[cfg(feature = "dart")]
        let tx = super::with_dart(tx, dart);
        let mut pipe = ConnectPipe { rx, held: None };
        if held {
            pipe.held = Some(tx);
        } else {
            self.insert_connect_pipe(route_id, tx);
        }

        pipe
    }

    /// Route sends into a connect route's pipe, as at `connect()`.
    pub(crate) fn insert_connect_pipe(&mut self, route_id: u64, tx: SendPipeProducer) {
        drop(
            self.submitter
                .update(|pipes| pipes.insert_pipe(route_id, tx)),
        );
    }

    /// Stop routing into a route's pipe and hand back its producer.
    pub(crate) fn take_connect_pipe(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        self.submitter.update(|pipes| pipes.remove_peer(route_id))
    }

    /// Route sends to a ready connection. A direct inproc route replaces the
    /// connect-side pipe and delivers what that still holds before any later
    /// message. Returns the replaced producer.
    pub(crate) fn connection_added(
        &mut self,
        route_id: u64,
        handle: &ActorPeerDriverHandle,
    ) -> Option<SendPipeProducer> {
        self.submitter.update(|pipes| {
            if pipes.has_pipe(route_id) && handle.routes.inproc.is_none() {
                return None;
            }

            let send_pipe = handle
                .routes
                .send_pipe
                .as_ref()
                .and_then(|pipe| pipe.lock().expect("round_robin send pipe").take());

            pipes.insert_pipe(route_id, send_pipe?)
        })
    }

    pub(crate) fn connection_removed(&mut self, route_id: u64) {
        drop(self.take_connect_pipe(route_id));
    }

    /// Cloneable handle for enqueuing from a spawned task. Lets the socket
    /// driver hand off `Send` command handling so the actor loop never
    /// blocks on HWM backpressure.
    pub(crate) fn submitter(&self) -> Submitter {
        self.submitter.clone()
    }

    pub(crate) fn stop_admission(&self) {
        self.submitter.closed.store(true, Ordering::Release);
        let active = self.submitter.active.lock();

        for pipe in active.active.iter().chain(&active.inactive) {
            pipe.tx.space_available().notify_changed();
        }

        self.submitter.active_changed.notify_changed();
    }

    pub(crate) fn shutdown(&self) {
        self.submitter.shutdown();
    }

    pub(crate) fn is_drained(&self) -> bool {
        let guard = self.submitter.active.lock();
        let active_empty = guard.active.iter().all(|pipe| pipe.tx.is_empty());
        let inactive_empty = guard.inactive.iter().all(|pipe| pipe.tx.is_empty());

        active_empty && inactive_empty
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        let guard = self.submitter.active.lock();
        for pipe in guard.active.iter().chain(&guard.inactive) {
            pipe.tx.watch_close(progress);
        }
    }
}

#[cfg(test)]
mod tests;
