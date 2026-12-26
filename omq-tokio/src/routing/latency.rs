//! Low-latency send routing for one-message-at-a-time TCP flows.
//!
//! This route encodes directly into each peer's transmit slot. It avoids the
//! generic yring send pipe, which is the right tradeoff for one-message-at-a-
//! time flows but not for throughput-oriented routing.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::engine::drop_later::DropLater;
use crate::engine::{ActorPeerDriverHandle, SendPipeError, SendPipeProducer};
use crate::routing::ConnectPipe;
use crate::routing::peer_outbound::PeerOutbound;
use omq_proto::error::{Result, TrySendError};
use omq_proto::message::Message;
use omq_proto::options::Options;

#[derive(Debug)]
struct Peer {
    id: u64,
    target: PeerOutbound,
}

#[derive(Debug)]
struct PendingPipe {
    route_id: u64,
    tx: SendPipeProducer,
}

#[derive(Debug, Default)]
struct State {
    peers: Vec<Peer>,
    pending: Vec<PendingPipe>,
    /// Pipes that a send found closed. Their messages end with them, which can
    /// run code of the application, so the socket driver drops them unlocked.
    closed: Vec<PendingPipe>,
    /// Whether a peer [`discards`](PeerOutbound::discards).
    discards: bool,
    cursor: usize,
    pending_cursor: usize,
}

#[derive(Debug)]
pub(crate) struct LatencySend {
    shared: Shared,
    /// Capacity of the next connect route's pipe.
    pub(super) pipe_cap: usize,
}

/// Route state shared by the strategy and its submitters.
#[derive(Debug, Clone)]
struct Shared {
    state: Arc<Mutex<State>>,
    changed: Arc<crate::engine::signal::StateSignal>,
    closed: Arc<AtomicBool>,
}

impl Shared {
    fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        drop(self.update(std::mem::take));
    }

    /// Change the routes. What a send found closed is dropped as well.
    fn update<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let mut state = self.state.lock().expect("latency send state");
        let result = change(&mut state);
        let closed = std::mem::take(&mut state.closed);
        drop(state);
        self.changed.notify_changed();
        drop(closed);
        result
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Submitter {
    data_lanes: crate::engine::data_inbox::SenderLanes,
    shared: Shared,
}

impl LatencySend {
    pub(crate) fn new(options: &Options) -> Self {
        Self {
            shared: Shared {
                state: Arc::new(Mutex::new(State::default())),
                changed: Arc::new(crate::engine::signal::StateSignal::new()),
                closed: Arc::new(AtomicBool::new(false)),
            },
            pipe_cap: options.send_queue_capacity(),
        }
    }

    pub(crate) fn submitter(&self) -> Submitter {
        Submitter {
            data_lanes: crate::engine::data_inbox::SenderLanes::default(),
            shared: self.shared.clone(),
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
        let (tx, rx) = crate::engine::send_pipe(self.pipe_cap);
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

    /// Queue sends in a connect route's pipe until it has a ready peer.
    pub(crate) fn insert_connect_pipe(&mut self, route_id: u64, tx: SendPipeProducer) {
        drop(self.shared.update(|state| {
            let replaced = state.remove_route(route_id);
            state.pending.push(PendingPipe { route_id, tx });
            replaced
        }));
    }

    /// Remove a route and hand back the producer of its pipe.
    pub(crate) fn take_connect_pipe(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        self.shared.update(|state| state.remove_route(route_id))
    }

    pub(crate) fn connection_added(&mut self, route_id: u64, handle: &ActorPeerDriverHandle) {
        self.shared.update(|state| {
            let target = PeerOutbound::from_handle(handle);
            state.remove_peer(route_id);
            state.discards |= target.discards();
            state.peers.push(Peer {
                id: route_id,
                target,
            });
            state.cursor %= state.peers.len();
        });
    }

    pub(crate) fn connection_removed(&mut self, route_id: u64) {
        drop(self.take_connect_pipe(route_id));
    }

    pub(crate) fn shutdown(&self) {
        self.shared.shutdown();
    }

    pub(crate) fn stop_admission(&self) {
        self.shared.closed.store(true, Ordering::Release);
        let state = self.shared.state.lock().expect("latency send state");

        for peer in &state.peers {
            if let Some(space) = peer.target.space_available() {
                space.notify_changed();
            }
        }

        for pipe in &state.pending {
            pipe.tx.space_available().notify_changed();
        }

        self.shared.changed.notify_changed();
    }

    pub(crate) fn is_drained(&self) -> bool {
        let state = self.shared.state.lock().expect("latency send state");
        state.peers.iter().all(|peer| peer.target.is_empty())
            && state.pending.iter().all(|pipe| pipe.tx.is_empty())
    }

    pub(crate) fn watch_close(&self, progress: &Arc<crate::engine::signal::StateSignal>) {
        let state = self.shared.state.lock().expect("latency send state");
        for peer in &state.peers {
            peer.target.watch_close(progress);
        }

        for pipe in &state.pending {
            pipe.tx.watch_close(progress);
        }
    }
}

impl Submitter {
    pub(crate) fn clone_shared(&self) -> Self {
        Self {
            data_lanes: self.data_lanes.clone_shared(),
            shared: self.shared.clone(),
        }
    }

    pub(crate) fn shutdown(&self) {
        self.shared.shutdown();
    }

    pub(crate) async fn send(&self, mut msg: Message) -> Result<()> {
        while let Some(returned) = super::unsent(self.try_send(msg))? {
            msg = returned;
            self.wait_send_progress().await;
        }

        Ok(())
    }

    /// Whether `try_send` would find a live peer, or with no live peer a
    /// pending connect pipe, with space. A closed socket is ready.
    pub(crate) fn send_ready(&self) -> bool {
        if self.shared.closed.load(Ordering::Acquire) {
            return true;
        }

        let mut state = self.shared.state.lock().expect("latency send state");
        if state.peers.iter().any(|peer| peer.target.is_alive()) {
            return state
                .peers
                .iter()
                .any(|peer| peer.target.can_accept_in(&self.data_lanes));
        }

        state.pending.iter_mut().any(|pipe| pipe.tx.can_accept())
    }

    pub(crate) async fn wait_send_ready(&self) {
        use futures::StreamExt;
        loop {
            let (peers, pending) = {
                let state = self.shared.state.lock().expect("latency send state");
                // Dead peers leave through `changed`; their capacity waits
                // would complete at once.
                let peers: futures::stream::FuturesUnordered<_> = state
                    .peers
                    .iter()
                    .filter(|peer| peer.target.is_alive())
                    .map(|peer| {
                        let target = peer.target.bind(&self.data_lanes);
                        async move { target.wait_capacity().await }
                    })
                    .collect();

                let pending = crate::engine::signal::changed_since(
                    std::iter::once(crate::engine::signal::observe(self.shared.changed.clone()))
                        .chain(state.pending.iter().flat_map(|pipe| pipe.tx.readiness())),
                );

                (peers, pending)
            };

            if self.send_ready() {
                return;
            }

            let mut peers = peers;
            tokio::select! {
                Some(()) = peers.next() => {},
                () = pending.wait() => {},
            }
        }
    }

    pub(crate) async fn wait_send_progress(&self) {
        let seen = self.shared.changed.generation();
        // `seen` already includes the wake of an earlier close.
        if self.shared.closed.load(Ordering::Acquire) {
            return;
        }

        let (peers, notified) = {
            let state = self.shared.state.lock().expect("latency send state");
            (
                state
                    .peers
                    .iter()
                    .map(|peer| peer.target.bind(&self.data_lanes))
                    .collect::<smallvec::SmallVec<[PeerOutbound; 1]>>(),
                state.space_available(),
            )
        };

        if !peers.is_empty() {
            tokio::select! {
                () = any_capacity(peers) => {},
                () = self.shared.changed.changed_after(seen) => {},
            }

            return;
        }

        let ready = || {
            if self.shared.closed.load(Ordering::Acquire) {
                return true;
            }

            let state = self.shared.state.lock().expect("latency send state");
            state
                .peers
                .iter()
                .any(|peer| peer.target.bind(&self.data_lanes).send_ready())
                || (state.peers.is_empty()
                    && state
                        .pending
                        .iter()
                        .any(|pipe| !pipe.tx.is_alive() || pipe.tx.is_below_lwm()))
        };

        if ready() {
            return;
        }

        if let Some(signal) = notified {
            tokio::select! {
                () = signal.wait_until(ready) => {},
                () = self.shared.changed.changed_after(seen) => {},
            }
        } else {
            self.shared.changed.changed_after(seen).await;
        }
    }

    pub(crate) fn try_send(&self, msg: Message) -> core::result::Result<(), TrySendError> {
        self.try_send_routed(msg).map(|_| ())
    }

    pub(crate) fn try_send_routed(
        &self,
        mut msg: Message,
    ) -> core::result::Result<u64, TrySendError> {
        let _later;
        let mut state = self.shared.state.lock().expect("latency send state");
        // Checked under the lock: once a close has stopped admission and seen
        // the route empty, no send may add a message.
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(TrySendError::Closed);
        }

        if state.discards {
            _later = DropLater::begin();
        }

        state.peers.retain(|peer| peer.target.is_alive());

        if state.peers.is_empty() {
            return state.try_send_pending(msg);
        }

        let count = state.peers.len();
        for _ in 0..count {
            let index = state.cursor % count;
            state.cursor = (index + 1) % count;

            match state.peers[index].target.try_send_in(
                &self.data_lanes,
                msg,
                crate::engine::send_pipe::SendPreparation::Plain,
            ) {
                Ok(()) => return Ok(state.peers[index].id),
                #[cfg(feature = "dart")]
                Err(SendPipeError::Invalid(error)) => {
                    return Err(omq_proto::TrySendError::Error(error));
                }
                Err(SendPipeError::Full(returned) | SendPipeError::Closed(returned)) => {
                    msg = returned;
                }
            }
        }

        Err(TrySendError::Full(msg))
    }
}

/// Wait until one of the peers has capacity.
async fn any_capacity(mut peers: smallvec::SmallVec<[PeerOutbound; 1]>) {
    use futures::StreamExt;

    if peers.len() == 1 {
        peers.pop().unwrap().wait_capacity().await;
        return;
    }

    // A muted multi-peer route needs one waiter per destination. Single-peer
    // waits and synchronous Full retries allocate nothing.
    let mut waits: futures::stream::FuturesUnordered<_> = peers
        .into_iter()
        .map(|peer| async move { peer.wait_capacity().await })
        .collect();
    let _ = waits.next().await;
}

impl State {
    fn space_available(&self) -> Option<Arc<crate::engine::signal::StateSignal>> {
        self.peers
            .iter()
            .find_map(|peer| peer.target.space_available())
            .or_else(|| {
                self.pending
                    .iter()
                    .map(|pipe| pipe.tx.space_available())
                    .next()
            })
    }

    fn remove_peer(&mut self, route_id: u64) {
        self.peers.retain(|peer| peer.id != route_id);
        if self.peers.is_empty() {
            self.cursor = 0;
        } else {
            self.cursor %= self.peers.len();
        }
    }

    fn remove_route(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        self.remove_peer(route_id);
        let index = self
            .pending
            .iter()
            .position(|pipe| pipe.route_id == route_id)?;
        let pipe = self.pending.remove(index);

        if self.pending.is_empty() {
            self.pending_cursor = 0;
        } else {
            self.pending_cursor %= self.pending.len();
        }

        Some(pipe.tx)
    }

    fn try_send_pending(&mut self, mut msg: Message) -> core::result::Result<u64, TrySendError> {
        if self.pending.is_empty() {
            return Err(TrySendError::Full(msg));
        }

        let mut scanned = 0usize;
        while scanned < self.pending.len() {
            let index = self.pending_cursor % self.pending.len();
            self.pending_cursor = (index + 1) % self.pending.len();
            scanned += 1;

            match self.pending[index].tx.try_send(msg) {
                Ok(()) => return Ok(self.pending[index].route_id),
                #[cfg(feature = "dart")]
                Err(SendPipeError::Invalid(error)) => {
                    return Err(omq_proto::TrySendError::Error(error));
                }
                Err(SendPipeError::Full(returned)) => msg = returned,
                Err(SendPipeError::Closed(returned)) => {
                    let pipe = self.pending.remove(index);
                    self.closed.push(pipe);
                    msg = returned;

                    if self.pending.is_empty() {
                        self.pending_cursor = 0;
                        break;
                    }

                    self.pending_cursor %= self.pending.len();
                    scanned = scanned.saturating_sub(1);
                }
            }
        }

        Err(TrySendError::Full(msg))
    }
}

#[cfg(test)]
mod tests;
