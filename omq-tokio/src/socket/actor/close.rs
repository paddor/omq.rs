//! Socket close: linger, peer drain requests, and teardown.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use tokio::task::JoinHandle;

use super::{DisconnectReason, MonitorEvent, PeerDriverCommand, Result, SocketDriver, lifecycle};

pub(super) const PEER_TASK_JOIN_TIMEOUT: Duration = Duration::from_millis(100);

pub(super) async fn stop_peer_task(task: JoinHandle<()>) {
    if !task.is_finished() {
        task.abort();
    }

    let _ = tokio::time::timeout(PEER_TASK_JOIN_TIMEOUT, task).await;
}

/// Socket close progress.
pub(super) struct CloseState {
    /// `begin_close` ran.
    pub(super) started: bool,
    /// Every peer was asked to drain and close.
    pub(super) peers_requested: bool,
    /// The peer asked to close ahead of the others, so that another route of
    /// an exclusive socket can connect and deliver.
    released_peer: Option<u64>,
    /// Signaled as send queues drain, so the actor can wait without polling.
    pub(super) progress: Arc<crate::engine::signal::StateSignal>,
    /// Linger deadline. `None` waits for the drain without limit.
    pub(super) deadline: Option<Instant>,
    pub(super) ack: Option<oneshot::Sender<Result<()>>>,
}

impl CloseState {
    pub(super) fn new() -> Self {
        Self {
            started: false,
            peers_requested: false,
            released_peer: None,
            progress: Arc::new(crate::engine::signal::StateSignal::new()),
            deadline: None,
            ack: None,
        }
    }

    /// Whether a close still waits for queued sends to drain.
    pub(super) fn lingers(&self) -> bool {
        self.started
            && !self.peers_requested
            && self
                .deadline
                .is_none_or(|deadline| Instant::now() < deadline)
    }
}

impl SocketDriver {
    pub(super) fn linger_sleep(&self) -> Option<tokio::time::Sleep> {
        self.close
            .deadline
            .map(|deadline| tokio::time::sleep_until(deadline.into()))
    }

    pub(super) fn close_drain_wait(&self) -> Option<u64> {
        if !self.close.started || self.close.peers_requested {
            return None;
        }

        self.watch_send_queues();
        Some(self.close.progress.generation())
    }

    /// Whether [`Self::request_peer_close_if_drained`] has something to do.
    pub(super) fn close_can_advance(&self) -> bool {
        self.sends_drained() || self.finished_peer().is_some()
    }

    /// Whether a new connection can still become a peer. A closing socket takes
    /// one for its queued sends only, and none once it asked its peers to end:
    /// nobody would ask a later one.
    pub(super) fn takes_new_peers(&self) -> bool {
        !self.close.started || !(self.close.peers_requested || self.sends_drained())
    }

    pub(super) fn should_exit(&self) -> bool {
        if !self.close.started {
            return false;
        }

        self.close.peers_requested && self.peers.is_empty()
    }

    pub(super) fn begin_close(
        &mut self,
        ack: Option<oneshot::Sender<Result<()>>>,
        linger: Option<Duration>,
    ) {
        if self.close.started {
            if let Some(a) = ack {
                let _ = a.send(Ok(()));
            }

            return;
        }

        self.close.started = true;
        self.close.deadline = linger.and_then(|d| Instant::now().checked_add(d));

        self.link.cmd_rx.close();
        self.routing.send_strategy.stop_admission();
        self.cancel_pending_endpoints(None);

        self.close.peers_requested = false;
        self.close.ack = ack;

        // Close the recv channel so any awaiting recv() returns Closed.
        if linger.is_none() {
            self.link.recv_tx.linger_forever();
        }

        self.link.recv_tx.close();

        if let Some(fanin) = &self.link.spsc.fanin {
            fanin.close();
        }

        if let Some(routes) = &self.link.peer_recv_routes {
            routes.close_receive();
        }

        if let Some(config) = &self.resources.recv_sink_config {
            config.close_receive();
        }

        self.wake_network_peers();

        // close() sets the closed flag; existing ring data can still be drained.
        // Non-zero linger keeps endpoints alive so late peers can take queued
        // sends before the deadline.
        // If linger is zero, shut down the strategy now so in-flight
        // pumps bail immediately.
        if matches!(linger, Some(Duration::ZERO)) {
            self.endpoints.cancel_all();
            self.routing.send_strategy.shutdown();
        }
    }

    /// A connection waits for its transport, not for the socket. Now that the
    /// receive side is closed, it has to look at both.
    fn wake_network_peers(&self) {
        for peer in self.peers.values() {
            // An inproc peer counts the marks.
            if peer.inproc_settle.is_none() {
                let _ = peer.handle.inbox.try_send(PeerDriverCommand::Settle(0));
            }
        }
    }

    /// Ask the peers to drain and close once no send waits in a queue. Returns
    /// whether the linger time or the socket ended meanwhile.
    pub(super) async fn request_peer_close_if_drained(&mut self) -> bool {
        if !self.close.started || self.close.peers_requested {
            return false;
        }

        if !self.sends_drained() {
            self.release_finished_peer();
            return false;
        }

        // The released peer has its request, and may still write its output.
        let released = self.close.released_peer;
        let peers = self.peers.keys().copied();
        let peers = peers.filter(|&peer| Some(peer) != released).collect();
        if self.request_peer_close(peers).await || self.finish_udp_senders().await {
            return true;
        }

        self.close.peers_requested = true;
        false
    }

    /// Ask the peer of an exclusive socket to close if it has everything while
    /// another connect route still holds messages.
    fn release_finished_peer(&mut self) {
        let Some(peer_id) = self.finished_peer() else {
            return;
        };

        self.close.released_peer = Some(peer_id);
        // This fails if the connection has just ended. Its completion removes
        // the peer, and redials the route if that got messages back.
        let _ = self.peers[&peer_id]
            .handle
            .inbox
            .try_send(PeerDriverCommand::DrainAndClose {
                deadline: self.close.deadline,
            });
    }

    /// The peer to release, unless it was asked to close already.
    fn finished_peer(&self) -> Option<u64> {
        let route_id = self.routing.send_strategy.finished_route()?;
        self.peers
            .iter()
            .find(|(_, peer)| peer.origin.route_id == route_id)
            .map(|(&peer_id, _)| peer_id)
            .filter(|&peer_id| self.close.released_peer != Some(peer_id))
    }

    async fn request_peer_close(&mut self, peer_ids: Vec<u64>) -> bool {
        let cancel = self.link.cancel.clone();
        let mut disconnected = Vec::new();

        for peer_id in peer_ids {
            let Some(inbox) = self
                .peers
                .get(&peer_id)
                .map(|peer| peer.handle.inbox.clone())
            else {
                continue;
            };
            let send = inbox.send(PeerDriverCommand::DrainAndClose {
                deadline: self.close.deadline,
            });

            let result = match self.close.deadline {
                Some(deadline) => {
                    let deadline = tokio::time::Instant::from_std(deadline);
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => return true,
                        res = tokio::time::timeout_at(deadline, send) => res,
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => return true,
                        res = send => Ok(res),
                    }
                }
            };

            match result {
                Ok(Ok(())) => {}
                Ok(Err(_)) => disconnected.push(peer_id),
                Err(_) => return true,
            }
        }

        for peer_id in disconnected {
            self.stop_removed_peer(peer_id, DisconnectReason::PeerClosed)
                .await;
        }

        false
    }

    pub(super) async fn teardown(&mut self) {
        self.link.cmd_rx.close();
        self.mail.internal_rx.close();
        self.mail.peer_out_rx.take();
        self.mail.pending_peer_data.take();
        self.mail.peer_control_rx.close();

        self.endpoints.pending_endpoints.clear();
        self.routing.send_strategy.shutdown();
        self.link.shared.ready_peers.set(0);

        // Detach the handle-side send paths (dead slots, taken pipes) before
        // cancel, so no caller writes into a peer that is shutting down.
        for p in self.peers.values() {
            if let Some(ref slot) = p.handle.routes.transmit_slot {
                slot.mark_dead();
            }

            if let Some(ref pipe) = p.handle.routes.send_pipe {
                let _ = pipe.lock().expect("send pipe poisoned").take();
            }

            p.handle.cancel.cancel();
        }

        let peer_tasks: Vec<_> = self
            .peers
            .drain()
            .filter_map(|(_, mut peer)| peer.task.take())
            .collect();

        for mut listener in self.endpoints.listeners.drain(..) {
            listener.stop().await;
            self.link.monitor.publish(MonitorEvent::EndpointClosed {
                endpoint: listener.endpoint.clone(),
            });
        }

        for mut listener in self.endpoints.udp_listeners.drain(..) {
            listener.stop().await;
            self.link.monitor.publish(MonitorEvent::EndpointClosed {
                endpoint: listener.endpoint.clone(),
            });
        }

        // Dropping an entry cancels and aborts its task.
        let closed_dialers = self.closing_dialer_endpoints();
        self.endpoints.dialers.clear();
        self.endpoints.udp_dialers.clear();

        if let Some(pool) = self.resources.compression_pool.take() {
            pool.clear();
        }

        for task in peer_tasks {
            stop_peer_task(task).await;
        }

        for endpoint in closed_dialers {
            self.publish_endpoint_closed(&endpoint);
        }

        #[cfg(feature = "dart")]
        self.stop_dart_endpoints(None).await;

        self.link.monitor.publish(MonitorEvent::Closed);
        if let Some(ack) = self.close.ack.take() {
            let _ = ack.send(Ok(()));
        }
    }

    fn closing_dialer_endpoints(&self) -> Vec<omq_proto::Endpoint> {
        self.endpoints
            .dialers
            .iter()
            .map(|entry| entry.task.endpoint.clone())
            .chain(
                self.endpoints
                    .udp_dialers
                    .iter()
                    .map(|entry| entry.task.endpoint.clone()),
            )
            .collect()
    }

    /// Remove a peer, cancel its driver, and wait for its task.
    pub(super) async fn stop_removed_peer(&mut self, peer_id: u64, reason: DisconnectReason) {
        let Some(mut peer) = lifecycle::PeerLifecycle::new(self).remove_peer(peer_id, reason)
        else {
            return;
        };

        if let Some(task) = peer.cancel_task() {
            stop_peer_task(task).await;
        }
    }
}

/// An actor dropped without [`SocketDriver::teardown`] lost its runtime
/// (`Context::term`) or its task was aborted. Close what the socket handles
/// wait on, so blocked sends and receives end with `Closed`. After a
/// teardown these calls change nothing.
impl Drop for SocketDriver {
    fn drop(&mut self) {
        self.link.cancel.cancel();
        self.routing.send_strategy.shutdown();
        self.link.recv_tx.close();
        if let Some(fanin) = &self.link.spsc.fanin {
            fanin.close();
        }
    }
}
