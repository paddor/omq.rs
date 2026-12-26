use super::xpub_reports::DepartedPeer;
use super::{DisconnectReason, Endpoint, MonitorEvent, PeerEntry, SocketDriver, SocketType};
use crate::engine::signal::StateSignal;
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub(super) struct PeerLifecycle<'a> {
    driver: &'a mut SocketDriver,
}

impl<'a> PeerLifecycle<'a> {
    pub(super) fn new(driver: &'a mut SocketDriver) -> Self {
        Self { driver }
    }

    /// Register a peer. A non-inproc peer counts as a wire route until its
    /// entry drops, so sends spend their bytes from the send budget.
    pub(super) fn insert_peer(&mut self, peer_id: u64, entry: PeerEntry) {
        let entry = if matches!(entry.origin.endpoint, Endpoint::Inproc { .. }) {
            entry
        } else {
            entry.holding(self.driver.link.shared.wire_routes.hold())
        };

        self.driver.peers.insert(peer_id, entry);
    }

    pub(super) fn remove_peer(
        &mut self,
        peer_id: u64,
        reason: DisconnectReason,
    ) -> Option<PeerEntry> {
        self.driver
            .routing
            .recv_strategy
            .connection_removed(peer_id);
        let peer = self.driver.peers.remove(&peer_id);
        self.driver.mail.inproc_handshakes.forget(peer_id);
        self.driver.routing.xpub_reports.depart(DepartedPeer {
            peer_id,
            properties: peer.as_ref().and_then(PeerEntry::properties),
        });

        if let Some(ref p) = peer {
            let redials = self.driver.endpoints.dialer(p.origin.route_id).is_some();
            let tx = self.driver.routing.send_strategy.connection_removed(
                peer_id,
                p.origin.route_id,
                redials,
            );
            self.driver.reclaim_route_queue(peer_id, p);
            if let Some(tx) = tx {
                self.driver.park_route_producer(p, tx);
            }

            if self.driver.socket_type == SocketType::Req {
                self.driver
                    .link
                    .shared
                    .req_awaiting_reply
                    .peer_disconnected(p.origin.route_id, peer_id);
            }

            if p.handshake.ready {
                self.driver.link.shared.ready_peers.remove();
            }
        }

        self.publish_disconnect(peer.as_ref(), reason);
        self.driver.link.spsc.remove_empty_tcp_consumer(peer_id);
        self.invalidate_transmit_slot(peer.as_ref());
        self.refill_recv_sink(peer_id);

        peer
    }

    /// New per-peer receive ring whose consumer joins the socket's receive
    /// scan. Pushes wake async and blocking receivers. `inproc_send_hwm` is
    /// that of an inproc peer, which sends straight into the ring.
    pub(super) fn yring_sink(
        &mut self,
        peer_id: u64,
        capacity: usize,
        inproc_send_hwm: Option<usize>,
    ) -> crate::engine::RecvSink {
        let (producer, consumer) = crate::engine::queue_ring(capacity);
        let space = Arc::new(StateSignal::new());
        self.register_tcp_consumer(consumer, space.clone(), peer_id, inproc_send_hwm);
        let recv_signal = self.driver.link.spsc.recv_signal.clone();
        let blocking_waker = self.driver.link.spsc.blocking_recv_waker.clone();

        crate::engine::RecvSink::Yring(crate::engine::YringSink {
            producer,
            signal: Box::new(move || {
                recv_signal.mark();
                // `mark` fences after the publication.
                blocking_waker.wake_after_fence();
            }),
            space,
        })
    }

    fn register_tcp_consumer(
        &mut self,
        consumer: yring::Consumer<crate::Message>,
        space: Arc<StateSignal>,
        peer_id: u64,
        inproc_send_hwm: Option<usize>,
    ) {
        let capacity = consumer.capacity();
        // A REP or ROUTER drops when the ring is full. Its send HWM has to fit
        // beside the consumed slots that the ring still holds.
        let max_lwm = capacity.saturating_sub(inproc_send_hwm.unwrap_or(0));
        let entry = Arc::new(crate::socket::recv::TcpYringConsumer {
            max_lwm: max_lwm.max(1),
            capacity,
            spin_probe: inproc_send_hwm.is_none(),
            consumer: crate::engine::receive_cell::ReceiveCell::new(
                consumer,
                self.driver.link.spsc.receive_handles.clone(),
            ),
            batch_remaining: std::sync::atomic::AtomicUsize::new(0),
            batch_popped: std::sync::atomic::AtomicUsize::new(0),
            space,
            peer_id,
        });

        self.driver
            .link
            .spsc
            .tcp_consumers
            .write()
            .unwrap()
            .push(entry);
        self.bump_recv_consumers();
        self.driver.link.spsc.activated.notify_changed();
    }

    fn publish_disconnect(&self, peer: Option<&PeerEntry>, reason: DisconnectReason) {
        // A closing socket asked this peer to end.
        let reason = match reason {
            DisconnectReason::PeerClosed if self.driver.close.peers_requested => {
                DisconnectReason::LocalClose
            }
            reason => reason,
        };
        if let Some(peer) = peer
            && let Some(ref info) = peer.handshake.info
        {
            self.driver
                .link
                .monitor
                .publish(MonitorEvent::Disconnected {
                    endpoint: peer.origin.endpoint.clone(),
                    peer: info.clone(),
                    reason,
                });
        }
    }

    #[expect(clippy::unused_self)]
    fn invalidate_transmit_slot(&self, peer: Option<&PeerEntry>) {
        if let Some(peer) = peer
            && let Some(ref slot) = peer.handle.routes.transmit_slot
        {
            slot.mark_dead();
        }
    }

    fn refill_recv_sink(&self, peer_id: u64) {
        // Refill the RecvSink slot so the next wire peer gets the fast
        // yring path instead of falling back to the recv pump.
        if let Some(ref config) = self.driver.resources.recv_sink_config {
            config.peer_disconnected(peer_id);
        }
    }

    fn bump_recv_consumers(&self) {
        self.driver
            .link
            .spsc
            .consumer_generation
            .fetch_add(1, Ordering::Release);
    }
}
