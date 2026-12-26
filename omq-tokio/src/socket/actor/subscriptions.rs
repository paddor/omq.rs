//! Subscriptions and groups: peer commands, local subscribe and join, and
//! replay to new peers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{
    Command, Error, Message, MonitorEvent, PeerCommandKind, PeerEntry, Result, SocketDriver,
    SocketType, oneshot, supports_groups, supports_subscribe,
};
use crate::engine::control_inbox;
use crate::engine::peer_events::SubscriptionGate;
use crate::engine::subscription_ledger::SubscriptionLedger;
use crate::transport::inproc::SettleWaiter;

/// Protocol lanes with `limit` or more commands behind a full ring.
#[derive(Clone, Debug, Default)]
pub(crate) struct Backlog {
    lanes: Vec<control_inbox::Sender>,
    limit: usize,
}

impl Backlog {
    pub(crate) fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }

    /// Whether every lane is below the limit or closed.
    pub(crate) fn is_relieved(&self) -> bool {
        !self
            .lanes
            .iter()
            .any(|lane| lane.protocol_backlogged(self.limit))
    }

    /// Wait until every lane is below the limit or closed.
    pub(crate) async fn relieved(self) {
        for lane in self.lanes {
            lane.protocol_drained(self.limit).await;
        }
    }
}

/// What a subscription or group change still waits for before its caller
/// returns.
pub(super) struct ProtocolSent {
    /// Peers whose protocol lane backlogged.
    backlog: Backlog,
    /// Completes once every inproc peer applied the change.
    settled: tokio::sync::oneshot::Receiver<()>,
}

impl ProtocolSent {
    /// The change concerned no peer.
    fn nothing() -> Self {
        Self {
            backlog: Backlog::default(),
            settled: SettleWaiter::new().1,
        }
    }

    pub(super) fn is_done(&mut self) -> bool {
        self.backlog.is_empty()
            && !matches!(
                self.settled.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            )
    }

    pub(super) async fn wait(self) {
        self.backlog.relieved().await;
        let _ = self.settled.await;
    }
}

impl SocketDriver {
    pub(super) fn handle_peer_command(&mut self, peer_id: u64, cmd: Command) {
        match cmd {
            Command::Subscribe(prefix) => {
                self.welcome_subscriber(peer_id, &prefix);
                let applied = if self.options.libzmq.xpub_manual {
                    None
                } else {
                    let routes = &self.routing.send_strategy;
                    routes.peer_subscribe(peer_id, prefix.clone())
                };
                self.count_subscription_after(applied);
                self.link.monitor.publish(MonitorEvent::SubscribeReceived {
                    connection_id: peer_id,
                    prefix: prefix.clone(),
                });
            }
            Command::Cancel(prefix) => {
                if !self.options.libzmq.xpub_manual {
                    self.routing.send_strategy.peer_cancel(peer_id, &prefix);
                }
                self.link
                    .monitor
                    .publish(MonitorEvent::UnsubscribeReceived {
                        connection_id: peer_id,
                        prefix: prefix.clone(),
                    });
            }
            Command::Join(group) => {
                self.routing.send_strategy.peer_join(peer_id, &group);
                self.link.monitor.publish(MonitorEvent::JoinReceived {
                    group: group.clone(),
                });
            }
            Command::Leave(group) => {
                self.routing.send_strategy.peer_leave(peer_id, &group);
                self.link.monitor.publish(MonitorEvent::LeaveReceived {
                    group: group.clone(),
                });
            }
            Command::Error { reason } => {
                self.publish_peer_command(peer_id, PeerCommandKind::Error { reason });
            }
            Command::Unknown { name, body } => {
                self.publish_peer_command(peer_id, PeerCommandKind::Unknown { name, body });
            }
            _ => {}
        }
    }

    /// In the manual mode of an XPUB, a notification names its peer, which the
    /// application then subscribes. None if the peer is gone.
    pub(super) fn name_subscriber(&self, peer_id: Option<u64>, notification: Message) -> Message {
        if !self.options.libzmq.xpub_manual {
            return notification;
        }

        let peer = peer_id.and_then(super::peer_materialize::server_routing_id);
        notification.with_routing_id(peer.unwrap_or(0))
    }

    /// Welcome a new peer, or do so later. An XSUB takes every message. A SUB
    /// takes only those that it subscribed to. libzmq leaves that to the SUB,
    /// but one of OMQ relies on the publisher.
    pub(super) fn greet_subscriber(&mut self, peer_id: u64) {
        if self.options.libzmq.welcome_message.is_none() {
            return;
        }
        let Some(peer) = self.peers.get_mut(&peer_id) else {
            return;
        };

        peer.welcome
            .clone_from(&self.options.libzmq.welcome_message);
        let properties = peer.properties();
        if properties.is_some_and(|peer| peer.socket_type == Some(SocketType::XSub)) {
            self.welcome_subscriber(peer_id, &[]);
        }
    }

    /// Send the welcome message once a subscription matches it, ahead of what
    /// is published to that subscription.
    fn welcome_subscriber(&mut self, peer_id: u64, prefix: &[u8]) {
        let peer = self.peers.get_mut(&peer_id);
        let welcome = peer.and_then(|peer| {
            let welcome = &mut peer.welcome;
            welcome.take_if(|message| message.starts_with(prefix))
        });
        if let Some(welcome) = welcome {
            let message = Message::single(welcome);
            let routing = &self.routing;
            routing
                .send_strategy
                .send_to_peer(&routing.peer_lanes, peer_id, message);
        }
    }

    fn count_subscription_after(&self, applied: Option<tokio::sync::oneshot::Receiver<()>>) {
        let Some(applied) = applied else {
            self.link
                .shared
                .subscribe_count
                .fetch_add(1, Ordering::Release);

            return;
        };

        let subscribe_count = self.link.shared.subscribe_count.clone();
        std::mem::drop(tokio::spawn(async move {
            if applied.await.is_ok() {
                subscribe_count.fetch_add(1, Ordering::Release);
            }
        }));
    }

    /// Handle a subscribe/cancel sent as a single-frame message with a
    /// 0x01/0x00 prefix (ZMTP 3.0 style, accepted from any peer). It is
    /// registered and reported like the SUBSCRIBE/CANCEL command. Returns
    /// any other message, and on XPUB one that is to be reported.
    pub(super) fn handle_legacy_subscribe(
        &mut self,
        peer_id: u64,
        msg: Message,
    ) -> Option<Message> {
        if !matches!(self.socket_type, SocketType::Pub | SocketType::XPub) || msg.len() != 1 {
            return Some(msg);
        }

        let body = msg.part_bytes(0).unwrap_or_default();
        let Some(&tag) = body.first() else {
            return Some(msg);
        };

        let prefix = body.slice(1..);
        match tag {
            0x01 => {
                // A rejected subscription is consumed, so XPUB never sees it.
                if !self.admits_subscription(peer_id, &prefix) {
                    return None;
                }

                self.handle_peer_command(peer_id, Command::Subscribe(prefix));
            }
            0x00 => {
                if let Some(ledger) = self
                    .peers
                    .get(&peer_id)
                    .and_then(|peer| peer.subscriptions.as_ref())
                {
                    ledger.remove(&prefix);
                }
                self.handle_peer_command(peer_id, Command::Cancel(prefix));
            }
            _ => return Some(msg),
        }

        let reported = self.socket_type == SocketType::XPub
            && self.routing.xpub_reports.report(peer_id, &body);
        reported.then(|| self.name_subscriber(Some(peer_id), msg))
    }

    /// Peer SUBSCRIBE handling for one connection. Admission applies to PUB
    /// and XPUB; only XPUB surfaces subscriptions as messages.
    pub(super) fn subscription_gate(
        &self,
        peer_id: u64,
        ledger: Option<Arc<SubscriptionLedger>>,
    ) -> SubscriptionGate {
        let admission = matches!(self.socket_type, SocketType::Pub | SocketType::XPub)
            .then(|| self.options.subscription_admission.clone())
            .flatten();

        SubscriptionGate::new(
            self.socket_type == SocketType::XPub,
            admission,
            ledger,
            &self.link.monitor,
            peer_id,
        )
    }

    /// A ledger for one new peer of a socket that limits what a peer may
    /// subscribe to or join. The peer entry and the peer's gate share it.
    pub(super) fn subscription_ledger(&self) -> Option<Arc<SubscriptionLedger>> {
        matches!(
            self.socket_type,
            SocketType::Pub | SocketType::XPub | SocketType::Radio
        )
        .then(|| SubscriptionLedger::new(self.options.max_peer_subscriptions))
        .flatten()
    }

    /// Admission of a subscription sent as a message: the callback first,
    /// then the peer's ledger, as the gate does for SUBSCRIBE commands.
    fn admits_subscription(&self, peer_id: u64, prefix: &[u8]) -> bool {
        let peer = self.peers.get(&peer_id);

        let admitted = self
            .options
            .subscription_admission
            .as_ref()
            .is_none_or(|admission| {
                peer.and_then(|peer| peer.handshake.info.as_ref())
                    .is_some_and(|info| admission.admits(prefix, &info.peer_properties))
            })
            && peer
                .and_then(|peer| peer.subscriptions.as_ref())
                .is_none_or(|ledger| ledger.add(prefix));

        if !admitted {
            self.link.monitor.publish(MonitorEvent::SubscribeRejected {
                connection_id: peer_id,
                prefix: bytes::Bytes::copy_from_slice(prefix),
            });
        }

        admitted
    }

    pub(super) async fn replay_state_to_peer(
        &self,
        handle: &crate::engine::ActorPeerDriverHandle,
        subs_replay: Vec<bytes::Bytes>,
    ) {
        if supports_subscribe(self.socket_type) {
            for prefix in subs_replay {
                let _ = handle
                    .inbox
                    .send(crate::engine::PeerDriverCommand::SendCommand(
                        Command::Subscribe(prefix),
                    ))
                    .await;
            }
        }

        if supports_groups(self.socket_type) {
            let groups: Vec<bytes::Bytes> =
                self.routing.joined_groups.load().iter().cloned().collect();

            for group in groups {
                let _ = handle
                    .inbox
                    .send(crate::engine::PeerDriverCommand::SendCommand(
                        Command::Join(group),
                    ))
                    .await;
            }
        }
    }

    /// Surface a peer-sent ZMTP command via the monitor. No-op if the
    /// peer entry has already been removed or its handshake hadn't
    /// completed (no `PeerInfo` yet).
    fn publish_peer_command(&self, peer_id: u64, command: PeerCommandKind) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };

        let Some(info) = peer.handshake.info.clone() else {
            return;
        };

        self.link.monitor.publish(MonitorEvent::PeerCommand {
            endpoint: peer.origin.endpoint.clone(),
            peer: info,
            command,
        });
    }

    /// Apply a subscription or group change. The ack waits for the peers.
    pub(super) fn change_topics(&mut self, change: Command, ack: oneshot::Sender<Result<()>>) {
        super::ack_after_protocol_drain(self.apply_topics(change), ack);
    }

    /// Apply a subscription or group change if every ready peer has room for
    /// it, up to the send HWM. Otherwise nothing changes, and the reply holds
    /// the lanes without room.
    pub(super) fn try_change_topics(
        &mut self,
        change: Command,
        ack: oneshot::Sender<Result<Backlog>>,
    ) {
        let full = self.protocol_backlog(self.options.send_queue_capacity());
        if !full.is_empty() {
            let _ = ack.send(Ok(full));
            return;
        }

        // The room is there, so the caller only waits for inproc peers.
        let result = self.apply_topics(change).map(|sent| ProtocolSent {
            backlog: Backlog::default(),
            ..sent
        });
        super::ack_after_protocol_drain(result, ack);
    }

    fn apply_topics(&mut self, change: Command) -> Result<ProtocolSent> {
        match change {
            Command::Subscribe(prefix) => self.apply_subscription(prefix, true),
            Command::Cancel(prefix) => self.apply_subscription(prefix, false),
            Command::Join(group) => self.apply_join(group, true),
            Command::Leave(group) => self.apply_join(group, false),
            _ => Err(Error::Protocol("not a subscription or group change".into())),
        }
    }

    /// Send a message from XSUB to every publisher. One that is a whole send
    /// HWM behind misses it.
    pub(super) fn send_upstream(&mut self, msg: &Message) {
        let mut dialed = 0;
        for peer in self.peers.values().filter(|peer| peer.handshake.ready) {
            self.send_to_publisher(peer, msg.clone());
            dialed += usize::from(peer.origin.side.is_connect());
        }

        if dialed < self.endpoints.dialers.len() {
            self.keep_for_dialing(msg);
        }
    }

    fn send_to_publisher(&self, peer: &PeerEntry, msg: Message) {
        let inbox = self.routing.peer_lanes.bind(&peer.handle.data_inbox);
        let _ = inbox.try_send(crate::engine::PeerDriverData::SendMessage(msg));
    }

    /// Keep a message for the connects that have no publisher yet.
    #[cold]
    fn keep_for_dialing(&mut self, msg: &Message) {
        let ready = self.peers.values().filter(|peer| peer.handshake.ready);
        let served: rustc_hash::FxHashSet<u64> = ready.map(|peer| peer.origin.route_id).collect();
        for dialer in &mut self.endpoints.dialers {
            if !served.contains(&dialer.route_id)
                && dialer.upstream.len() < dialer.options.send_queue_capacity()
            {
                dialer.upstream.push_back(msg.clone());
            }
        }
    }

    pub(super) fn take_kept_upstream(&mut self, route_id: u64) -> VecDeque<Message> {
        let dialer = self.endpoints.dialer_mut(route_id);
        dialer.map_or_else(VecDeque::new, |dialer| std::mem::take(&mut dialer.upstream))
    }

    /// Send a publisher that is ready now what was kept for its route.
    pub(super) fn send_kept_upstream(&mut self, peer_id: u64, route_id: u64) {
        let kept = self.take_kept_upstream(route_id);
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };
        for msg in kept {
            self.send_to_publisher(peer, msg);
        }
    }

    /// Returns what the caller's ack waits for; the actor never does.
    fn apply_join(&mut self, group: bytes::Bytes, joining: bool) -> Result<ProtocolSent> {
        if !supports_groups(self.socket_type) {
            return Err(Error::Protocol(
                "socket type does not support join / leave".into(),
            ));
        }

        {
            let mut groups = (**self.routing.joined_groups.load()).clone();
            if joining {
                groups.insert(group.clone());
            } else {
                groups.remove(&group);
            }

            self.routing.joined_groups.store(Arc::new(groups));
        }

        // Replay to data-plane-ready peers. Pending peers pick up the join
        // via `handle_peer_event(HandshakeSucceeded)`'s replay loop. UDP DISH
        // listener tasks see the change through the shared set, no command
        // needed.
        let cmd = if joining {
            Command::Join(group)
        } else {
            Command::Leave(group)
        };

        Ok(self.send_protocol_to_ready_peers(&cmd))
    }

    /// Returns what the caller's ack waits for; the actor never does.
    fn apply_subscription(
        &mut self,
        prefix: bytes::Bytes,
        subscribe: bool,
    ) -> Result<ProtocolSent> {
        if !supports_subscribe(self.socket_type) {
            return Err(Error::Protocol(
                "socket type does not support subscribe".into(),
            ));
        }

        let subscriptions = &mut self.routing.subscriptions;
        if subscribe {
            *subscriptions.entry(prefix.clone()).or_default() += 1;
        } else {
            // One CANCEL ends all subscriptions of this socket to a prefix.
            let last = subscriptions.get_mut(&prefix).is_some_and(|count| {
                *count -= 1;
                *count == 0
            });
            if last {
                subscriptions.remove(&prefix);
            } else if !self.options.libzmq.xsub_verbose_unsubscribe {
                return Ok(ProtocolSent::nothing());
            }
        }

        // Broadcast to every data-plane-ready peer. Pending peers are skipped;
        // `handle_peer_event(HandshakeSucceeded)` replays `self.subscriptions`
        // for each peer as it transitions to ready.
        let cmd = if subscribe {
            Command::Subscribe(prefix)
        } else {
            Command::Cancel(prefix)
        };

        Ok(self.send_protocol_to_ready_peers(&cmd))
    }

    /// The distinct prefixes of this SUB or XSUB, or of all peers of this PUB
    /// or XPUB.
    pub(super) fn topics_count(&self) -> usize {
        if supports_subscribe(self.socket_type) {
            return self.routing.subscriptions.len();
        }

        let strategy = &self.routing.send_strategy;
        let prefixes = self
            .peers
            .keys()
            .flat_map(|peer_id| strategy.peer_subscriptions(*peer_id));
        prefixes.collect::<rustc_hash::FxHashSet<_>>().len()
    }

    /// Queue `cmd` for every data-plane-ready peer without waiting. Inproc
    /// peers settle it: a ready one after a mark sent behind it, one that is
    /// not ready yet after the replay of its handshake.
    fn send_protocol_to_ready_peers(&self, cmd: &Command) -> ProtocolSent {
        use crate::engine::PeerDriverCommand;

        let (waiter, settled) = SettleWaiter::new();
        for p in self.peers.values() {
            // A stalled or closed peer frees the waiter at once.
            let settle = p
                .inproc_settle
                .as_ref()
                .map(|settle| &settle.outgoing)
                .filter(|settle| settle.register(waiter.clone()));

            if !p.handshake.ready {
                continue;
            }

            let inbox = &p.handle.inbox;
            let _ = inbox.try_send(PeerDriverCommand::SendCommand(cmd.clone()));
            if let Some(settle) = settle {
                let _ = inbox.try_send(PeerDriverCommand::Settle(settle.mark()));
            }
        }

        ProtocolSent {
            backlog: self.protocol_backlog(1),
            settled,
        }
    }

    /// Ready peers that are `limit` or more protocol commands behind.
    fn protocol_backlog(&self, limit: usize) -> Backlog {
        let lanes = self
            .peers
            .values()
            .filter(|peer| peer.handshake.ready && peer.handle.inbox.protocol_backlogged(limit))
            .map(|peer| peer.handle.inbox.clone())
            .collect();

        Backlog { lanes, limit }
    }

    /// After the handshake replay, settle the callers waiting for this
    /// inproc peer: a `connect`, or changes made before it was ready.
    pub(super) async fn settle_replay(&self, peer_id: u64) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };

        let Some(settle) = &peer.inproc_settle else {
            return;
        };

        if settle.outgoing.has_waiters() {
            let mark = settle.outgoing.mark();
            let _ = peer
                .handle
                .inbox
                .send(crate::engine::PeerDriverCommand::Settle(mark))
                .await;
        }
    }

    /// The peer's commands before `mark` are handled: free its waiters.
    pub(super) fn handle_peer_settled(&self, peer_id: u64, mark: u64) {
        if let Some(settle) = self
            .peers
            .get(&peer_id)
            .and_then(|peer| peer.inproc_settle.as_ref())
        {
            settle.incoming.settled(mark);
        }
    }
}
