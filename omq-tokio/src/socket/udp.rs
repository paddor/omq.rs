//! UDP RADIO/DISH integration for the socket actor.
//!
//! UDP is connectionless - no ZMTP handshake, no per-peer identity, no
//! reconnect. This module sits beside [`super::actor::SocketDriver`]'s
//! stream-oriented machinery (TCP/IPC/inproc) and runs UDP-specific
//! listener / sender tasks. Per RFC 48:
//!
//! - **DISH** binds, receives, **filters locally** by joined groups
//!   (JOIN/LEAVE never go on the wire for UDP).
//! - **RADIO** connects, sends every datagram unfiltered (the receiver
//!   does the filter).

use std::net::SocketAddr;
use std::sync::Arc;

use arc_swap::ArcSwap;
use rustc_hash::FxHashSet;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::engine::{
    AuthenticatedRecvItem, AuthenticatedSender, PeerDriverCommand, PeerDriverData, SendPipeConsumer,
};
use crate::socket::recv::latest::{Lane, LatestMessage};
use crate::socket::recv::{ConflateRecvSlot, SharedRecvPipe};
use crate::transport::setup::ip_admitted;
use crate::transport::udp;
use omq_proto::message::Message;

/// Joined-groups set, shared between the socket actor (mutated by
/// `apply_join`) and UDP/DART DISH listeners. The actor publishes a new
/// immutable set before acknowledging join/leave; readers never lock it.
pub(crate) type JoinedGroups = Arc<ArcSwap<FxHashSet<Bytes>>>;

pub(crate) fn new_joined_groups() -> JoinedGroups {
    Arc::new(ArcSwap::from_pointee(FxHashSet::default()))
}

/// Where a DISH listener delivers matching datagrams.
pub(crate) struct DishDelivery {
    pub(crate) recv_tx: Arc<SharedRecvPipe>,
    /// Takes the messages instead, if the socket keeps only the latest ones.
    pub(crate) latest: Option<Arc<ConflateRecvSlot>>,
    /// Takes the messages instead, if the socket receives each one with the
    /// properties of its peer.
    pub(crate) authenticated: Option<AuthenticatedSender>,
    /// Groups this socket joined. Other datagrams are dropped here.
    pub(crate) joined: JoinedGroups,
    pub(crate) pool: Option<crate::PayloadPool>,
    /// Source addresses this listener accepts. `None` accepts every source.
    pub(crate) allowlist: Option<omq_proto::IpAllowlist>,
}

impl DishDelivery {
    /// Returns whether the socket is still open.
    async fn deliver(&self, message: Message, from: SocketAddr) -> bool {
        if let Some(latest) = &self.latest {
            let message = LatestMessage {
                message,
                properties: None,
                connection: 0,
            };
            return latest.send_latest(Lane::Datagrams(from), message);
        }

        if let Some(sender) = &self.authenticated {
            let permit = sender.reserve().await;
            return permit
                .map(|permit| permit.send(AuthenticatedRecvItem::without_peer(message)))
                .is_ok();
        }

        self.recv_tx.send(message).await.is_ok()
    }
}

/// Spawn a DISH listener task. Reads datagrams, applies the local
/// joined-groups filter (RFC 48),
/// pushes matching `[group, body]` messages straight onto `recv_tx`.
pub(crate) fn spawn_dish_listener(
    sock: UdpSocket,
    delivery: DishDelivery,
    cancel: CancellationToken,
    io_pool: &crate::context::IoPoolHandle,
    assignment: crate::context::IoThreadLease,
) -> JoinHandle<()> {
    let network = io_pool.network_on(assignment.index());
    io_pool.spawn_leased(assignment, async move {
        // Re-register the socket with this IO thread's reactor.
        let Ok(sock) = sock.into_std().and_then(UdpSocket::from_std) else {
            return;
        };

        run_dish_listener(&sock, &delivery, &cancel, network.ingress()).await;
    })
}

async fn run_dish_listener(
    sock: &UdpSocket,
    delivery: &DishDelivery,
    cancel: &CancellationToken,
    mut ingress: Option<crate::network_limit::Gate>,
) {
    let mut buf = vec![0u8; udp::MAX_DATAGRAM_SIZE];
    let mut budget = omq_proto::flow::DrainBudget::new(64, 1024 * 1024);

    loop {
        if budget.exhausted() {
            budget.reset();
            tokio::task::yield_now().await;
        }

        tokio::select! {
            () = cancel.cancelled() => break,
            res = recv_datagram(sock, &mut buf, ingress.as_mut()) => match res {
                Ok((n, from)) => {
                    if let Some(gate) = &mut ingress {
                        gate.cancel_wait();
                    }
                    let _ = budget.account(n);
                    if !ip_admitted(delivery.allowlist.as_ref(), from.ip()) {
                        continue;
                    }
                    let Some(msg) = dish_message(&buf[..n], delivery) else {
                        continue;
                    };
                    if !delivery.deliver(msg, from).await {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    }
}

/// Receive one datagram. With an ingress limit, peek first so the complete
/// datagram stays queued while waiting for credit. This socket has exactly
/// one receive owner.
async fn recv_datagram(
    sock: &UdpSocket,
    buf: &mut [u8],
    ingress: Option<&mut crate::network_limit::Gate>,
) -> std::io::Result<(usize, SocketAddr)> {
    let Some(gate) = ingress else {
        return sock.recv_from(buf).await;
    };

    let (length, _) = sock.peek_from(buf).await?;
    gated_io(
        gate,
        length,
        || sock.try_recv_from(buf),
        |cx| sock.poll_recv_ready(cx),
        |(n, _)| *n,
    )
    .await
}

/// Run one datagram operation under a network gate. Takes `len` bytes of
/// credit, tries the operation, and returns what it did not use. On
/// `WouldBlock` all credit goes back while waiting for readiness.
async fn gated_io<T>(
    gate: &mut crate::network_limit::Gate,
    len: usize,
    mut try_op: impl FnMut() -> std::io::Result<T>,
    mut poll_ready: impl FnMut(&mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>>,
    used: impl Fn(&T) -> usize,
) -> std::io::Result<T> {
    std::future::poll_fn(|cx| {
        let n = std::task::ready!(gate.poll(cx, len, len));
        match try_op() {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                gate.finish(n, 0);
                match poll_ready(cx) {
                    std::task::Poll::Ready(Ok(())) => cx.waker().wake_by_ref(),
                    std::task::Poll::Ready(Err(e)) => return std::task::Poll::Ready(Err(e)),
                    std::task::Poll::Pending => {}
                }

                std::task::Poll::Pending
            }
            result => {
                gate.finish(n, result.as_ref().map_or(0, &used));
                std::task::Poll::Ready(result)
            }
        }
    })
    .await
}

/// Decode a `[group, body]` datagram for a joined group. `None` drops it.
fn dish_message(datagram: &[u8], delivery: &DishDelivery) -> Option<Message> {
    let (group, body) = udp::split_datagram(datagram)?;
    if !delivery.joined.load().contains(group) {
        return None;
    }

    if let Some(pool) = &delivery.pool {
        let group = pool.payload(group.len(), |bytes| bytes.copy_from_slice(group));
        let body = pool.payload(body.len(), |bytes| bytes.copy_from_slice(body));

        let (Ok(group), Ok(body)) = (group, body) else {
            return None;
        };

        Some(Message::multipart_payloads([group, body]))
    } else {
        Some(Message::multipart([
            Bytes::copy_from_slice(group),
            Bytes::copy_from_slice(body),
        ]))
    }
}

/// Control and data inboxes of a RADIO sender task.
pub(crate) struct RadioInboxes {
    pub(crate) control: crate::engine::control_inbox::Receiver,
    pub(crate) data: RadioData,
}

/// Messages for a RADIO sender task.
pub(crate) enum RadioData {
    Queue(crate::engine::data_inbox::Receiver),
    /// With conflate, a pipe that keeps only the latest message of each group.
    Latest {
        pipe: SendPipeConsumer,
        /// Storage for the message taken from the pipe.
        taken: Vec<Message>,
    },
}

impl RadioData {
    /// From the peer's own send pipe if it has one, else from its inbox.
    pub(crate) fn new(
        pipe: Option<SendPipeConsumer>,
        inbox: crate::engine::data_inbox::Receiver,
    ) -> Self {
        match pipe {
            Some(pipe) => Self::Latest {
                pipe,
                taken: Vec::new(),
            },
            None => Self::Queue(inbox),
        }
    }

    /// The next message, or `None` once no more can come.
    async fn recv(&mut self) -> Option<Message> {
        match self {
            Self::Queue(inbox) => loop {
                if let PeerDriverData::SendMessage(message) = inbox.recv().await? {
                    return Some(message);
                }
            },
            Self::Latest { pipe, taken } => loop {
                pipe.ready().await;
                if pipe.drain_into(taken, 1, usize::MAX) != 0 {
                    return taken.pop();
                }

                if pipe.is_disconnected() {
                    return None;
                }
            },
        }
    }

    fn release_consumed(&mut self) {
        if let Self::Queue(inbox) = self {
            inbox.release_consumed();
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Queue(inbox) => inbox.is_empty(),
            Self::Latest { pipe, .. } => pipe.is_empty(),
        }
    }

    /// Take no more messages than there are.
    fn close(&mut self) {
        if let Self::Queue(inbox) = self {
            inbox.close();
        }
    }
}

/// Spawn a RADIO sender task. Drains [`PeerDriverCommand`]s from `inbox_rx`
/// and emits each message as one UDP datagram. Skips messages that
/// don't match the RADIO `[group, body]` shape (any other shape is a
/// programming error; drop silently).
pub(crate) fn spawn_radio_sender(
    sock: UdpSocket,
    inboxes: RadioInboxes,
    cancel: CancellationToken,
    io_pool: &crate::context::IoPoolHandle,
    assignment: crate::context::IoThreadLease,
) -> JoinHandle<()> {
    let network = io_pool.network_on(assignment.index());
    io_pool.spawn_leased(assignment, async move {
        // Re-register the socket with this IO thread's reactor.
        let Ok(sock) = sock.into_std().and_then(UdpSocket::from_std) else {
            return;
        };

        run_radio_sender(&sock, inboxes, &cancel, network.egress()).await;
    })
}

async fn run_radio_sender(
    sock: &UdpSocket,
    RadioInboxes {
        control: mut inbox_rx,
        mut data,
    }: RadioInboxes,
    cancel: &CancellationToken,
    mut egress: Option<crate::network_limit::Gate>,
) {
    let mut pending: Option<Bytes> = None;
    let mut control_open = true;
    let mut closing = false;
    let mut deadline: Option<std::time::Instant> = None;
    let mut budget = omq_proto::flow::DrainBudget::new(64, 64 * 1024);

    loop {
        if budget.exhausted() {
            inbox_rx.release_consumed();
            data.release_consumed();
            budget.reset();
            tokio::task::yield_now().await;
        }

        let _ = budget.account(0);
        if pending.is_none()
            && let Some(gate) = &mut egress
        {
            gate.cancel_wait();
        }

        if closing && pending.is_none() && inbox_rx.is_empty() && data.is_empty() {
            break;
        }

        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = async { tokio::time::sleep_until(deadline.unwrap().into()).await; },
                if deadline.is_some() => break,
            cmd = inbox_rx.recv(), if control_open => match cmd {
                Some(
                    PeerDriverCommand::ActivateDataPlane
                    | PeerDriverCommand::SendCommand(_)
                    | PeerDriverCommand::Settle(_),
                ) => {}
                Some(PeerDriverCommand::Close | PeerDriverCommand::ActivateWithRecvSink(_)) => break,
                Some(PeerDriverCommand::DrainAndClose { deadline: end }) => {
                    if !closing {
                        closing = true;
                        deadline = end;
                        data.close();
                    }
                }
                None => control_open = false,
            },
            result = send_datagram(sock, pending.as_ref(), egress.as_mut()), if pending.is_some() => {
                // Best-effort fire-and-forget; UDP errors
                // (ECONNREFUSED, ENETUNREACH) are silently dropped.
                let _ = result;
                pending = None;
            }
            message = data.recv(), if pending.is_none() => {
                let Some(message) = message else {
                    break;
                };

                let _ = budget.account(message.byte_len());
                pending = radio_datagram(&message);
            }
        }
    }
}

/// Send one datagram, waiting for egress credit first when limited.
async fn send_datagram(
    sock: &UdpSocket,
    bytes: Option<&Bytes>,
    egress: Option<&mut crate::network_limit::Gate>,
) -> std::io::Result<usize> {
    // Only polled when the arm is enabled, which requires a datagram.
    let bytes = bytes.unwrap();
    let Some(gate) = egress else {
        return sock.send(bytes).await;
    };

    gated_io(
        gate,
        bytes.len(),
        || sock.try_send(bytes),
        |cx| sock.poll_send_ready(cx),
        |n| *n,
    )
    .await
}

/// Encode a RADIO `[group, body]` message as one datagram. Other shapes,
/// and messages that do not encode, are dropped.
fn radio_datagram(message: &Message) -> Option<Bytes> {
    if message.len() != 2 {
        return None;
    }

    let group = message.part_bytes(0).unwrap_or_default();
    let body = message.part_bytes(1).unwrap_or_default();
    udp::encode_datagram(&group, &body).ok()
}
