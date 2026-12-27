use super::{Socket, TrySendError};
use crate::engine::drop_later::DropLater;
use crate::socket::actor::SocketCommand;
use bytes::Bytes;
use futures::channel::oneshot;
use omq_proto::{
    error::{Error, Result},
    message::Message,
    proto::SocketType,
};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use tokio::sync::mpsc;

impl Socket {
    /// Check a STREAM or ROUTER identity before accepting its C API routing
    /// frame. A ROUTER without `router_mandatory` takes any.
    #[doc(hidden)]
    pub fn check_stream_route(&self, identity: &[u8]) -> Result<()> {
        if !matches!(self.socket_type(), SocketType::Stream | SocketType::Router) {
            return Err(Error::Protocol("expected a STREAM or ROUTER socket".into()));
        }

        let crate::routing::SendSubmitter::Identity(submitter) = &self.send_submitter else {
            unreachable!("STREAM and ROUTER identity routing")
        };

        submitter.check_route(identity)
    }

    /// Wait for space at a STREAM or ROUTER route without submitting its body.
    #[doc(hidden)]
    pub async fn wait_stream_route(&self, identity: Bytes) -> Result<()> {
        let message = Message::single(identity);
        loop {
            match self.check_stream_route(message.part_slice(0).unwrap()) {
                Err(Error::WouldBlock) => self.send_submitter.wait_send_progress(&message).await,
                result => return result,
            }
        }
    }

    /// Send a body to a ROUTER or PEER identity without an identity part.
    pub async fn send_to(&self, identity: impl AsRef<[u8]>, body: Message) -> Result<()> {
        self.check_identity_routing()?;
        if body.is_empty() {
            return Err(Error::Protocol("send_to requires a message body".into()));
        }

        crate::socket::send_budget::cooperate(self.budget_bytes(&body)).await;
        self.send_submitter.send_to(identity.as_ref(), body).await
    }

    /// Nonblocking identity send. `Full` returns the unchanged body.
    pub fn try_send_to(
        &self,
        identity: impl AsRef<[u8]>,
        body: Message,
    ) -> core::result::Result<(), TrySendError> {
        self.check_identity_routing().map_err(TrySendError::Error)?;
        if body.is_empty() {
            return Err(TrySendError::Error(Error::Protocol(
                "try_send_to requires a message body".into(),
            )));
        }

        self.send_submitter.try_send_to(identity.as_ref(), body)
    }

    /// Bytes a send of `msg` spends from the send budget. A socket without
    /// wire routes spends none, since no driver writes its bytes.
    fn budget_bytes(&self, msg: &Message) -> usize {
        if self.inner.shared.wire_routes.any() {
            msg.byte_len()
        } else {
            0
        }
    }

    fn check_identity_routing(&self) -> Result<()> {
        if matches!(
            self.inner.socket_type,
            SocketType::Router | SocketType::Peer
        ) {
            Ok(())
        } else {
            Err(Error::Protocol(
                "identity routing requires a ROUTER or PEER socket".into(),
            ))
        }
    }

    /// Send one single-frame body to a RADIO group.
    /// Accepts owning `Message` bodies, including preallocated payloads.
    pub async fn send_group(
        &self,
        group: impl Into<Bytes>,
        body: impl Into<Message>,
    ) -> Result<()> {
        self.send(self.group_message(group.into(), body.into())?)
            .await
    }

    pub(crate) fn group_message(&self, group: Bytes, body: Message) -> Result<Message> {
        if self.inner.socket_type != SocketType::Radio {
            return Err(Error::Protocol(
                "send_group is only valid on RADIO sockets".into(),
            ));
        }

        if body.len() != 1 {
            return Err(Error::Protocol(
                "send_group requires a single-frame body".into(),
            ));
        }

        Ok(Message::with_prefix(group, body))
    }

    /// Send a message.
    ///
    /// This applies the socket's routing and mute policy. Lossy fan-out
    /// (`PUB`, `XPUB`, `RADIO`) drops at full internal lanes or subscriber
    /// queues and returns success. `REP`, and `ROUTER` without
    /// `router_mandatory`, drop a message for a peer that has `send_hwm`
    /// messages waiting. Other sends wait for outbound admission;
    /// none wait for bytes to reach the peer or the kernel.
    ///
    /// Native round-robin sockets (`PUSH`, `DEALER`, `REQ`, `CLIENT`,
    /// `SCATTER`) with no ready bound peer mute like libzmq: this waits until
    /// a pipe exists and has space. Connected no-peer sends queue in the
    /// endpoint's pre-ready pipe up to `Options::send_hwm`.
    pub async fn send(&self, msg: Message) -> Result<()> {
        crate::socket::send_budget::cooperate(self.budget_bytes(&msg)).await;
        match self.inner.socket_type {
            SocketType::Req => {
                if !self.inner.shared.req_awaiting_reply.claim() {
                    // Yield so the actor can process a potential peer
                    // disconnect that resets the flag, then retry once.
                    tokio::task::yield_now().await;

                    if !self.inner.shared.req_awaiting_reply.claim() {
                        return Err(Error::Protocol(
                            "REQ socket must receive a reply before sending again".into(),
                        ));
                    }
                }

                self.drop_old_replies();
                // Canceling the send must allow the next send.
                let mut claim = ReqSendClaim {
                    awaiting_reply: &self.inner.shared.req_awaiting_reply,
                    sent: false,
                };
                let msg = self.inner.shared.req_awaiting_reply.envelope(msg);
                let result = self
                    .send_submitter
                    .send_request(msg, &self.inner.shared.req_awaiting_reply)
                    .await;
                claim.sent = result.is_ok();

                result
            }
            // A reply never waits for its client.
            SocketType::Rep => crate::routing::unsent(self.try_send(msg)).map(drop),
            SocketType::Server => self.send_submitter.send_server(msg).await,
            SocketType::XSub => self.send_upstream(msg).await,
            _ => {
                check_pre_send_frame_count(self.inner.socket_type, &msg)?;
                match self.send_submitter.send_now(msg)? {
                    None => Ok(()),
                    Some(msg) => self.send_submitter.send(msg).await,
                }
            }
        }
    }

    /// Send messages through normal socket routing as a sink.
    ///
    /// Polls on the application's executor, with at most one pending message,
    /// and yields cooperatively under load. Pin it before using `SinkExt`.
    /// `flush` completes the pending send; closing flushes the adapter and
    /// leaves the socket open. Dropping it discards its pending unsent message.
    /// Tries [`Self::try_send`] before waiting via [`Self::send`]; REQ/REP
    /// sends use `send` directly. Normal backpressure and routing rules apply.
    ///
    /// ```no_run
    /// # async fn example(socket: &omq_tokio::Socket) -> omq_tokio::Result<()> {
    /// use futures::{SinkExt, pin_mut, stream};
    /// use omq_tokio::Message;
    /// let mut source = stream::iter([Ok(Message::single("hello"))]);
    /// let sink = socket.sink();
    /// pin_mut!(sink);
    /// sink.send_all(&mut source).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn sink(&self) -> impl futures::Sink<Message, Error = Error> + Send + '_ {
        crate::socket::send_sink::MessageSink::new(self, |message| self.send(message))
    }

    /// Non-blocking send.
    ///
    /// Returns `Full(msg)` when outbound admission has no capacity. Native
    /// fan-out (`PUB`, `XPUB`, `RADIO`) requires space in every active internal
    /// lane before publishing anywhere, even with lossy subscriber policies.
    /// Slow subscribers can still drop messages after admission. Ordinary
    /// [`Self::send`] also drops at full internal lanes for lossy fan-out.
    ///
    /// For native round-robin sockets, a connect-side pre-ready pipe counts as
    /// an outbound buffer. `try_send()` can therefore succeed before any peer
    /// is ready. Bound no-peer sockets return `Full`.
    ///
    /// To wait for internal admission, retain the returned message and retry:
    ///
    /// ```no_run
    /// # use omq_tokio::{Message, Socket, TrySendError};
    /// # async fn submit(socket: &Socket, mut message: Message) -> Result<(), TrySendError> {
    /// loop {
    ///     match socket.try_send(message) {
    ///         Err(TrySendError::Full(returned)) => message = returned,
    ///         result => return result,
    ///     }
    ///     socket.wait_send_ready().await;
    /// }
    /// # }
    /// ```
    #[inline]
    pub fn try_send(&self, msg: Message) -> core::result::Result<(), TrySendError> {
        match self.inner.socket_type {
            SocketType::Req => {
                if !self.inner.shared.req_awaiting_reply.claim() {
                    return Err(TrySendError::Error(Error::Protocol(
                        "REQ socket must receive a reply before sending again".into(),
                    )));
                }

                self.drop_old_replies();
                let msg = self.inner.shared.req_awaiting_reply.envelope(msg);
                let result = self
                    .send_submitter
                    .try_send_request(msg, &self.inner.shared.req_awaiting_reply);

                if result.is_err() {
                    self.inner.shared.req_awaiting_reply.clear();
                }

                match result {
                    Err(TrySendError::Full(mut returned)) => {
                        // Full returns the original application message so
                        // retrying never prepends a second REQ envelope.
                        let request = &self.inner.shared.req_awaiting_reply;
                        let _ = request.take_envelope(&mut returned);

                        Err(TrySendError::Full(returned))
                    }
                    other => other,
                }
            }
            SocketType::Rep => {
                let request = self.inner.rep_current.lock().expect("rep identity").take();
                let Some((peer_id, envelope)) = request else {
                    return Err(TrySendError::Error(rep_send_without_request()));
                };

                self.send_submitter.send_rep(peer_id, &envelope, msg)
            }
            SocketType::Server => self.send_submitter.try_send_server(msg),
            SocketType::XSub => self.try_send_upstream(msg),
            _ => {
                check_pre_send_frame_count(self.inner.socket_type, &msg)
                    .map_err(TrySendError::Error)?;
                self.send_submitter.try_send(msg)
            }
        }
    }

    /// Immediate attempt for ordinary blocking sends. Their fan-out policy
    /// applies at internal lanes too, independently of native `try_send` admission.
    pub(crate) fn try_send_for_send(&self, msg: Message) -> core::result::Result<(), TrySendError> {
        if let crate::routing::SendSubmitter::FanOut(sender) = &self.send_submitter {
            check_pre_send_frame_count(self.inner.socket_type, &msg)
                .map_err(TrySendError::Error)?;
            sender.try_send_for_send(msg)
        } else {
            self.try_send(msg)
        }
    }

    /// Try to send up to `max` messages from `messages` without blocking.
    ///
    /// Successfully submitted messages are removed from the front of
    /// `messages`. If the socket is full before any message is submitted,
    /// the first unsent message is returned in [`TrySendError::Full`].
    pub fn try_send_many(
        &self,
        messages: &mut VecDeque<Message>,
        max: usize,
    ) -> core::result::Result<usize, TrySendError> {
        let max = max.min(messages.len());
        if max == 0 {
            return Ok(0);
        }

        match self.inner.socket_type {
            SocketType::Push | SocketType::Scatter => {
                let max = max.min(omq_proto::flow::DrainBudget::WORKER.remaining_msgs());
                let max = if self.inner.socket_type == SocketType::Scatter {
                    messages
                        .iter()
                        .take(max)
                        .position(|message| message.len() != 1)
                        .unwrap_or(max)
                } else {
                    max
                };

                if max == 0 {
                    // Report an invalid front message through the scalar check.
                    // A valid prefix is submitted first, subject to normal HWM.
                    return messages
                        .pop_front()
                        .map_or(Ok(0), |message| self.try_send(message).map(|()| 1));
                }

                self.inner.send_submitter.try_send_many(messages, max)
            }
            _ => {
                let mut sent = 0usize;
                while sent < max {
                    let Some(msg) = messages.pop_front() else {
                        break;
                    };

                    match self.try_send(msg) {
                        Ok(()) => sent += 1,
                        Err(TrySendError::Full(returned)) => {
                            messages.push_front(returned);
                            if sent > 0 {
                                return Ok(sent);
                            }

                            let msg = messages.pop_front().expect("returned message present");
                            return Err(TrySendError::Full(msg));
                        }
                        Err(error) => return Err(error),
                    }
                }

                Ok(sent)
            }
        }
    }

    /// Whether [`Self::try_send`] would accept a message now.
    ///
    /// `REQ` is writable once it has received its reply, `REP` while a request
    /// awaits its reply. Round-robin and
    /// exclusive types are writable while a peer queue has space. `ROUTER`
    /// is writable unless `router_mandatory` is set and every peer is full.
    /// `SERVER`, `PEER`, and `STREAM` always report writable. Native fan-out
    /// requires space in every active internal lane; `xpub_nodrop` additionally
    /// requires fallback peer capacity. These checks precede topic matching.
    /// Receive-only types are never writable. After close, sockets
    /// report writable so the next send reports the error.
    ///
    /// Another handle can take the space before this handle sends. C and
    /// Python compatibility sockets retain libzmq's lossy fan-out writability.
    pub fn send_ready(&self) -> bool {
        match self.inner.socket_type {
            SocketType::Req => {
                self.inner.shared.req_awaiting_reply.admits_request()
                    && self.send_submitter.send_ready()
            }
            SocketType::Rep => self.has_request(),
            SocketType::XSub => {
                let commands = &self.inner.cmd_tx;
                commands.is_closed()
                    || (commands.capacity() > 0 && self.refused_topics().is_relieved())
            }
            _ => self.send_submitter.send_ready(),
        }
    }

    /// Wait until [`Self::send_ready`] is true.
    ///
    /// Completes when readiness was observed; another handle can take the
    /// space before this one sends. Never completes for receive-only types,
    /// or for a `REP` socket that had no request to answer when called.
    pub async fn wait_send_ready(&self) {
        match self.inner.socket_type {
            SocketType::Req => loop {
                self.inner.shared.req_awaiting_reply.wait_cleared().await;
                self.send_submitter.wait_send_ready().await;

                // A send from another handle may have claimed the reply.
                if self.send_ready() {
                    return;
                }
            },
            SocketType::Rep => {
                if !self.has_request() {
                    std::future::pending::<()>().await;
                }
            }
            SocketType::XSub => {
                let refused = self.refused_topics().clone();
                refused.relieved().await;
                drop(self.inner.cmd_tx.reserve().await);
            }
            _ => self.send_submitter.wait_send_ready().await,
        }
    }

    #[doc(hidden)]
    pub async fn wait_send_progress_for(&self, msg: &Message) {
        if self.inner.socket_type == SocketType::XSub {
            let _ = self.inner.cmd_tx.reserve().await;
            return;
        }

        let routed_peer = match self.inner.socket_type {
            // A reply is sent or lost at once.
            SocketType::Rep => return,
            SocketType::Server => msg
                .routing_id()
                .and_then(|id| id.checked_sub(1))
                .map(u64::from),
            _ => None,
        };

        if let Some(peer_id) = routed_peer {
            self.send_submitter.wait_peer_send_progress(peer_id).await;
            return;
        }

        self.send_submitter.wait_send_progress(msg).await;
    }

    /// libzmq's `ZMQ_XPUB_NODROP`, for the next message on.
    #[doc(hidden)]
    pub fn set_xpub_nodrop(&self, nodrop: bool) {
        self.send_submitter.set_nodrop(nodrop);
    }

    /// libzmq's `ZMQ_ROUTER_MANDATORY`, for the next message on.
    #[doc(hidden)]
    pub fn set_router_mandatory(&self, mandatory: bool) {
        self.send_submitter.set_router_mandatory(mandatory);
    }

    /// No message that a REQ has received by now answers its next request. Its
    /// peer can send several replies, or one after a relaxed REQ gave up.
    #[inline]
    fn drop_old_replies(&self) {
        if self.inner.recv_rx.may_have_message() {
            while self.inner.recv_rx.try_recv().is_ok() {}
        }
    }

    /// Whether a REP holds a request that it has not answered.
    fn has_request(&self) -> bool {
        self.inner
            .rep_current
            .lock()
            .expect("rep identity")
            .is_some()
    }

    /// A subscription, or a message for all publishers, as in libzmq.
    async fn send_upstream(&self, msg: Message) -> Result<()> {
        match upstream_subscription(&msg) {
            Some((true, prefix)) => self.subscribe(prefix).await,
            Some((false, prefix)) => self.unsubscribe(prefix).await,
            None => {
                let command = SocketCommand::SendUpstream(msg);
                let sent = self.inner.cmd_tx.send(command).await;
                sent.map_err(|_| Error::Closed)
            }
        }
    }

    fn try_send_upstream(&self, msg: Message) -> core::result::Result<(), TrySendError> {
        let (ack, _rx) = oneshot::channel();
        let command = match upstream_subscription(&msg) {
            Some((true, prefix)) => SocketCommand::Subscribe { prefix, ack },
            Some((false, prefix)) => SocketCommand::Unsubscribe { prefix, ack },
            None => SocketCommand::SendUpstream(msg.clone()),
        };

        match self.inner.cmd_tx.try_send(command) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(TrySendError::Full(msg)),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(TrySendError::Closed),
        }
    }
}

/// The prefix that a message sent on XSUB subscribes to (`true`, a single
/// frame with a leading 0x01) or unsubscribes from (`false`, 0x00).
fn upstream_subscription(msg: &Message) -> Option<(bool, Bytes)> {
    if msg.len() != 1 {
        return None;
    }

    let part = msg.part_bytes(0)?;
    let (&tag, prefix) = part.split_first()?;
    matches!(tag, 0x00 | 0x01).then(|| (tag == 0x01, Bytes::copy_from_slice(prefix)))
}

/// REQ alternation and the connection selected for the outstanding request.
/// A pending connect route resolves to one connection when its handshake is
/// admitted. Replies retain that connection ID through binding receive queues.
#[derive(Debug, Default)]
pub(crate) struct ReqAwaitingReply {
    awaiting: AtomicBool,
    waiters: AtomicUsize,
    cleared: crate::engine::signal::StateSignal,
    routes: Mutex<ReqRoutes>,
    /// A new request may replace the open one.
    relaxed: AtomicBool,
    /// Requests carry an ID, which their reply has to repeat.
    correlate: AtomicBool,
    request_id: AtomicU32,
}

#[derive(Debug, Default)]
struct ReqRoutes {
    connected: HashMap<u64, u64>,
    selected: Option<ReqReplySource>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReqReplySource {
    Pending(u64),
    Connected(u64),
}

impl ReqAwaitingReply {
    fn is_set(&self) -> bool {
        self.awaiting.load(Ordering::Acquire)
    }

    /// The source stays selected when its peer goes: a reply may be queued.
    pub(crate) fn expects_reply(&self) -> bool {
        self.is_set() || self.routes.lock().expect("REQ routes").selected.is_some()
    }

    pub(crate) fn admits_request(&self) -> bool {
        !self.is_set() || self.is_relaxed()
    }

    pub(crate) fn is_relaxed(&self) -> bool {
        self.relaxed.load(Ordering::Relaxed)
    }

    pub(crate) fn set_rules(&self, relaxed: bool, correlate: bool) {
        self.relaxed.store(relaxed, Ordering::Relaxed);
        if !self.correlate.swap(correlate, Ordering::Relaxed) && correlate {
            // Late replies to a socket of the past must not fit by accident.
            self.request_id.store(rand::random(), Ordering::Relaxed);
        }
    }

    /// The request as it goes on the wire: an ID if requested, an empty frame
    /// and the body.
    fn envelope(&self, body: Message) -> Message {
        let message = Message::with_prefix(Bytes::new(), body);
        if !self.correlate.load(Ordering::Relaxed) {
            return message;
        }
        let id = self.request_id.fetch_add(1, Ordering::Relaxed);
        let id = id.wrapping_add(1);
        Message::with_prefix(Bytes::copy_from_slice(&id.to_ne_bytes()), message)
    }

    /// Remove the envelope of a request or a reply. `None` when it is not that
    /// of the last request.
    pub(crate) fn take_envelope(&self, message: &mut Message) -> Option<()> {
        if self.correlate.load(Ordering::Relaxed) {
            let id = self.request_id.load(Ordering::Relaxed).to_ne_bytes();
            if message.len() < 2 || message.pop_front()? != id[..] {
                return None;
            }
        }
        (message.len() >= 2 && message.pop_front()?.is_empty()).then_some(())
    }

    fn claim(&self) -> bool {
        let mut routes = self.routes.lock().expect("REQ routes");
        let claimed = self
            .awaiting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            || self.relaxed.load(Ordering::Relaxed);

        if claimed {
            routes.selected = None;
        }

        claimed
    }

    pub(crate) fn select_route(
        &self,
        send: impl FnOnce() -> core::result::Result<u64, TrySendError>,
    ) -> core::result::Result<(), TrySendError> {
        let _later = DropLater::begin();
        // Keep receive admission behind route publication, even when an
        // inproc peer replies on another application thread immediately.
        let mut routes = self.routes.lock().expect("REQ routes");
        let route_id = send()?;

        routes.selected = Some(
            routes
                .connected
                .get(&route_id)
                .map_or(ReqReplySource::Pending(route_id), |peer_id| {
                    ReqReplySource::Connected(*peer_id)
                }),
        );

        Ok(())
    }

    pub(crate) fn peer_connected(&self, route_id: u64, peer_id: u64) {
        let mut routes = self.routes.lock().expect("REQ routes");
        routes.connected.insert(route_id, peer_id);

        if routes.selected == Some(ReqReplySource::Pending(route_id)) {
            routes.selected = Some(ReqReplySource::Connected(peer_id));
        }
    }

    pub(crate) fn peer_disconnected(&self, route_id: u64, peer_id: u64) {
        let mut routes = self.routes.lock().expect("REQ routes");
        if routes.connected.get(&route_id) == Some(&peer_id) {
            routes.connected.remove(&route_id);
        }

        // A request still queued on the route waits for the redial. When the
        // route drops its queue instead, `route_removed` ends the wait.
        if matches!(routes.selected, Some(ReqReplySource::Connected(id)) if id == peer_id) {
            // A queued reply remains receivable after disconnect. A new
            // request replaces this source and rejects the old queued reply.
            self.clear_awaiting();
        }
    }

    /// A lost connection left the request in its route's queue. The reply
    /// comes from the route's next connection.
    pub(crate) fn request_returned(&self, route_id: u64, peer_id: u64) {
        let mut routes = self.routes.lock().expect("REQ routes");
        if routes.selected == Some(ReqReplySource::Connected(peer_id)) {
            routes.selected = Some(ReqReplySource::Pending(route_id));
        }
    }

    /// A connect route's queue moved to the route that redials it.
    pub(crate) fn route_moved(&self, from: u64, to: u64) {
        let mut routes = self.routes.lock().expect("REQ routes");
        if routes.selected == Some(ReqReplySource::Pending(from)) {
            routes.selected = Some(ReqReplySource::Pending(to));
        }
    }

    /// A removed connect route never delivers its queued request.
    pub(crate) fn route_removed(&self, route_id: u64) {
        let routes = self.routes.lock().expect("REQ routes");
        if routes.selected == Some(ReqReplySource::Pending(route_id)) {
            self.clear_awaiting();
        }
    }

    pub(crate) fn accept_reply(&self, peer_id: u64) -> bool {
        let mut routes = self.routes.lock().expect("REQ routes");
        if routes.selected != Some(ReqReplySource::Connected(peer_id)) {
            return false;
        }

        routes.selected = None;
        self.clear_awaiting();
        true
    }

    pub(crate) fn clear(&self) {
        let mut routes = self.routes.lock().expect("REQ routes");
        routes.selected = None;
        self.clear_awaiting();
    }

    fn clear_awaiting(&self) {
        // Pairs with `wait_cleared`: either it sees the flag clear or this
        // sees its waiter count.
        self.awaiting.store(false, Ordering::SeqCst);

        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.cleared.notify_changed();
        }
    }

    async fn wait_cleared(&self) {
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&self.waiters);

        loop {
            let seen = self.cleared.generation();
            if !self.awaiting.load(Ordering::SeqCst) || self.relaxed.load(Ordering::Relaxed) {
                return;
            }

            self.cleared.changed_after(seen).await;
        }
    }
}

/// Clears the REQ alternation claim unless the request was sent.
struct ReqSendClaim<'a> {
    awaiting_reply: &'a ReqAwaitingReply,
    sent: bool,
}

impl Drop for ReqSendClaim<'_> {
    fn drop(&mut self) {
        if !self.sent {
            self.awaiting_reply.clear();
        }
    }
}

fn rep_send_without_request() -> Error {
    Error::Protocol("REP socket must receive a request before replying".into())
}

/// Validate frame count for socket types that enforce a fixed count but whose
/// `TypeState::pre_send` has no mutable side effects. This mirrors the check
/// inside `TypeState::pre_send` for the relevant types so the actor-bypass
/// send path still surfaces the same protocol errors.
#[inline]
fn check_pre_send_frame_count(t: SocketType, msg: &Message) -> Result<()> {
    match t {
        SocketType::Client | SocketType::Scatter | SocketType::Gather | SocketType::Channel
            if msg.len() != 1 =>
        {
            Err(wrong_frame_count(t, msg.len()))
        }
        SocketType::Stream if msg.len() != 2 => Err(wrong_frame_count(t, msg.len())),
        _ => Ok(()),
    }
}

#[cold]
fn wrong_frame_count(t: SocketType, frames: usize) -> Error {
    Error::Protocol(if t == SocketType::Stream {
        "STREAM socket requires [routing_id, body] (2 parts)".into()
    } else {
        format!("{t:?} socket requires single-part messages (got {frames})")
    })
}

#[cfg(test)]
mod tests;
