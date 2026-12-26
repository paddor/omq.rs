//! In-process transport.
//!
//! `inproc://name` endpoints are resolved via the owning context's
//! registry. Unlike TCP/IPC, **inproc skips the ZMTP codec
//! entirely** - both ends are in the same process, so we exchange
//! parsed `Message` values directly. The peer's socket type and
//! identity are exchanged during connect, not over the wire, so the
//! synthesized handshake completes immediately.
//!
//! Direct message paths use one `yring` per direction. The sending socket
//! pushes from the calling thread and the receiving socket drains it
//! from its own `recv`, so no task runs in between. The ring holds the
//! sender's `Options::send_hwm` plus the receiver's `Options::recv_hwm`
//! messages. Separate Coordinated fanring lanes carry commands (SUBSCRIBE,
//! JOIN, ...) and messages for socket types that still route through their
//! peer task. Settle marks follow commands on their lane, so `connect`,
//! `subscribe` and `join` can wait until the peer applied them. Registry
//! requests retain their multi-producer Tokio queue.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex as ParkingMutex;

use omq_proto::Message;

use crate::engine::drop_later::DropLater;
use crate::engine::send_pipe::SendPreparation;
use crate::engine::signal::{StateSignal, stable_generation};
use crate::engine::{RecvSink, Refused, SendPipeConsumer, SendPipeError, SendPipeLease};

mod registry;
mod relay;
mod settle;

pub use registry::{DEFAULT_INPROC_HWM, InprocConn, InprocListener, InprocRegistry};
pub(crate) use registry::{bind, connect, standalone_registry};
pub(crate) use relay::RelayControl;
#[cfg(test)]
pub(crate) use relay::relay_channel;
pub use relay::{RelayReceiver, RelaySender};
pub(crate) use settle::{ConnectSettle, InprocSettle, SettleGuard, SettleWaiter};

/// What one socket tells its inproc peers at connect time.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RecvConfig {
    /// The peer's send path may push into this socket's receive ring
    /// from its own threads.
    pub direct: bool,
    /// This socket's send HWM. The peer adds it to its receive HWM to
    /// size the ring for this socket's sends.
    pub send_hwm: usize,
    /// This socket's receive HWM.
    pub recv_hwm: usize,
    /// This socket keeps only the latest message it did not send yet.
    pub conflate: bool,
}

impl RecvConfig {
    /// Lanes for what this socket relays to a peer. With conflate, messages
    /// wait in its send pipe, where a later one replaces them.
    fn relay(&self) -> (RelaySender, RelayReceiver) {
        let messages = if self.conflate { 1 } else { DEFAULT_INPROC_HWM };
        relay::relay_lanes(DEFAULT_INPROC_HWM, messages)
    }
}

/// One connection's entry into the receiving socket's queue.
///
/// The receiving socket opens the port with the sink for this connection.
/// The peer's send path then delivers from the calling thread, with no
/// task on either side in between.
pub(crate) struct InprocPort {
    state: ParkingMutex<PortState>,
    /// The receiving socket closed while its queue was full.
    abandoned: AtomicBool,
    /// The receiving socket keeps only the latest message, so that a send can
    /// drop an older one.
    conflates: AtomicBool,
    /// Notified when the port opens, is abandoned, or closes.
    changed: Arc<StateSignal>,
}

enum PortState {
    Pending(Early),
    Open(Box<OpenPort>),
    Closed(Remains),
}

/// What a closed port held. A sender can be the one to close it, and holds
/// locks then. Dropping a message can run code of the application, so that is
/// left to [`InprocPort::close`] on the receiving side.
#[derive(Default)]
struct Remains {
    _port: Option<Box<OpenPort>>,
    _refused: Vec<Message>,
}

impl PortState {
    fn take_early(&mut self) -> Early {
        match self {
            Self::Pending(early) => std::mem::take(early),
            _ => Early::default(),
        }
    }
}

/// Messages for a port that is not open yet. Only a sender that loses what a
/// peer does not take has room here, see [`InprocPort::hold_early`].
#[derive(Default)]
struct Early {
    messages: VecDeque<Message>,
    capacity: usize,
}

impl Early {
    fn has_room(&self) -> bool {
        self.messages.len() < self.capacity
    }

    #[cold]
    #[inline(never)]
    fn hold(&mut self, msg: Message) -> std::result::Result<(), SendPipeError> {
        if !self.has_room() {
            return Err(SendPipeError::Full(msg));
        }

        self.messages.push_back(msg);
        Ok(())
    }

    /// Deliver in order what the opened port takes. The rest stays here. False
    /// if the receiver ends the connection.
    #[cold]
    #[inline(never)]
    fn deliver(&mut self, open: &mut OpenPort) -> bool {
        while let Some(msg) = self.messages.pop_front() {
            if open.refuses(&msg) {
                self.messages.push_front(msg);
                return false;
            }

            match open.deliver::<false>(msg, &mut false) {
                Ok(()) => {}
                Err(Refused::Full(msg)) => {
                    self.messages.push_front(msg);
                    return true;
                }
                Err(Refused::Closed(msg)) => {
                    self.messages.extend(msg);
                    return false;
                }
            }
        }

        true
    }
}

/// Receive-side state installed when the receiving peer becomes ready.
pub(crate) struct OpenPort {
    pub(crate) sink: RecvSink,
    /// ROUTER receive: identity frame prepended to every message.
    pub(crate) identity: Option<omq_proto::Identity>,
    pub(crate) max_message_size: Option<usize>,
    /// Cancels the receiving peer after a protocol violation.
    pub(crate) cancel: tokio_util::sync::CancellationToken,
}

impl OpenPort {
    /// Whether the message breaks the size limit. The receiver then drops the
    /// connection and the message with it.
    #[inline]
    fn refuses(&self, msg: &Message) -> bool {
        let refused = self
            .max_message_size
            .is_some_and(|max| msg.max_message_size_len() > max);

        if refused {
            self.cancel.cancel();
        }

        refused
    }

    #[expect(clippy::inline_always, reason = "Measured scalar inproc sends")]
    #[inline(always)]
    fn deliver<const DEFERRED: bool>(
        &mut self,
        msg: Message,
        pending: &mut bool,
    ) -> std::result::Result<(), Refused> {
        let prefixed = self.identity.is_some();
        let msg = match &self.identity {
            Some(identity) => Message::with_identity(identity.clone(), msg),
            None => msg,
        };

        let delivered = if DEFERRED {
            self.sink.try_deliver_deferred(msg, pending)
        } else {
            self.sink.try_deliver(msg)
        };

        delivered.map_err(|error| match error {
            Refused::Full(mut msg) if prefixed => {
                msg.pop_front_payload();
                Refused::Full(msg)
            }
            error => error,
        })
    }
}

impl std::fmt::Debug for InprocPort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &*self.state.lock() {
            PortState::Pending(_) => "pending",
            PortState::Open(_) => "open",
            PortState::Closed(_) => "closed",
        };

        f.debug_struct("InprocPort")
            .field("state", &state)
            .finish_non_exhaustive()
    }
}

impl InprocPort {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: ParkingMutex::new(PortState::Pending(Early::default())),
            abandoned: AtomicBool::new(false),
            conflates: AtomicBool::new(false),
            changed: Arc::new(StateSignal::new()),
        })
    }

    /// Tell the port what its receiving socket does, before its first message.
    fn set_conflates(&self, conflates: bool) {
        // Relaxed: whoever gets the port later synchronizes with this side.
        self.conflates.store(conflates, Ordering::Relaxed);
    }

    /// Whether a send can drop an older message, for which the sender needs a
    /// [`DropLater`] around its locks.
    fn conflates(&self) -> bool {
        self.conflates.load(Ordering::Relaxed)
    }

    /// Hold up to `capacity` messages until the port opens. Each side of a
    /// connection becomes ready on its own, so this side can send before the
    /// peer opened the port. Most senders keep a refused message and try
    /// again. A ROUTER that is not mandatory would drop it.
    pub(crate) fn hold_early(&self, capacity: usize) {
        if let PortState::Pending(early) = &mut *self.state.lock() {
            early.capacity = capacity;
        }
    }

    /// Start accepting messages, the early ones first. A port that already
    /// closed stays closed.
    pub(crate) fn open(&self, open: OpenPort) {
        let _later = DropLater::begin();
        let mut state = self.state.lock();
        let mut early = state.take_early();
        if matches!(*state, PortState::Pending(_)) {
            let mut open = Box::new(open);
            let stays_open = early.deliver(&mut open);
            *state = PortState::Open(open);

            if !stays_open {
                self.close_locked(&mut state, None);
            }
        }

        drop(state);
        self.changed.notify_changed();
        // Payload owners may send again when dropped, so not under the lock.
        drop(early);
    }

    /// The receiving side ends the connection. Not to be called with locks: it
    /// drops the messages that nobody receives any more.
    pub(crate) fn close(&self) {
        drop(self.end());
    }

    /// [`Self::close`], but the caller drops the rest.
    fn end(&self) -> (Early, PortState) {
        let mut state = self.state.lock();
        let early = state.take_early();
        self.close_locked(&mut state, None);
        let closed = PortState::Closed(Remains::default());
        (early, std::mem::replace(&mut *state, closed))
    }

    /// Close the port, and drop nothing.
    #[cold]
    fn close_locked(&self, state: &mut PortState, refused: Option<Message>) {
        let port = match std::mem::replace(state, PortState::Closed(Remains::default())) {
            PortState::Open(mut open) => {
                open.sink.flush_delivery(&mut true);
                if let Some(space) = open.sink.direct_space() {
                    space.notify_changed();
                }

                Some(open)
            }
            PortState::Closed(remains) => {
                *state = PortState::Closed(remains);
                return;
            }
            PortState::Pending(_) => None,
        };

        *state = PortState::Closed(Remains {
            _port: port,
            _refused: refused.into_iter().collect(),
        });
        self.changed.notify_changed();
    }

    pub(crate) fn is_closed(&self) -> bool {
        matches!(*self.state.lock(), PortState::Closed(_))
    }

    /// Wait until the receiving socket opened or closed the port.
    pub(crate) async fn decided(&self) {
        let pending = || matches!(*self.state.lock(), PortState::Pending(_));
        while pending() {
            self.changed.wait_until(|| !pending()).await;
        }
    }

    /// The receiving socket closed, and the queue behind this port is full.
    pub(crate) fn abandon(&self) {
        // Relaxed: the signal orders the flag for whoever waits in `left`.
        if !self.abandoned.swap(true, Ordering::Relaxed) {
            self.changed.notify_changed();
        }
    }

    /// Wait until the port closes or is abandoned.
    pub(crate) async fn left(&self) {
        let left = || self.abandoned.load(Ordering::Relaxed) || self.is_closed();
        while !left() {
            self.changed.wait_until(left).await;
        }
    }

    /// Deliver one message into the receiving socket's queue.
    pub(crate) fn try_send(&self, msg: Message) -> std::result::Result<(), SendPipeError> {
        self.try_send_inner::<false>(msg, &mut false)
    }

    fn try_send_inner<const DEFERRED: bool>(
        &self,
        msg: Message,
        pending: &mut bool,
    ) -> std::result::Result<(), SendPipeError> {
        let _later = self.conflates().then(DropLater::begin);
        let mut state = self.state.lock();
        let open = match &mut *state {
            PortState::Pending(early) => return early.hold(msg),
            PortState::Closed(_) => return Err(SendPipeError::Closed(msg)),
            PortState::Open(open) => open,
        };

        if open.refuses(&msg) {
            self.close_locked(&mut state, Some(msg));
            return Ok(());
        }

        match open.deliver::<DEFERRED>(msg, pending) {
            Ok(()) => Ok(()),
            Err(Refused::Full(msg)) => Err(SendPipeError::Full(msg)),
            Err(Refused::Closed(msg)) => {
                // The receiving socket closed its queue. The message is
                // lost like any other message queued behind the closure.
                self.close_locked(&mut state, msg);

                Ok(())
            }
        }
    }

    fn flush_deferred(&self, pending: &mut bool) {
        if !*pending {
            return;
        }

        if let PortState::Open(open) = &mut *self.state.lock() {
            open.sink.flush_delivery(pending);
        }

        *pending = false;
    }

    /// Whether a send can make progress now. A closed port reports `true`
    /// so a waiting sender retries and observes the closure.
    pub(crate) fn has_space(&self) -> bool {
        self.admission() != Admission::Full
    }

    /// What a send would run into right now, in one lock.
    pub(crate) fn admission(&self) -> Admission {
        let mut state = self.state.lock();
        let open = match &mut *state {
            PortState::Pending(early) if early.has_room() => return Admission::Ready,
            PortState::Pending(_) => return Admission::Full,
            PortState::Closed(_) => return Admission::Closed,
            PortState::Open(open) => open,
        };

        if open.sink.direct_is_closed() {
            // The receiving socket closes its queue before its port. Close the
            // port now, so that nobody waits for space or sends behind it.
            self.close_locked(&mut state, None);
            Admission::Closed
        } else if open.sink.direct_has_space() {
            Admission::Ready
        } else {
            Admission::Full
        }
    }

    /// Signal that changes when a retry can make progress.
    pub(crate) fn space(&self) -> Arc<StateSignal> {
        match &mut *self.state.lock() {
            PortState::Open(open) => open
                .sink
                .direct_space()
                .unwrap_or_else(|| self.changed.clone()),
            _ => self.changed.clone(),
        }
    }

    /// [`Self::space`] with the generation to wait from. Opening switches
    /// from `changed` to the sink's signal.
    pub(crate) fn space_since(&self) -> (Arc<StateSignal>, u64) {
        stable_generation(|| self.space())
    }
}

/// Outcome a send would have right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    Ready,
    Full,
    Closed,
}

/// Send half of a direct inproc route.
///
/// Every send pushes into the connection's ring, which the peer socket
/// drains on its own threads. Messages left in a connect-side pipe from
/// before the peer was ready are moved into the ring first, in order.
#[derive(Debug, Clone)]
pub(crate) struct InprocSender {
    inner: Arc<SenderInner>,
}

#[derive(Debug)]
struct SenderInner {
    port: Arc<InprocPort>,
    backlog: ParkingMutex<Backlog>,
    close_progress: OnceLock<Arc<StateSignal>>,
    /// True until the connect-side pipe is empty. Written under the
    /// backlog lock; the send fast path reads it without the lock.
    backlog_pending: AtomicBool,
}

#[derive(Debug)]
struct Backlog {
    /// On loan from the connect route. What the peer did not take goes back.
    pre_ready: SendPipeLease,
    /// Message taken from `pre_ready` that the ring did not accept yet.
    stalled: Option<Message>,
    batch: Vec<Message>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flush {
    Done,
    Stalled,
    Closed,
}

impl InprocSender {
    /// Watch for the end of the backlog. The caller checks for one afterward.
    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        let existing = self.inner.close_progress.get_or_init(|| progress.clone());
        debug_assert!(Arc::ptr_eq(existing, progress));
        // With a fence on both sides, either the caller sees the backlog
        // cleared or `notify_close_progress` sees the signal.
        fence(Ordering::SeqCst);
    }

    /// Call after clearing `backlog_pending`.
    fn notify_close_progress(&self) {
        fence(Ordering::SeqCst);
        if let Some(progress) = self.inner.close_progress.get() {
            progress.notify_changed();
        }
    }

    pub(crate) fn new(port: Arc<InprocPort>, pre_ready: SendPipeLease) -> Self {
        Self {
            inner: Arc::new(SenderInner {
                port,
                close_progress: OnceLock::new(),
                backlog_pending: AtomicBool::new(pre_ready.get().is_some()),
                backlog: ParkingMutex::new(Backlog {
                    pre_ready,
                    stalled: None,
                    batch: Vec::new(),
                }),
            }),
        }
    }

    pub(crate) fn try_send_prepared(
        &self,
        msg: Message,
        preparation: SendPreparation,
    ) -> std::result::Result<(), SendPipeError> {
        let mut msg = self.after_backlog(msg)?;
        if !matches!(preparation, SendPreparation::StripIdentity) {
            return self.inner.port.try_send(msg);
        }

        let Some(identity) = msg.pop_front_payload() else {
            return self.inner.port.try_send(msg);
        };

        // The caller gets the routed message back when it was not admitted.
        let restore = |msg| Message::with_prefix(identity.as_bytes(), msg);
        self.inner.port.try_send(msg).map_err(|error| match error {
            SendPipeError::Full(msg) => SendPipeError::Full(restore(msg)),
            SendPipeError::Closed(msg) => SendPipeError::Closed(restore(msg)),
            #[cfg(feature = "dart")]
            SendPipeError::Invalid(error) => SendPipeError::Invalid(error),
        })
    }

    pub(crate) fn try_send_deferred(
        &self,
        msg: Message,
        pending: &mut bool,
    ) -> std::result::Result<(), SendPipeError> {
        let msg = self.after_backlog(msg)?;
        self.inner.port.try_send_inner::<true>(msg, pending)
    }

    pub(crate) fn flush_deferred(&self, pending: &mut bool) {
        self.inner.port.flush_deferred(pending);
    }

    #[inline]
    fn after_backlog(&self, msg: Message) -> std::result::Result<Message, SendPipeError> {
        if self.has_backlog() {
            match self.flush_backlog() {
                Flush::Done => {}
                Flush::Stalled => return Err(SendPipeError::Full(msg)),
                Flush::Closed => return Err(SendPipeError::Closed(msg)),
            }
        }

        Ok(msg)
    }

    fn has_backlog(&self) -> bool {
        self.inner.backlog_pending.load(Ordering::Acquire)
    }

    /// Move the connect-side backlog into the ring. The owning send
    /// strategy stops writing to that pipe before this sender is used,
    /// so an empty pipe is final.
    fn flush_backlog(&self) -> Flush {
        let _later = DropLater::begin();
        let mut backlog = self.inner.backlog.lock();
        loop {
            if backlog.stalled.is_none()
                && let Some(end) = self.take_from_backlog(&mut backlog)
            {
                return end;
            }

            if let Some(msg) = backlog.stalled.take() {
                match self.inner.port.try_send(msg) {
                    #[cfg(feature = "dart")]
                    Err(SendPipeError::Invalid(_)) => unreachable!("inproc has no DART validator"),
                    Ok(()) => {}
                    Err(SendPipeError::Full(msg)) => {
                        backlog.stalled = Some(msg);
                        return Flush::Stalled;
                    }
                    Err(SendPipeError::Closed(msg)) => {
                        backlog.stalled = Some(msg);
                        return Flush::Closed;
                    }
                }
            }
        }
    }

    /// Move what fits of the connect-side backlog into the ring now.
    pub(crate) fn move_backlog(&self) {
        if self.has_backlog() {
            let _ = self.flush_backlog();
        }
    }

    /// Take the next message into `stalled`, or say why there is none. A
    /// message cannot go back into the pipe, so it leaves only when the ring
    /// is open and has space. `Some` ends the flush.
    fn take_from_backlog(&self, backlog: &mut Backlog) -> Option<Flush> {
        let empty = backlog
            .pre_ready
            .get()
            .is_none_or(SendPipeConsumer::is_empty);
        if empty {
            drop(self.end_backlog(backlog));
            // Admission counted the backlog as full. Senders waiting on
            // this route's space must see that it cleared.
            self.inner.port.space().notify_changed();

            return Some(Flush::Done);
        }

        match self.inner.port.admission() {
            Admission::Ready => {}
            Admission::Full => return Some(Flush::Stalled),
            Admission::Closed => return Some(Flush::Closed),
        }

        let Backlog {
            pre_ready, batch, ..
        } = backlog;
        if let Some(consumer) = pre_ready.get_mut() {
            consumer.drain_into(batch, 1, usize::MAX);
        }

        backlog.stalled = backlog.batch.pop();
        None
    }

    /// Without the lease, the connect-side pipe goes back to its route.
    fn end_backlog(&self, backlog: &mut Backlog) -> SendPipeLease {
        let lease = std::mem::take(&mut backlog.pre_ready);
        self.inner.backlog_pending.store(false, Ordering::Release);
        self.notify_close_progress();
        lease
    }

    /// End a lost connection's claim on the messages it did not deliver. They
    /// go back to the connect route. The port closes first, so that no later
    /// message can overtake them. Not to be called with locks, as
    /// [`InprocPort::close`].
    pub(crate) fn return_backlog(&self) {
        let mut backlog = self.inner.backlog.lock();
        if self.has_backlog() {
            let port = self.inner.port.end();
            let ended = (self.end_backlog(&mut backlog), backlog.stalled.take());
            drop(backlog);
            drop((port, ended));
        }
    }

    /// Deliver the connect-side backlog, waiting for the ring to open.
    pub(crate) async fn deliver_backlog(&self) {
        while self.has_backlog() {
            let (space, seen) = self.inner.port.space_since();

            match self.flush_backlog() {
                Flush::Done => return,
                Flush::Stalled => {}
                // A sender that finds the port closed leaves this to others.
                Flush::Closed => return self.return_backlog(),
            }

            space.changed_after(seen).await;
        }
    }

    pub(crate) fn is_alive(&self) -> bool {
        !self.inner.port.is_closed()
    }

    /// No accepted message is waiting on the sending side.
    pub(crate) fn is_empty(&self) -> bool {
        !self.has_backlog()
    }

    /// Whether a send can drop an older message, see [`DropLater`].
    pub(crate) fn discards(&self) -> bool {
        self.inner.port.conflates()
    }

    /// Whether a send can make progress now.
    pub(crate) fn has_space(&self) -> bool {
        self.inner.port.has_space()
    }

    /// What a send would run into right now. A pending backlog counts
    /// as full: it goes first.
    pub(crate) fn admission(&self) -> Admission {
        if self.has_backlog() {
            return Admission::Full;
        }

        self.inner.port.admission()
    }

    pub(crate) fn space(&self) -> Arc<StateSignal> {
        self.inner.port.space()
    }

    /// [`Self::space`] with the generation to wait from.
    pub(crate) fn space_since(&self) -> (Arc<StateSignal>, u64) {
        self.inner.port.space_since()
    }

    /// Wait until a send can make progress or the route closed.
    pub(crate) async fn wait_space(&self) {
        loop {
            let (space, seen) = self.space_since();

            if self.has_space() {
                return;
            }

            space.changed_after(seen).await;
        }
    }
}

#[cfg(test)]
mod close_tests;

#[cfg(test)]
mod batch_tests;
#[cfg(test)]
mod early_tests;
#[cfg(test)]
mod registry_tests;
