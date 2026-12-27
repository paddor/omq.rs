//! `zmq_recv`, frame popping, and authenticated receives.

use super::{ZmqIovec, c_int_len};
use crate::consts::ZMQ_DONTWAIT;
use crate::error::{ETERM, c_try, fail};
use crate::notify::NotifyHandle;
use crate::socket::{AuthenticatedMessages, OmqSocket, RecvTurn};
use bytes::Bytes;
use omq_tokio::flow::DrainBudget;
use std::cell::Cell;
use std::ffi::c_int;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Receive one frame, truncating the copy to buffer capacity; return its full length or -1
/// with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_recv(
    sock_ptr: *mut libc::c_void,
    buf: *mut libc::c_void,
    buf_len: usize,
    flags: c_int,
) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let sock = c_try!(unsafe { crate::handle::socket(sock_ptr) });
    if sock.ctx.is_effectively_terminated() {
        return fail(ETERM);
    }

    if buf.is_null() && buf_len > 0 {
        return fail(libc::EFAULT);
    }
    c_try!(crate::socket::materialize_for_io(&sock));

    zmq_recv_impl(&mut sock.recv_turn(), buf, buf_len, flags)
}

/// Unsupported vectored receive entry point; return -1 with ENOTSUP for valid arguments.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_recviov(
    sock_ptr: *mut libc::c_void,
    iov: *mut ZmqIovec,
    count: *mut usize,
    _flags: c_int,
) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    c_try!(unsafe { crate::handle::socket(sock_ptr) });

    if iov.is_null() || count.is_null() {
        return fail(libc::EFAULT);
    }

    fail(crate::error::ENOTSUP)
}

fn zmq_recv_impl(
    turn: &mut RecvTurn<'_>,
    buf: *mut libc::c_void,
    buf_len: usize,
    flags: c_int,
) -> c_int {
    let sock = turn.socket();
    if authenticated_recv_configured(sock) {
        let part = c_try!(pop_recv_frame_with_properties(turn, flags));
        return copy_out(buf, buf_len, &part.frame);
    }

    if !direct_frame_recv(sock) {
        return zmq_recv_via_frame(turn, buf, buf_len, flags);
    }

    c_try!(pop_first_frame(turn, flags, |frame| Ok(copy_out(
        buf,
        buf_len,
        frame.body()
    ))))
}

/// Receive one frame like `zmq_msg_recv` and lend it to `f` with its more
/// flag, without a `zmq_msg_t`. For Rust bindings that link this crate and
/// copy the frame into their own string type.
///
/// # Errors
///
/// Returns the errno that `zmq_msg_recv` would report, also stored for
/// `zmq_errno`: `EAGAIN` when it would block, `ENOTSOCK`, `ETERM`, and so on.
pub fn recv_frame_with<T>(
    socket: *mut libc::c_void,
    flags: c_int,
    f: impl FnOnce(&[u8], bool) -> T,
) -> Result<T, c_int> {
    // SAFETY: callers pass null or a socket handle from this API.
    let received =
        unsafe { crate::handle::socket(socket) }.and_then(|sock| recv_frame_on(&sock, flags, f));
    if let Err(errno) = received {
        crate::error::set_errno(errno);
    }

    received
}

fn recv_frame_on<T>(
    sock: &Arc<OmqSocket>,
    flags: c_int,
    f: impl FnOnce(&[u8], bool) -> T,
) -> Result<T, c_int> {
    if sock.ctx.is_effectively_terminated() {
        return Err(ETERM);
    }

    crate::socket::materialize_for_io(sock)?;
    let turn = &mut sock.recv_turn();
    if matches!(
        sock.socket_type,
        omq_tokio::SocketType::Server | omq_tokio::SocketType::Dish
    ) {
        let part = pop_recv_message_with_metadata(turn, flags)?;
        turn.end();
        return Ok(f(&part.frame, part.more));
    }

    if !direct_frame_recv(sock) {
        let part = pop_recv_frame_with_properties(turn, flags)?;
        turn.end();
        return Ok(f(&part.frame, part.more));
    }

    pop_first_frame(turn, flags, |frame| Ok(f(frame.body(), frame.more)))
}

/// Whether the next frame can be borrowed straight from a ring message: no
/// retained auth properties and no queued multipart frames.
#[inline]
pub(crate) fn direct_frame_recv(sock: &OmqSocket) -> bool {
    !authenticated_recv_configured(sock)
        && !sock
            .recv
            .drain_nonempty
            .load(std::sync::atomic::Ordering::Relaxed)
}

/// The first frame of a ring message. Borrowing avoids a `Bytes` copy of inline
/// payloads.
pub(crate) struct FirstFrame<'a> {
    message: &'a omq_tokio::Message,
    /// Its index in the message.
    start: usize,
    pub(crate) more: bool,
    /// See [`pop_message`].
    pub(crate) properties: Option<Properties>,
}

impl<'a> FirstFrame<'a> {
    #[inline]
    pub(crate) fn new(
        message: &'a omq_tokio::Message,
        start: usize,
        more: bool,
        properties: Option<Properties>,
    ) -> Self {
        Self {
            message,
            start,
            more,
            properties,
        }
    }

    #[inline]
    pub(crate) fn body(&self) -> &[u8] {
        self.message.get(self.start).unwrap_or(&[])
    }

    #[inline]
    pub(crate) fn to_bytes(&self) -> Bytes {
        self.message.part_bytes(self.start).unwrap_or_default()
    }
}

/// Pop one ring message and pass its first frame to `map`. The later frames
/// queue for the following receives. `map` runs without the turn: it may call
/// into the application.
#[inline]
pub(crate) fn pop_first_frame<T>(
    turn: &mut RecvTurn<'_>,
    flags: c_int,
    map: impl FnOnce(FirstFrame<'_>) -> Result<T, c_int>,
) -> Result<T, c_int> {
    pop_message(turn, flags, |turn, message, properties| {
        let sock = turn.socket();
        let start = msg_start_index(sock, &message);
        let more = stash_remaining_parts(sock, &message, start, properties.as_ref())?;
        turn.end();
        map(FirstFrame::new(&message, start, more, properties))
    })
}

/// Fallback for `zmq_recv` when multipart drain is non-empty.
fn zmq_recv_via_frame(
    turn: &mut RecvTurn<'_>,
    buf: *mut libc::c_void,
    buf_len: usize,
    flags: c_int,
) -> c_int {
    let part = c_try!(pop_recv_frame(turn, flags));
    copy_out(buf, buf_len, &part.frame)
}

/// Pop one message from the direct receive rings and `map` it, waiting per
/// `flags` and `ZMQ_RCVTIMEO` while both rings are empty. The message comes with
/// the properties of its peer if the socket keeps them since the wait.
#[inline]
fn pop_message<T>(
    turn: &mut RecvTurn<'_>,
    flags: c_int,
    map: impl FnOnce(&mut RecvTurn<'_>, omq_tokio::Message, Option<Properties>) -> Result<T, c_int>,
) -> Result<T, c_int> {
    let sock = turn.socket();
    let properties = Cell::new(None);
    let try_pop = || {
        // SAFETY: this thread has the receive turn whenever this runs, and
        // nothing else borrows the consumers during this call.
        match unsafe { sock.recv.consumers.get() } {
            Some(consumers) => Ok(try_pop_dual(consumers, sock)),
            None => try_pop_moved(sock, &properties),
        }
    };

    if let Some(message) = try_pop()? {
        return map(turn, message, None);
    }

    let message = block_recv_result(turn, RecvWait::new(sock, flags), try_pop)?;
    map(turn, message, properties.take())
}

type Properties = Arc<omq_tokio::proto::PeerProperties>;

/// The queues of a socket are elsewhere since another thread closed it or gave
/// it a ZAP handler.
#[cold]
fn try_pop_moved(
    sock: &OmqSocket,
    properties: &Cell<Option<Properties>>,
) -> Result<Option<omq_tokio::Message>, c_int> {
    if let Some(errno) = sock.ended() {
        return Err(errno);
    }

    let item = try_recv_authenticated_message(sock)?;
    Ok(item.map(|(message, known)| {
        properties.set(Some(known));
        message
    }))
}

/// Signal the recv pump that space is available in the recv ring after a
/// full-ring pop. Avoid waking the producer on every normal recv.
#[inline]
fn signal_recv_space_if_full(sock: &OmqSocket, released_full_slot: bool) {
    if released_full_slot && let Some(cfg) = sock.recv.sink_config.get() {
        cfg.notify_space();
    }
}

pub(crate) fn authenticated_recv_configured(sock: &OmqSocket) -> bool {
    // SAFETY: the caller has the receive turn.
    unsafe { sock.recv.authenticated.get() }.is_some()
}

pub(crate) fn authenticated_recv_has_data(sock: &OmqSocket) -> bool {
    // SAFETY: the caller has the receive turn.
    let queued = unsafe { sock.recv.authenticated.get() }
        .as_mut()
        .is_some_and(|receiver| !receiver.is_empty());

    // SAFETY: as above.
    queued || !unsafe { sock.recv.authenticated_drain.get() }.is_empty()
}

pub(crate) fn authenticated_recv_has_more(sock: &OmqSocket) -> bool {
    // SAFETY: the caller has the receive turn.
    !unsafe { sock.recv.authenticated_drain.get() }.is_empty()
}

type AuthenticatedMessage = (omq_tokio::Message, Properties);

pub(super) fn try_recv_authenticated_message(
    sock: &OmqSocket,
) -> Result<Option<AuthenticatedMessage>, c_int> {
    // SAFETY: the caller has the receive turn.
    let Some(receiver) = (unsafe { sock.recv.authenticated.get() }).as_mut() else {
        return Err(ETERM);
    };

    if owes_reply(sock) {
        return Ok(None);
    }

    let mut budget = DrainBudget::WORKER;
    while !budget.exhausted() {
        let item = receiver.try_recv()?;
        settle_authenticated_fd(sock, receiver);
        let Some((message, properties)) = item else {
            return Ok(None);
        };

        let _ = budget.account(message.byte_len());
        if let Some(message) = prepare_external_recv(sock, message) {
            return Ok(Some((message, properties)));
        }
    }

    if !receiver.is_empty() {
        sock.notify.recv_notifier().signal();
    }
    Ok(None)
}

/// Reset readiness only when all metadata lanes are empty. Recheck after
/// draining the descriptor to preserve concurrent arrivals.
fn settle_authenticated_fd(sock: &OmqSocket, receiver: &mut AuthenticatedMessages) {
    if !sock.notify.is_watched() || !receiver.is_empty() {
        return;
    }
    let notify = sock.notify.recv_notifier();
    notify.drain();
    if !receiver.is_empty() {
        notify.signal();
    }
}

fn pop_authenticated_message(
    turn: &mut RecvTurn<'_>,
    flags: c_int,
) -> Result<AuthenticatedMessage, c_int> {
    let sock = turn.socket();
    let wait = RecvWait::new(sock, flags);
    if let Some(item) = try_recv_authenticated_message(sock)? {
        return Ok(item);
    }

    block_recv_result(turn, wait, || try_recv_authenticated_message(sock))
}

/// Pop one frame while retaining ZAP properties for `zmq_msg_gets`.
pub(crate) fn pop_recv_frame_with_properties(
    turn: &mut RecvTurn<'_>,
    flags: c_int,
) -> Result<ReceivedPart, c_int> {
    let sock = turn.socket();
    if !authenticated_recv_configured(sock) {
        return pop_recv_frame(turn, flags);
    }

    // SAFETY: this thread has the receive turn.
    let drain = unsafe { sock.recv.authenticated_drain.get() };
    if let Some((frame, properties)) = drain.pop_front() {
        return Ok(ReceivedPart::new(
            frame,
            !drain.is_empty(),
            Some(properties),
        ));
    }

    let item = pop_authenticated_message(turn, flags)?;
    let (message, properties) = item;
    let start = msg_start_index(sock, &message);
    let frame = message.part_bytes(start).unwrap_or_default();
    // SAFETY: as above. Other threads may have had the turn during the wait.
    let drain = unsafe { sock.recv.authenticated_drain.get() };

    for index in start + 1..message.len() {
        if let Some(part) = message.part_bytes(index) {
            drain.push_back((part, properties.clone()));
        }
    }

    Ok(ReceivedPart::new(
        frame,
        !drain.is_empty(),
        Some(properties),
    ))
}

/// Pop one frame from the socket, honoring flags/timeout.
fn pop_recv_frame(turn: &mut RecvTurn<'_>, flags: c_int) -> Result<ReceivedPart, c_int> {
    use std::sync::atomic::Ordering;

    let sock = turn.socket();
    // Drain leftover frames from a partially-consumed multipart message.
    if sock.recv.drain_nonempty.load(Ordering::Relaxed) {
        let Ok(mut drain) = sock.recv.drain.lock() else {
            return Err(ETERM);
        };

        if let Some(frame) = drain.pop_front() {
            let more = !drain.is_empty();
            if !more {
                sock.recv.drain_nonempty.store(false, Ordering::Relaxed);
            }

            return Ok(ReceivedPart::new(frame, more, None));
        }

        sock.recv.drain_nonempty.store(false, Ordering::Relaxed);
    }

    pop_message(turn, flags, |_, message, properties| {
        decompose_message(sock, &message, properties)
    })
}

/// Pop one whole SERVER or DISH message with its metadata and any ZAP
/// properties: the routing ID of a SERVER message, the group of a DISH
/// message. Both types receive a single body frame.
pub(crate) fn pop_recv_message_with_metadata(
    turn: &mut RecvTurn<'_>,
    flags: c_int,
) -> Result<ReceivedPart, c_int> {
    let sock = turn.socket();
    let (message, properties) = if authenticated_recv_configured(sock) {
        let (message, properties) = pop_authenticated_message(turn, flags)?;
        (message, Some(properties))
    } else {
        pop_message(turn, flags, |_, message, properties| {
            Ok((message, properties))
        })?
    };

    // A DISH message is `[group, body]`.
    let body = msg_start_index(sock, &message);
    let mut part = ReceivedPart::new(
        message.part_bytes(body).unwrap_or_default(),
        false,
        properties,
    );
    part.routing_id = message.routing_id().unwrap_or(0);
    if body == 1 {
        part.group = message.part_bytes(0).unwrap_or_default();
    }
    Ok(part)
}

/// One received frame with the metadata `zmq_msg_recv` stores.
pub(crate) struct ReceivedPart {
    pub(crate) frame: Bytes,
    pub(crate) more: bool,
    /// SERVER routing ID; zero for other socket types.
    pub(crate) routing_id: u32,
    /// DISH group; empty for other socket types.
    pub(crate) group: Bytes,
    /// ZAP peer properties of an authenticated connection.
    pub(crate) properties: Option<Properties>,
}

impl ReceivedPart {
    pub(crate) fn new(frame: Bytes, more: bool, properties: Option<Properties>) -> Self {
        Self {
            frame,
            more,
            routing_id: 0,
            group: Bytes::new(),
            properties,
        }
    }
}

// A receive calls it at two places, which are faster without a copy each.
#[inline(never)]
pub(super) fn try_pop_dual(
    cons: &mut crate::socket::RecvConsumers,
    sock: &crate::socket::OmqSocket,
) -> Option<omq_tokio::Message> {
    if owes_reply(sock) {
        return None;
    }

    cons.refresh(sock.recv.sink_config.get());
    let mut released_full_slot = false;
    let mut budget = DrainBudget::WORKER;

    while !budget.exhausted() {
        let (message, released) = cons.try_pop();
        released_full_slot |= released;
        let Some(message) = message else {
            break;
        };

        settle_recv_fd(sock, cons);
        if !admits_on_receive(sock) {
            signal_recv_space_if_full(sock, released_full_slot);
            return Some(message);
        }

        let _ = budget.account(message.byte_len());
        if let Some(message) = prepare_external_recv(sock, message) {
            signal_recv_space_if_full(sock, released_full_slot);
            return Some(message);
        }
    }

    signal_recv_space_if_full(sock, released_full_slot);
    if !cons.is_empty() {
        sock.notify.recv_notifier().signal();
    }

    None
}

/// Whether [`prepare_external_recv`] has anything to do. Moving a message
/// through it costs more than this check.
#[inline]
fn admits_on_receive(sock: &OmqSocket) -> bool {
    use omq_tokio::SocketType::{Rep, Req, XPub};
    matches!(sock.socket_type, Req | Rep | XPub)
}

fn prepare_external_recv(
    sock: &OmqSocket,
    message: omq_tokio::Message,
) -> Option<omq_tokio::Message> {
    sock.inner.get()?.prepare_external_recv(message)
}

/// Keep `ZMQ_FD` level-triggered: once both rings are empty, reset the
/// readiness counter. A message that lands in between is signaled again.
/// Waits of this library reset it themselves.
pub(super) fn settle_recv_fd(sock: &OmqSocket, cons: &mut crate::socket::RecvConsumers) {
    if !sock.notify.is_watched() || !cons.is_empty() {
        return;
    }

    let notify = sock.notify.recv_notifier();
    notify.drain();
    // A new peer's ring may have replaced the empty one and signaled already.
    cons.refresh(sock.recv.sink_config.get());

    if !cons.is_empty() {
        notify.signal();
    }
}

#[inline]
fn msg_start_index(sock: &OmqSocket, msg: &omq_tokio::Message) -> usize {
    if sock.socket_type == omq_tokio::SocketType::Dish && msg.len() >= 2 {
        return 1;
    }

    0
}

/// Queue the frames after `start` for the following receives; return
/// whether any follow. `ETERM` when the drain lock is poisoned.
fn stash_remaining_parts(
    sock: &OmqSocket,
    msg: &omq_tokio::Message,
    start: usize,
    properties: Option<&Properties>,
) -> Result<bool, c_int> {
    let nparts = msg.len();
    let next = start + 1;

    if next >= nparts {
        return Ok(false);
    }

    let rest = (next..nparts).filter_map(|index| msg.part_bytes(index));
    if authenticated_recv_configured(sock) {
        // Since this receive began, see `try_pop_moved`.
        // SAFETY: the caller has the receive turn.
        let drain = unsafe { sock.recv.authenticated_drain.get() };
        let properties = properties.cloned().unwrap_or_default();
        drain.extend(rest.map(|frame| (frame, properties.clone())));
        return Ok(true);
    }

    sock.recv
        .drain_nonempty
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let Ok(mut drain) = sock.recv.drain.lock() else {
        return Err(ETERM);
    };

    drain.extend(rest);

    Ok(true)
}

fn decompose_message(
    sock: &OmqSocket,
    msg: &omq_tokio::Message,
    properties: Option<Properties>,
) -> Result<ReceivedPart, c_int> {
    let start = msg_start_index(sock, msg);
    let head = msg.part_bytes(start).unwrap_or_default();
    let more = stash_remaining_parts(sock, msg, start, properties.as_ref())?;

    Ok(ReceivedPart::new(head, more, properties))
}

/// Copy `data` into the caller buffer, truncating; return its full length.
fn copy_out(buf: *mut libc::c_void, buf_len: usize, data: &[u8]) -> c_int {
    copy_to_buf(buf, buf_len, data);
    c_int_len(data.len())
}

fn copy_to_buf(buf: *mut libc::c_void, buf_len: usize, src: &[u8]) {
    if buf.is_null() || buf_len == 0 {
        return;
    }

    let copy_len = src.len().min(buf_len);
    // SAFETY: buf is non-null with buf_len writable bytes; copy_len <= buf_len.
    unsafe {
        std::ptr::copy_nonoverlapping(src.as_ptr(), buf.cast::<u8>(), copy_len);
    }
}

/// How long one receive call may wait, read once per call.
#[derive(Clone, Copy, Debug)]
struct RecvWait {
    /// `ZMQ_DONTWAIT` or a zero receive timeout.
    nonblocking: bool,
    /// `ZMQ_RCVTIMEO` in milliseconds; negative waits forever.
    rcvtimeo: i64,
}

impl RecvWait {
    fn new(sock: &OmqSocket, flags: c_int) -> Self {
        let rcvtimeo = sock
            .recv
            .timeout_ms
            .load(std::sync::atomic::Ordering::Relaxed);

        Self {
            nonblocking: (flags & ZMQ_DONTWAIT) != 0 || rcvtimeo == 0,
            rcvtimeo,
        }
    }
}

/// A receive that nothing can end fails at once, as in libzmq: `ENOTSUP` for a
/// type that only sends, `EFSM` for a REQ without an open request or a REP that
/// has not answered the last one.
fn check_receivable(sock: &OmqSocket) -> Result<(), c_int> {
    use omq_tokio::SocketType;
    match sock.socket_type {
        SocketType::Push | SocketType::Pub | SocketType::Radio | SocketType::Scatter => {
            Err(crate::error::ENOTSUP)
        }
        SocketType::Req if !req_expects_reply(sock) => Err(crate::error::EFSM),
        SocketType::Rep if owes_reply(sock) => Err(crate::error::EFSM),
        _ => Ok(()),
    }
}

/// Whether a reply to the REQ `sock` can still be received.
fn req_expects_reply(sock: &OmqSocket) -> bool {
    sock.inner
        .get()
        .is_some_and(|inner| inner.req_expects_reply())
}

/// Whether `sock` is a REP that has to answer a request before it receives the
/// next one. Its reply would go to the wrong peer otherwise.
#[inline]
pub(crate) fn owes_reply(sock: &OmqSocket) -> bool {
    sock.socket_type == omq_tokio::SocketType::Rep
        && sock.inner.get().is_some_and(|inner| inner.send_ready())
}

/// Drop what waits for a REQ without an open request, such as a second reply.
/// It is no input for the application.
pub(crate) fn discard_unexpected_replies(sock: &OmqSocket) -> bool {
    if sock.socket_type != omq_tokio::SocketType::Req || req_expects_reply(sock) {
        return false;
    }
    let _ = super::try_recv_message(sock);
    true
}

/// Wait for `try_pop` to yield a value, or `EAGAIN` right away for a
/// nonblocking call.
fn block_recv_result<T>(
    turn: &mut RecvTurn<'_>,
    wait: RecvWait,
    mut try_pop: impl FnMut() -> Result<Option<T>, c_int>,
) -> Result<T, c_int> {
    let sock = turn.socket();
    check_receivable(sock)?;
    if wait.nonblocking {
        let arrived = super::fd_edge::settle(turn);
        let value = if arrived { try_pop()? } else { None };
        return value.ok_or(libc::EAGAIN);
    }
    if sock.ctx.has_no_threads() {
        return Err(ETERM);
    }

    let deadline = if wait.rcvtimeo > 0 {
        Instant::now().checked_add(Duration::from_millis(wait.rcvtimeo as u64))
    } else {
        None
    };

    loop {
        if let Some(errno) = sock.ended() {
            return Err(errno);
        }

        let waited = turn.wait(next_wait_ms(wait, deadline)?);
        if let Some(errno) = sock.ended() {
            return Err(errno);
        }

        if let Some(val) = try_pop()? {
            return Ok(val);
        }
        // A signal handler ran and nothing arrived: `EINTR`, as in libzmq,
        // so the caller can act on the signal.
        waited?;
    }
}

/// How long the next readiness wait may take: 100 ms slices without a
/// timeout, else the time left before `deadline`, or `EAGAIN` once it has
/// passed. A deadline past `Instant`'s range waits in `i32::MAX` slices.
fn next_wait_ms(wait: RecvWait, deadline: Option<Instant>) -> Result<c_int, c_int> {
    if wait.rcvtimeo <= 0 {
        return Ok(100);
    }

    let Some(deadline) = deadline else {
        return Ok(i32::MAX);
    };

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(libc::EAGAIN);
    }

    Ok(remaining.as_millis().min(i32::MAX as u128) as c_int)
}
