//! `zmq_send` entry points and message submission.

use std::ffi::c_int;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use omq_tokio::proto::Command;

use super::{SendCall, ZmqIovec, c_int_len, ensure_libzmq_send_route, fd_edge, send_zap_bytes};
#[cfg(unix)]
use super::{arm_progress_wake, arm_send_wake, park_for_send, send_deadline};
use crate::consts::ZMQ_SNDMORE;
use crate::error::{ETERM, c_try, fail, map_omq_err};
use crate::socket::{OmqSocket, Shared, Staged, materialized, run_on_socket};

/// Core send dispatch. Takes a raw slice to avoid heap-allocating a `Bytes`
/// on the hot path: single-part messages ≤55 bytes use `Message`'s inline
/// storage (zero alloc). Only SNDMORE accumulation and XSUB subscription
/// frames go through `Bytes::copy_from_slice`.
pub(crate) fn send_bytes(sock: &Arc<OmqSocket>, data: &[u8], flags: c_int) -> c_int {
    let len = data.len();
    let ret_len = c_int_len(len);

    if sock.ctx.options.refuses_size(len) {
        return fail(libc::EMSGSIZE);
    }

    if sock.is_zap_handler() {
        return send_zap_bytes(sock, data, flags, ret_len);
    }

    let call = SendCall::new(sock, ret_len, flags);

    if sock.socket_type == omq_tokio::SocketType::Stream {
        c_try!(ensure_libzmq_send_route(sock, call));
        return send_stream_frame(sock, data, call);
    }

    if let Some(shared) = &sock.shared {
        return send_own_frame(sock, shared, data, call);
    }

    // SAFETY: only one thread uses a socket of this type.
    send_frame(sock, data, call, unsafe { sock.send.staged.get() })
}

/// [`send_frame`] on a thread-safe socket, where each thread stages its own.
#[inline(never)]
fn send_own_frame(sock: &Arc<OmqSocket>, shared: &Shared, data: &[u8], call: SendCall) -> c_int {
    let mut staged = shared.take_staged();
    let result = send_frame(sock, data, call, &mut staged);
    shared.keep_staged(staged);
    result
}

/// Send a message that ends with this frame, or stage the frame if more follow.
#[expect(
    clippy::inline_always,
    reason = "a call of its own adds 3 % to each send"
)]
#[inline(always)]
fn send_frame(sock: &Arc<OmqSocket>, data: &[u8], call: SendCall, staged: &mut Staged) -> c_int {
    let ret_len = call.ret_len;
    let Staged {
        frames: accum,
        retry,
    } = staged;

    if sock.socket_type == omq_tokio::SocketType::XSub
        && accum.is_empty()
        && matches!(data.first(), Some(0x00 | 0x01))
    {
        return send_xsub_subscription(sock, data, call);
    }

    // The route is checked where a message starts. A later frame joins the
    // staged ones, and the final submit reports a missing peer: it keeps
    // the staged frames and marks the message for a retry or a restart.
    if accum.is_empty() {
        if call.more() && sends_one_frame(sock.socket_type) {
            return fail(libc::EINVAL);
        }
        c_try!(ensure_libzmq_send_route(sock, call));
    }

    // If SNDMORE: buffer and return immediately.
    if call.more() {
        if std::mem::take(retry) {
            // The caller restarted the message after a would-block, rather
            // than retrying its final frame.
            accum.clear();
        }

        if accum.is_empty()
            && let Err(errno) = admit_first_frame(sock, data, call)
        {
            return fail(errno);
        }

        accum.push(Bytes::copy_from_slice(data));
        return ret_len;
    }

    *retry = false;

    // A routing ID without a message, also with `ZMQ_ROUTER_MANDATORY`.
    if accum.is_empty() && sock.socket_type == omq_tokio::SocketType::Router {
        return ret_len;
    }

    let msg = if accum.is_empty() {
        omq_tokio::Message::from_slice(data)
    } else {
        join_frames(std::mem::take(accum), data)
    };
    match submit_message_or_return(sock, msg, call) {
        Ok(rc) if sock.socket_type == omq_tokio::SocketType::Router => routed_result(rc, call),
        Ok(rc) => rc,
        Err((unsent, errno)) => {
            // Messages are atomic: keep the staged frames so retrying this
            // final frame sends the whole message.
            *accum = (0..unsent.len().saturating_sub(1))
                .filter_map(|index| unsent.part_bytes(index))
                .collect();
            *retry = !accum.is_empty();

            fail(errno)
        }
    }
}

/// The result of the last frame that a ROUTER or STREAM sends. Its peer was
/// there at the routing ID. As in libzmq, the message is lost without an error
/// when the peer has left since, like one that was still queued.
fn routed_result(result: c_int, call: SendCall) -> c_int {
    if result < 0 && crate::error::zmq_errno() == libc::EHOSTUNREACH {
        call.ret_len
    } else {
        result
    }
}

/// One message of the staged frames and the last one.
fn join_frames(mut staged: Vec<Bytes>, last: &[u8]) -> omq_tokio::Message {
    staged.push(Bytes::copy_from_slice(last));
    omq_tokio::Message::multipart(staged)
}

/// Whether messages of this type have no second frame, as in libzmq. A PEER
/// takes the routing ID of its peer as the first one.
fn sends_one_frame(socket_type: omq_tokio::SocketType) -> bool {
    use omq_tokio::SocketType;
    matches!(
        socket_type,
        SocketType::Client
            | SocketType::Server
            | SocketType::Radio
            | SocketType::Scatter
            | SocketType::Channel
    )
}

/// A frame that starts an XSUB message with 0x01 subscribes, one with 0x00
/// unsubscribes. All else is a message for the publishers.
fn send_xsub_subscription(sock: &Arc<OmqSocket>, data: &[u8], call: SendCall) -> c_int {
    let prefix = Bytes::copy_from_slice(&data[1..]);
    let change = if data[0] == 0x01 {
        Command::Subscribe(prefix)
    } else {
        Command::Cancel(prefix)
    };

    c_try!(change_topics(sock, change, call.flags));

    call.ret_len
}

/// Subscribe, cancel, join or leave. Waits like a send while a peer is a whole
/// send HWM of such changes behind. `EAGAIN` means that nothing has changed.
pub(crate) fn change_topics(
    sock: &Arc<OmqSocket>,
    change: Command,
    flags: c_int,
) -> Result<(), c_int> {
    if defer_topics(sock, &change)? {
        return Ok(());
    }

    let inner = materialized(sock)?;
    let call = SendCall::new(sock, 0, flags);
    let timeout = if call.dontwait() {
        Some(Duration::ZERO)
    } else {
        call.timeout()
    };

    run_on_socket(sock, inner, move |s| async move {
        s.change_topics(change, timeout).await
    })
}

/// Keep a change for the backend socket that the first bind or connect
/// creates. Whether it was kept.
fn defer_topics(sock: &OmqSocket, change: &Command) -> Result<bool, c_int> {
    use omq_tokio::SocketType;
    let fits = matches!(
        (sock.socket_type, change),
        (SocketType::Sub, Command::Subscribe(_) | Command::Cancel(_))
            | (SocketType::Dish, Command::Join(_) | Command::Leave(_))
    );
    if !fits || sock.ctx.is_effectively_terminated() {
        return Ok(false);
    }
    // Another thread may be about to create it and to pass on the topics so far.
    let _setup = sock.endpoints.setup.lock().map_err(|_| ETERM)?;
    if sock.inner.get().is_some() {
        return Ok(false);
    }

    let mut topics = sock.endpoints.early_topics.lock().map_err(|_| ETERM)?;
    topics.push(change.clone());
    Ok(true)
}

/// STREAM frames come in [identity, data] pairs. The identity frame must
/// carry SNDMORE and is staged until its data frame arrives.
fn send_stream_frame(sock: &Arc<OmqSocket>, data: &[u8], call: SendCall) -> c_int {
    // SAFETY: only one thread uses a socket of this type.
    let accum = &mut unsafe { sock.send.staged.get() }.frames;

    if accum.is_empty() {
        if !call.more() {
            return fail(libc::EINVAL);
        }

        c_try!(prepare_route(sock, data, call));
        accum.push(Bytes::copy_from_slice(data));
        return call.ret_len;
    }

    let message = omq_tokio::Message::multipart([accum[0].clone(), Bytes::copy_from_slice(data)]);
    // STREAM data always ends the pair. Keep the identity on EAGAIN and
    // EINTR so the caller can retry the same data frame.
    let result = routed_result(submit_message(sock, message, call), call);

    if result >= 0 || !matches!(crate::error::zmq_errno(), libc::EAGAIN | libc::EINTR) {
        accum.clear();
    }

    result
}

/// libzmq applies HWM at a message's first frame, so a would-block never
/// splits a message. Round-robin and exclusive sockets check readiness here,
/// before staging frames that could otherwise fail only at the last one. A
/// mandatory ROUTER checks its peer.
fn admit_first_frame(sock: &Arc<OmqSocket>, data: &[u8], call: SendCall) -> Result<(), c_int> {
    use omq_tokio::SocketType;
    let Some(inner) = sock.inner.get() else {
        return Ok(());
    };
    match sock.socket_type {
        // Without a request there is nothing to reply to, whatever follows.
        SocketType::Rep if !inner.send_ready() => return Err(crate::error::EFSM),
        SocketType::Pull | SocketType::Sub | SocketType::Dish | SocketType::Gather => {
            return Err(crate::error::ENOTSUP);
        }
        SocketType::Router => return prepare_route(sock, data, call),
        SocketType::Push | SocketType::Dealer | SocketType::Req | SocketType::Pair => {}
        _ => return Ok(()),
    }

    let dontwait = call.dontwait();
    let timeout = call.timeout();

    // A blocking send without a timeout waits at its final frame instead.
    if (!dontwait && timeout.is_none()) || inner.send_ready() {
        return Ok(());
    }

    let Some(timeout) = timeout.filter(|_| !dontwait) else {
        return Err(libc::EAGAIN);
    };

    wait_send_ready_for(sock, inner, timeout)
}

/// Wait up to `timeout` for the socket to accept a send. A signal handler
/// ends the wait with `EINTR`.
#[cfg(unix)]
fn wait_send_ready_for(
    sock: &OmqSocket,
    inner: &omq_tokio::Socket,
    timeout: Duration,
) -> Result<(), c_int> {
    let deadline = send_deadline(Some(timeout));
    while !inner.send_ready() {
        park_for_send(sock, deadline, || arm_send_wake(sock, &sock.notify))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn wait_send_ready_for(
    sock: &OmqSocket,
    inner: &Arc<omq_tokio::Socket>,
    timeout: Duration,
) -> Result<(), c_int> {
    let s = inner.clone();
    match crate::blocking::block_on(&sock.ctx, async move {
        tokio::time::timeout(timeout, s.wait_send_ready()).await
    })? {
        Ok(()) => Ok(()),
        Err(_elapsed) => Err(libc::EAGAIN),
    }
}

/// Wait until the peer of a STREAM or mandatory ROUTER has space.
fn prepare_route(sock: &Arc<OmqSocket>, identity: &[u8], call: SendCall) -> Result<(), c_int> {
    let inner = materialized(sock)?;
    match inner.check_stream_route(identity) {
        Ok(()) => Ok(()),
        Err(omq_tokio::Error::WouldBlock) if !call.dontwait() => {
            wait_for_route(sock, inner, identity, call.timeout())
        }
        Err(error) => Err(map_omq_err(&error)),
    }
}

/// Wait up to `timeout` until the peer at `identity` has space. A signal
/// handler ends the wait with `EINTR`.
#[cfg(unix)]
fn wait_for_route(
    sock: &OmqSocket,
    inner: &omq_tokio::Socket,
    identity: &[u8],
    timeout: Option<Duration>,
) -> Result<(), c_int> {
    let deadline = send_deadline(timeout);
    let probe = omq_tokio::Message::from_slice(identity);
    loop {
        let waited = park_for_send(sock, deadline, || arm_progress_wake(sock, &probe));
        if let Err(errno) = waited
            && !matches!(errno, libc::EAGAIN | libc::EINTR)
        {
            return Err(errno);
        }
        // Also after a timeout or a signal: room may have appeared.
        match inner.check_stream_route(identity) {
            Err(omq_tokio::Error::WouldBlock) => waited?,
            result => return result.map_err(|error| map_omq_err(&error)),
        }
    }
}

#[cfg(not(unix))]
fn wait_for_route(
    sock: &OmqSocket,
    inner: &Arc<omq_tokio::Socket>,
    identity: &[u8],
    timeout: Option<Duration>,
) -> Result<(), c_int> {
    let identity = Bytes::copy_from_slice(identity);
    run_on_socket(sock, inner, move |socket| async move {
        let ready = socket.wait_stream_route(identity);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, ready)
                .await
                .unwrap_or(Err(omq_tokio::Error::WouldBlock))
        } else {
            ready.await
        }
    })
}

pub(crate) fn send_message(
    sock: &Arc<OmqSocket>,
    msg: omq_tokio::Message,
    ret_len: c_int,
    flags: c_int,
) -> c_int {
    if sock.ctx.options.refuses_size(msg.byte_len()) {
        return fail(libc::EMSGSIZE);
    }

    if sock.is_zap_handler() {
        let response: Vec<Bytes> = (0..msg.len())
            .filter_map(|index| msg.part_bytes(index))
            .collect();

        return match sock.ctx.zap.respond(sock.id, &response) {
            Ok(()) => ret_len,
            Err(error) => fail(error),
        };
    }

    let call = SendCall::new(sock, ret_len, flags);
    if call.more() {
        return fail(libc::EINVAL);
    }

    c_try!(ensure_libzmq_send_route(sock, call));
    submit_message(sock, msg, call)
}

pub(crate) fn map_send_err(sock: &OmqSocket, error: &omq_tokio::Error) -> c_int {
    send_errno(sock.socket_type, error)
}

/// The errno of libzmq for a failed send on a socket of this type.
pub(crate) fn send_errno(socket_type: omq_tokio::SocketType, error: &omq_tokio::Error) -> c_int {
    use omq_tokio::SocketType;
    match (socket_type, error) {
        (SocketType::Req | SocketType::Rep, omq_tokio::Error::Protocol(_)) => crate::error::EFSM,
        (
            SocketType::Pull | SocketType::Sub | SocketType::Dish | SocketType::Gather,
            omq_tokio::Error::Protocol(_),
        ) => crate::error::ENOTSUP,
        // No routing ID.
        (SocketType::Server, omq_tokio::Error::Protocol(_)) => libc::EHOSTUNREACH,
        _ => map_omq_err(error),
    }
}

fn submit_message(sock: &Arc<OmqSocket>, msg: omq_tokio::Message, call: SendCall) -> c_int {
    submit_message_or_return(sock, msg, call).unwrap_or_else(|(_, errno)| fail(errno))
}

/// A message that was not sent, with the errno to report: `EAGAIN` when
/// the send would block or timed out, `EINTR` when a signal ended the wait.
type Unsent = (omq_tokio::Message, c_int);

/// Submit `msg`, or hand it back unsent with `EAGAIN` or `EINTR`.
fn submit_message_or_return(
    sock: &Arc<OmqSocket>,
    msg: omq_tokio::Message,
    call: SendCall,
) -> Result<c_int, Unsent> {
    let Some(inner) = sock.inner.get() else {
        return Ok(fail(ETERM));
    };

    let ret_len = call.ret_len;
    let dontwait = call.dontwait();

    match inner.try_send(msg) {
        Ok(()) => Ok(ret_len),
        Err(omq_tokio::TrySendError::Closed) => Ok(fail(ETERM)),
        Err(omq_tokio::TrySendError::Error(ref error)) => Ok(fail(map_send_err(sock, error))),
        Err(omq_tokio::TrySendError::Full(msg)) if dontwait => Err((msg, libc::EAGAIN)),
        Err(omq_tokio::TrySendError::Full(mut msg)) => {
            for i in 0..8 {
                if i < 4 {
                    std::hint::spin_loop();
                } else {
                    std::thread::yield_now();
                }

                match inner.try_send(msg) {
                    Ok(()) => return Ok(ret_len),
                    Err(omq_tokio::TrySendError::Closed) => return Ok(fail(ETERM)),
                    Err(omq_tokio::TrySendError::Error(ref error)) => {
                        return Ok(fail(map_send_err(sock, error)));
                    }
                    Err(omq_tokio::TrySendError::Full(returned)) => msg = returned,
                }
            }

            send_blocked(sock, inner, msg, call)
        }
    }
}

/// Wait for room and send `msg`. The message stays with the caller until
/// the socket accepts it, so a timeout or a signal hands it back whole.
#[cfg(unix)]
fn send_parked(
    sock: &Arc<OmqSocket>,
    inner: &Arc<omq_tokio::Socket>,
    mut msg: omq_tokio::Message,
    call: SendCall,
) -> Result<c_int, Unsent> {
    let deadline = send_deadline(call.timeout());
    loop {
        let waited = park_for_send(sock, deadline, || arm_progress_wake(sock, &msg));
        if let Err(errno) = waited
            && !matches!(errno, libc::EAGAIN | libc::EINTR)
        {
            return Ok(fail(errno));
        }
        // Also after a timeout or a signal: room may have appeared.
        match inner.try_send(msg) {
            Ok(()) => return Ok(call.ret_len),
            Err(omq_tokio::TrySendError::Closed) => return Ok(fail(ETERM)),
            Err(omq_tokio::TrySendError::Error(ref error)) => {
                return Ok(fail(map_send_err(sock, error)));
            }
            Err(omq_tokio::TrySendError::Full(returned)) => msg = returned,
        }
        if let Err(errno) = waited {
            return Err((msg, errno));
        }
    }
}

/// Wait for room and send `msg`. Several threads can do that at once.
fn send_blocked(
    sock: &Arc<OmqSocket>,
    inner: &Arc<omq_tokio::Socket>,
    msg: omq_tokio::Message,
    call: SendCall,
) -> Result<c_int, Unsent> {
    #[cfg(unix)]
    if sock.shared.is_none() {
        return send_parked(sock, inner, msg, call);
    }

    let ret_len = call.ret_len;
    let s = inner.clone();
    let failed = |error| fail(map_send_err(sock, &error));
    let timeout = call
        .timeout()
        .filter(|timeout| Instant::now().checked_add(*timeout).is_some());
    // Context shutdown ends either wait with ETERM.
    let Some(timeout) = timeout else {
        return Ok(match crate::blocking::block_on(&sock.ctx, s.send(msg)) {
            Ok(Ok(())) => ret_len,
            Ok(Err(error)) => failed(error),
            Err(errno) => fail(errno),
        });
    };
    // A timed-out send drops its copy; keep the original for EAGAIN.
    let attempt = msg.clone();
    match crate::blocking::block_on(&sock.ctx, async move {
        tokio::time::timeout(timeout, s.send(attempt)).await
    }) {
        Ok(Ok(Ok(()))) => Ok(ret_len),
        Ok(Ok(Err(error))) => Ok(failed(error)),
        Ok(Err(_elapsed)) => Err((msg, libc::EAGAIN)),
        Err(errno) => Ok(fail(errno)),
    }
}

/// Copy and send one frame with the requested flags; return its byte length or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_send(
    sock_ptr: *mut libc::c_void,
    buf: *const libc::c_void,
    len: usize,
    flags: c_int,
) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let sock = c_try!(unsafe { crate::handle::socket(sock_ptr) });
    if sock.ctx.is_effectively_terminated() {
        return fail(ETERM);
    }

    if buf.is_null() && len > 0 {
        return fail(libc::EFAULT);
    }
    c_try!(crate::socket::materialize_for_io(&sock));

    let data = if buf.is_null() || len == 0 {
        &[]
    } else {
        // SAFETY: buf is non-null with len readable bytes (caller contract).
        unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) }
    };

    fd_edge::after_send(&sock, send_bytes(&sock, data, flags))
}

/// Send one frame by copying caller storage; equivalent to `zmq_send`.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_send_const(
    sock_ptr: *mut libc::c_void,
    buf: *const libc::c_void,
    len: usize,
    flags: c_int,
) -> c_int {
    zmq_send(sock_ptr, buf, len, flags)
}

/// Send `count` buffers, with `ZMQ_SNDMORE` as the frames of one message and
/// else as one message each. A message that fails leaves no frame behind, so
/// the next send starts a new one; libzmq keeps the frames that it had taken.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_sendiov(
    sock_ptr: *mut libc::c_void,
    iov: *mut ZmqIovec,
    count: usize,
    flags: c_int,
) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let sock = c_try!(unsafe { crate::handle::socket(sock_ptr) });
    if sock.ctx.is_effectively_terminated() {
        return fail(ETERM);
    }

    if iov.is_null() || count == 0 {
        return fail(libc::EINVAL);
    }
    // SAFETY: iov is non-null with count entries (caller contract).
    let buffers = unsafe { std::slice::from_raw_parts(iov, count) };
    if buffers.iter().any(ZmqIovec::is_invalid) {
        return fail(libc::EFAULT);
    }
    c_try!(crate::socket::materialize_for_io(&sock));

    fd_edge::after_send(&sock, send_buffers(&sock, buffers, flags))
}

fn send_buffers(sock: &Arc<OmqSocket>, buffers: &[ZmqIovec], flags: c_int) -> c_int {
    let (more, last) = (flags | ZMQ_SNDMORE, flags & !ZMQ_SNDMORE);
    if flags == last || buffers.len() == 1 {
        return send_each(sock, buffers, last);
    }

    let staged = with_staged(sock, |staged| {
        if std::mem::take(&mut staged.retry) {
            // The caller gave up the message that would have blocked.
            staged.frames.clear();
        }
        staged.frames.len()
    });

    let (last_buffer, first_buffers) = buffers.split_last().expect("two buffers or more");
    let mut result = send_each(sock, first_buffers, more);
    if result >= 0 {
        result = send_bytes(sock, last_buffer.bytes(), last);
    }

    if result < 0 {
        with_staged(sock, |rest| {
            rest.frames.truncate(staged);
            rest.retry = false;
        });
    }

    result
}

/// Change the frames that the calling thread has staged.
fn with_staged<R>(sock: &OmqSocket, change: impl FnOnce(&mut Staged) -> R) -> R {
    let Some(shared) = &sock.shared else {
        // SAFETY: only one thread uses a socket of this type.
        return change(unsafe { sock.send.staged.get() });
    };

    let mut staged = shared.take_staged();
    let result = change(&mut staged);
    shared.keep_staged(staged);
    result
}

/// Send the buffers one by one until one fails.
fn send_each(sock: &Arc<OmqSocket>, buffers: &[ZmqIovec], flags: c_int) -> c_int {
    let mut result = 0;
    for buffer in buffers {
        result = send_bytes(sock, buffer.bytes(), flags);
        if result < 0 {
            break;
        }
    }

    result
}
