//! `zmq_send` / `zmq_recv` entry points.
//!
//! Send: direct `Handle::block_on(socket.send())`, no relay.
//! Recv: yring consumers -> block on `Notifier`.
use std::ffi::c_int;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::consts::{ZMQ_DONTWAIT, ZMQ_SNDMORE};
use crate::error::ETERM;
use crate::notify::{NotifyHandle, PlatformNotifyHandle};
use crate::socket::{OmqSocket, run_on_socket};

pub(crate) mod fd_edge;
mod recv;
mod send;

pub(crate) use recv::{
    FirstFrame, ReceivedPart, authenticated_recv_configured, authenticated_recv_has_data,
    authenticated_recv_has_more, direct_frame_recv, discard_unexpected_replies, owes_reply,
    pop_first_frame, pop_recv_frame_with_properties, pop_recv_message_with_metadata,
};
pub use recv::{recv_frame_with, zmq_recv, zmq_recviov};
use recv::{try_pop_dual, try_recv_authenticated_message};
pub(crate) use send::{change_topics, map_send_err, send_bytes, send_errno, send_message};
pub use send::{zmq_send, zmq_send_const, zmq_sendiov};

/// One buffer of `zmq_sendiov` and `zmq_recviov`, the `iovec` of POSIX.
#[repr(C)]
#[derive(Debug)]
pub struct ZmqIovec {
    /// First byte. Null only if `iov_len` is 0.
    pub iov_base: *mut libc::c_void,
    /// Number of bytes.
    pub iov_len: usize,
}

impl ZmqIovec {
    /// Null, but not empty.
    fn is_invalid(&self) -> bool {
        self.iov_base.is_null() && self.iov_len > 0
    }

    fn bytes(&self) -> &[u8] {
        if self.iov_base.is_null() {
            return &[];
        }

        // SAFETY: a non-null buffer has iov_len readable bytes (caller
        // contract of zmq_sendiov).
        unsafe { std::slice::from_raw_parts(self.iov_base.cast::<u8>(), self.iov_len) }
    }
}

/// The length that a send or receive returns. Like libzmq, this reports
/// `INT_MAX` for a longer message; `zmq_msg_size` has its real length.
pub(crate) fn c_int_len(n: usize) -> c_int {
    c_int::try_from(n).unwrap_or(c_int::MAX)
}

pub(crate) enum SendMessageAttempt {
    Sent,
    Full(omq_tokio::Message),
}

/// Non-blocking full-message receive used by `zmq_proxy`.
///
/// This reads the same libzmq-facing queues as `zmq_recv`: the direct yring
/// consumers. It must not call
/// `omq_tokio::Socket::try_recv`, because libzmq sockets install a custom
/// recv sink and the async socket recv pipe is not the owner of that hot path.
pub(crate) fn try_recv_message(sock: &OmqSocket) -> Result<Option<omq_tokio::Message>, c_int> {
    use std::sync::atomic::Ordering;

    let _turn = sock.recv_turn();

    if authenticated_recv_configured(sock) {
        // SAFETY: this thread has the receive turn.
        let rest = unsafe { sock.recv.authenticated_drain.get() };
        if !rest.is_empty() {
            let parts = rest.drain(..).map(|(frame, _)| frame);
            return Ok(Some(omq_tokio::Message::multipart(parts)));
        }

        let item = try_recv_authenticated_message(sock)?;
        return Ok(item.map(|item| item.0));
    }

    if sock.recv.drain_nonempty.load(Ordering::Relaxed) {
        let Ok(mut drain) = sock.recv.drain.lock() else {
            return Err(ETERM);
        };

        if !drain.is_empty() {
            let parts: Vec<Bytes> = drain.drain(..).collect();
            sock.recv.drain_nonempty.store(false, Ordering::Relaxed);
            return Ok(Some(omq_tokio::Message::multipart(parts)));
        }

        sock.recv.drain_nonempty.store(false, Ordering::Relaxed);
    }

    // SAFETY: this thread has the receive turn.
    let Some(cons) = (unsafe { sock.recv.consumers.get() }) else {
        return Err(sock.ended().unwrap_or(ETERM));
    };

    Ok(try_pop_dual(cons, sock))
}

/// Non-blocking full-message send used by `zmq_proxy`.
///
/// Messages go through the materialized omq-tokio socket so type-specific
/// send behavior, including XSUB raw subscribe commands, stays in one place.
pub(crate) fn try_send_message(
    sock: &Arc<OmqSocket>,
    msg: omq_tokio::Message,
) -> Result<SendMessageAttempt, c_int> {
    let Some(inner) = sock.inner.get() else {
        return Err(ETERM);
    };

    if round_robin_send_mutes_without_ready_peer(sock)
        && !can_queue_without_ready_peer(sock)
        && inner.ready_peer_count() == 0
    {
        return Ok(SendMessageAttempt::Full(msg));
    }

    match inner.try_send(msg) {
        Ok(()) => Ok(SendMessageAttempt::Sent),
        Err(omq_tokio::TrySendError::Full(msg)) => Ok(SendMessageAttempt::Full(msg)),
        Err(omq_tokio::TrySendError::Closed) => Err(ETERM),
        Err(omq_tokio::TrySendError::Error(e)) => Err(map_send_err(sock, &e)),
    }
}

/// libzmq `ZMQ_POLLOUT`: whether a `ZMQ_DONTWAIT` send would be accepted.
pub(crate) fn send_ready(sock: &OmqSocket) -> bool {
    let Some(inner) = sock.inner.get() else {
        return sends_without_peers(sock.socket_type);
    };

    if waits_for_ready_peer(sock) && inner.ready_peer_count() == 0 {
        return false;
    }

    inner.send_ready() && !owes_receive(sock)
}

/// Whether a send never waits for a peer. Then a socket is writable even before
/// its first bind or connect, as in libzmq.
fn sends_without_peers(socket_type: omq_tokio::SocketType) -> bool {
    use omq_tokio::SocketType::{Peer, Pub, Radio, Router, Server, Stream, XPub, XSub};
    matches!(
        socket_type,
        Pub | XPub | XSub | Router | Stream | Server | Radio | Peer
    )
}

/// A one-shot wait that signals a send eventfd once [`send_ready`] may have
/// turned true. Dropping it cancels the wait.
#[derive(Debug)]
pub(crate) struct SendWake(tokio::task::AbortHandle);

impl Drop for SendWake {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Arm a [`SendWake`] that signals `space`. `None` when nothing could make
/// `sock` writable.
pub(crate) fn arm_send_wake(
    sock: &OmqSocket,
    space: &Arc<PlatformNotifyHandle>,
) -> Option<SendWake> {
    let notify = space.clone();
    spawn_send_wake(sock, move || notify.signal_send())
}

/// Run `ready` on the socket's runtime once [`send_ready`] may have turned
/// true. `None` when nothing could make `sock` writable.
fn spawn_send_wake(sock: &OmqSocket, ready: impl FnOnce() + Send + 'static) -> Option<SendWake> {
    // Only its own receive does.
    if owes_receive(sock) {
        return None;
    }

    let inner = sock.inner.get()?.clone();
    let gated = waits_for_ready_peer(sock);

    let task = sock.ctx.handle()?.spawn(async move {
        loop {
            if gated && inner.wait_connected(1, Duration::MAX).await.is_err() {
                break;
            }

            inner.wait_send_ready().await;
            if !gated || inner.ready_peer_count() > 0 {
                break;
            }
        }

        ready();
    });
    Some(SendWake(task.abort_handle()))
}

/// Arm a wake that signals `sock`'s send eventfd once `msg` may be
/// accepted. `None` without a backend socket or runtime.
#[cfg(unix)]
fn arm_progress_wake(sock: &OmqSocket, msg: &omq_tokio::Message) -> Option<SendWake> {
    let inner = sock.inner.get()?.clone();
    let notify = sock.notify.clone();
    let probe = msg.clone();
    let task = sock.ctx.handle()?.spawn(async move {
        inner.wait_send_progress_for(&probe).await;
        notify.signal_send();
    });

    Some(SendWake(task.abort_handle()))
}

/// When a blocking send gives up; `None` waits forever. A timeout past the
/// clock's range also waits forever.
#[cfg(unix)]
fn send_deadline(timeout: Option<Duration>) -> Option<Instant> {
    timeout.and_then(|timeout| Instant::now().checked_add(timeout))
}

/// Park the calling thread on the send eventfd until the wake that `arm`
/// creates signals it. Fails with `EAGAIN` once `deadline` passed, `ETERM`
/// on context shutdown, `EDEADLK` on an OMQ IO thread, and `EINTR` when a
/// signal handler ran: a C caller can then act on the signal, as with
/// libzmq.
#[cfg(unix)]
fn park_for_send(
    sock: &OmqSocket,
    deadline: Option<Instant>,
    arm: impl FnOnce() -> Option<SendWake>,
) -> Result<(), c_int> {
    debug_assert!(sock.shared.is_none(), "several threads can wait there");
    if omq_tokio::Context::on_io_thread() {
        return Err(libc::EDEADLK);
    }
    let send = sock.notify.send_notifier();
    // Before arming: a leftover signal must not end this wait, and the new
    // wake's own signal must not be drained.
    send.drain();
    let _wake = arm().ok_or(ETERM)?;
    loop {
        if sock.ctx.is_effectively_terminated() {
            return Err(ETERM);
        }
        // Context shutdown signals this descriptor. The 100 ms slices are
        // a backstop, as for receives.
        let ms = match deadline {
            None => 100,
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(libc::EAGAIN);
                }
                left.as_millis().clamp(1, 100) as c_int
            }
        };
        if send.wait_for_readable_or_signal(ms)? {
            send.drain();
            if sock.ctx.is_effectively_terminated() {
                return Err(ETERM);
            }
            return Ok(());
        }
    }
}

/// A send of one message running on its socket's runtime. Dropping it
/// abandons the send.
#[derive(Debug)]
pub(crate) struct SpawnedSend {
    result: Arc<std::sync::Mutex<Option<omq_tokio::Result<()>>>>,
    task: tokio::task::AbortHandle,
}

impl SpawnedSend {
    /// The send's result once accepted or failed. Stored before the send
    /// eventfd is signaled.
    pub(crate) fn take_result(&self) -> Option<omq_tokio::Result<()>> {
        self.result.lock().expect("spawned send result").take()
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.result.lock().expect("spawned send result").is_some()
    }
}

impl Drop for SpawnedSend {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Send `msg` once accepted, on the socket's runtime. Mirrors the libzmq
/// gating of [`try_send_message`], then signals `space`.
pub(crate) fn spawn_send_message(
    sock: &OmqSocket,
    msg: omq_tokio::Message,
    space: &Arc<PlatformNotifyHandle>,
) -> Result<SpawnedSend, c_int> {
    let inner = sock.inner.get().ok_or(ETERM)?.clone();
    let handle = sock.ctx.handle().ok_or(ETERM)?;
    let gated = waits_for_ready_peer(sock);
    let notify = space.clone();
    let result = Arc::new(std::sync::Mutex::new(None));
    let stored = result.clone();

    let task = handle.spawn(async move {
        let sent = send_when_connected(&inner, gated, msg).await;
        *stored.lock().expect("spawned send result") = Some(sent);
        notify.signal_send();
    });

    Ok(SpawnedSend {
        result,
        task: task.abort_handle(),
    })
}

/// Send `msg`, for a `gated` socket (see [`waits_for_ready_peer`]) only once it
/// has a peer.
pub(crate) async fn send_when_connected(
    socket: &omq_tokio::Socket,
    gated: bool,
    msg: omq_tokio::Message,
) -> omq_tokio::Result<()> {
    if gated {
        socket.wait_connected(1, Duration::MAX).await?;
    }

    socket.send(msg).await
}

/// libzmq types that mute without a ready peer unless they may queue.
pub(crate) fn waits_for_ready_peer(sock: &OmqSocket) -> bool {
    round_robin_send_mutes_without_ready_peer(sock) && !can_queue_without_ready_peer(sock)
}

fn round_robin_send_mutes_without_ready_peer(sock: &OmqSocket) -> bool {
    matches!(
        sock.socket_type,
        omq_tokio::SocketType::Push
            | omq_tokio::SocketType::Dealer
            | omq_tokio::SocketType::Req
            | omq_tokio::SocketType::Client
            | omq_tokio::SocketType::Scatter
    )
}

fn can_queue_without_ready_peer(sock: &OmqSocket) -> bool {
    let connects = sock
        .endpoints
        .connect_count
        .load(std::sync::atomic::Ordering::Acquire);
    // While one thread waits, another one can connect a thread-safe socket. A
    // wait for a ready peer would miss that. One for space does not, and there
    // is none before.
    if connects == 0 {
        return sock.shared.is_some();
    }

    // Relaxed: the load above publishes it.
    sock.send
        .queue_without_ready_peer
        .load(std::sync::atomic::Ordering::Relaxed)
}

/// One send call's settings: the caller's flags and the socket's
/// `ZMQ_SNDTIMEO`, read once per call.
#[derive(Clone, Copy, Debug)]
struct SendCall {
    /// Byte count returned on success.
    ret_len: c_int,
    flags: c_int,
    /// Milliseconds; negative waits forever, zero never waits.
    sndtimeo: i64,
}

impl SendCall {
    #[inline]
    fn new(sock: &OmqSocket, ret_len: c_int, flags: c_int) -> Self {
        Self {
            ret_len,
            flags,
            sndtimeo: sock
                .send
                .timeout_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// `ZMQ_DONTWAIT` or a zero send timeout.
    #[inline]
    fn dontwait(self) -> bool {
        (self.flags & ZMQ_DONTWAIT) != 0 || self.sndtimeo == 0
    }

    #[inline]
    fn more(self) -> bool {
        self.flags & ZMQ_SNDMORE != 0
    }

    /// The send timeout, or `None` when it is not positive.
    fn timeout(self) -> Option<Duration> {
        (self.sndtimeo > 0).then(|| Duration::from_millis(self.sndtimeo as u64))
    }
}

/// Wait for a ready peer. A signal handler ends the wait with `EINTR`, except
/// for a thread-safe socket, as in libzmq.
fn wait_for_ready_peer(sock: &OmqSocket, timeout: Option<Duration>) -> Result<(), c_int> {
    let Some(inner) = sock.inner.get() else {
        return Err(ETERM);
    };

    #[cfg(unix)]
    if sock.shared.is_none() {
        let deadline = send_deadline(timeout);
        while inner.ready_peer_count() == 0 {
            park_for_send(sock, deadline, || arm_send_wake(sock, &sock.notify))?;
        }
        return Ok(());
    }

    // Another thread can connect a thread-safe socket so that the message may
    // queue. Nothing signals that, so look every 100 ms.
    let longest = match sock.shared {
        Some(_) => Duration::from_millis(100),
        None => Duration::from_hours(24),
    };
    let started = Instant::now();
    while inner.ready_peer_count() == 0 && !can_queue_without_ready_peer(sock) {
        let left = timeout.map_or(Duration::MAX, |timeout| {
            timeout.saturating_sub(started.elapsed())
        });
        let slice = left.min(longest);
        let waited = run_on_socket(sock, inner, move |s| async move {
            s.wait_connected(1, slice).await.map(|_| ())
        });
        // `map_omq_err` turns a timeout into EAGAIN.
        match waited {
            Err(libc::EAGAIN) if slice < left => {}
            waited => return waited,
        }
    }
    Ok(())
}

/// Whether a REQ or REP has to receive the rest of a message before it sends. A
/// relaxed REQ drops it.
fn owes_receive(sock: &OmqSocket) -> bool {
    use omq_tokio::SocketType::{Rep, Req};
    let relaxed = || sock.inner.get().is_some_and(|inner| inner.req_is_relaxed());
    let has_more = || {
        let drain_nonempty = &sock.recv.drain_nonempty;
        drain_nonempty.load(std::sync::atomic::Ordering::Relaxed)
            || authenticated_recv_has_more(sock)
    };
    matches!(sock.socket_type, Req | Rep) && has_more() && !relaxed()
}

/// Drop what a REQ has received when it sends its next request. As in libzmq,
/// none of that is the reply, also if it comes from the same peer.
#[inline]
fn drop_old_replies(sock: &OmqSocket) {
    if sock.socket_type == omq_tokio::SocketType::Req && has_received(sock) {
        drop_received(sock);
    }
}

/// Whether a message or the rest of one waits.
fn has_received(sock: &OmqSocket) -> bool {
    let _turn = sock.recv_turn();
    if authenticated_recv_configured(sock) {
        return authenticated_recv_has_data(sock);
    }

    // SAFETY: this thread has the receive turn.
    let queues = unsafe { sock.recv.consumers.get() };
    let rest = &sock.recv.drain_nonempty;
    rest.load(std::sync::atomic::Ordering::Relaxed)
        || queues
            .as_ref()
            .is_some_and(crate::socket::RecvConsumers::has_message)
}

#[cold]
fn drop_received(sock: &OmqSocket) {
    // The send fails while a strict REQ waits for its reply.
    let admits = |inner: &std::sync::Arc<omq_tokio::Socket>| inner.req_admits_request();
    if sock.inner.get().is_some_and(admits) {
        while matches!(try_recv_message(sock), Ok(Some(_))) {}
    }
}

fn ensure_libzmq_send_route(sock: &OmqSocket, call: SendCall) -> Result<(), c_int> {
    if owes_receive(sock) {
        return Err(crate::error::EFSM);
    }
    drop_old_replies(sock);

    if !round_robin_send_mutes_without_ready_peer(sock) {
        return Ok(());
    }

    if can_queue_without_ready_peer(sock) {
        return Ok(());
    }

    let Some(inner) = sock.inner.get() else {
        return Err(ETERM);
    };

    if inner.ready_peer_count() != 0 {
        return Ok(());
    }

    if call.dontwait() {
        return Err(libc::EAGAIN);
    }

    wait_for_ready_peer(sock, call.timeout())
}

#[cfg(test)]
mod tests;
