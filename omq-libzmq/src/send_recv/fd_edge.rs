//! `ZMQ_FD` wake for a socket that turns writable.
//!
//! libzmq signals `ZMQ_FD` on every state change, also when a send can
//! proceed again. Here the descriptor follows receive readiness, so a
//! writer that saw the socket blocked gets one extra wake: it is armed when
//! a send returns `EAGAIN` or `ZMQ_EVENTS` reports no `POLLOUT`, and it
//! fires once. Reading `ZMQ_EVENTS` consumes it, as in libzmq.

use std::ffi::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::{SendWake, spawn_send_wake};
use crate::error::{ETERM, fail};
use crate::notify::NotifyHandle;
use crate::socket::{OmqSocket, RecvTurn};

/// Per-socket state of the write wake.
#[derive(Debug, Default)]
pub(crate) struct FdSendEdge {
    /// A wake is waiting for the socket to turn writable.
    armed: Arc<AtomicBool>,
    /// A wake signaled the descriptor and `ZMQ_EVENTS` was not read since.
    signaled: Arc<AtomicBool>,
    /// The waiting task. Dropping it cancels the wait.
    wake: Mutex<Option<SendWake>>,
}

/// The application fetched `ZMQ_FD` of `sock` or registered its ready
/// callback; signal every change and arm write wakes from now on. Sockets that
/// never do pay nothing.
pub(crate) fn watch(sock: &OmqSocket) {
    if sock.notify.watch() {
        // Nobody reset it so far when a receive took the last message.
        restore(&sock.recv_turn());
    }
}

/// Reset the descriptor, but signal it again for what the application still has
/// to notice. What lands in between is signaled by its producer. Returns
/// whether there is input.
fn restore(turn: &RecvTurn<'_>) -> bool {
    let sock = turn.socket();
    let notify = sock.notify.recv_notifier();
    notify.drain();
    let readable = crate::poll::input_ready(sock);
    // Acquire: pairs with the wake task's Release store before its signal.
    let writable = sock.send.fd_edge.signaled.load(Ordering::Acquire);
    if readable || writable || sock.ctx.is_effectively_terminated() {
        notify.signal();
    }

    readable
}

/// The application is about to learn that there is no input. The descriptor
/// can be readable all the same: the signal for a message can land after the
/// message was taken. An event loop would then run without a pause. Returns
/// whether input has arrived.
pub(crate) fn settle(turn: &RecvTurn<'_>) -> bool {
    let sock = turn.socket();
    // A wake for a writer stays until that looks at the socket.
    sock.notify.is_watched() && !sock.send.fd_edge.signaled.load(Ordering::Acquire) && restore(turn)
}

/// A `ZMQ_EVENTS` read: consume a fired wake, and arm one if the socket is
/// not `writable`.
pub(crate) fn observe(sock: &OmqSocket, writable: bool) {
    let edge = &sock.send.fd_edge;
    // AcqRel: pairs with the wake task's Release store before its signal.
    if edge.signaled.swap(false, Ordering::AcqRel) {
        restore(&sock.recv_turn());
    }
    if !writable {
        arm(sock);
    }
}

/// Pass a send result through. If the send would block, that consumes a fired
/// wake and arms the next one, as for a `ZMQ_EVENTS` read.
pub(crate) fn after_send(sock: &OmqSocket, result: c_int) -> c_int {
    if result < 0 {
        match crate::error::zmq_errno() {
            libc::EAGAIN => observe(sock, false),
            // Or another thread has closed the socket.
            ETERM => return fail(sock.ended().unwrap_or(ETERM)),
            _ => {}
        }
    } else if sock.socket_type == omq_tokio::SocketType::Rep {
        after_reply(sock);
    }
    result
}

/// The next request may have come before the reply was sent. It is input only
/// now, so signal it.
fn after_reply(sock: &OmqSocket) {
    if sock.notify.is_watched() && crate::poll::recv_ready(sock) {
        sock.notify.recv_notifier().signal();
    }
}

/// Whether a peer can make a socket of this type writable. Receive-only
/// types never are, and REP turns writable through its own receive.
fn peer_makes_writable(socket_type: omq_tokio::SocketType) -> bool {
    use omq_tokio::SocketType;
    !matches!(
        socket_type,
        SocketType::Pull
            | SocketType::Sub
            | SocketType::Dish
            | SocketType::Gather
            | SocketType::Rep
    )
}

/// Arm the wake unless one is waiting already.
fn arm(sock: &OmqSocket) {
    let edge = &sock.send.fd_edge;
    if !sock.notify.is_watched() || !peer_makes_writable(sock.socket_type) {
        return;
    }
    // Before the flag: another thread must not store an older wake over the one
    // that it is set for.
    let mut stored = edge.wake.lock().expect("fd send edge poisoned");
    // AcqRel: the wake task clears the flag when it fires.
    if edge.armed.swap(true, Ordering::AcqRel) {
        return;
    }
    let (armed, signaled) = (edge.armed.clone(), edge.signaled.clone());
    let notify = sock.notify.clone();
    let wake = spawn_send_wake(sock, move || {
        // Both flags are visible before the signal, so the reader the
        // signal wakes can consume this wake and arm the next one.
        signaled.store(true, Ordering::Release);
        armed.store(false, Ordering::Release);
        notify.signal_recv();
    });
    if wake.is_none() {
        // No backend socket or no runtime: nothing can turn it writable.
        edge.armed.store(false, Ordering::Release);
    }
    *stored = wake;
}
