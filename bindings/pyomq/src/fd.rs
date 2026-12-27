//! The `FD` option of a synchronous socket.
//!
//! As in libzmq, the descriptor turns readable when a message arrives or a
//! blocked send can proceed. Reading `EVENTS` consumes the wake, and so does
//! a receive or send that would block.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Wake, Waker};
use std::time::Duration;

use omq_tokio::blocking::{RecvWakerRegistration, SendWakerRegistration, Socket};
use omq_tokio::{Message, SocketType};
use pyo3::prelude::*;

use crate::notify::ReadinessSignal;
use crate::poll::{self, POLLIN, POLLOUT};
use crate::socket::SocketInner;

/// The descriptor and what signals it.
pub(crate) struct SocketFd {
    pub(crate) fork_gen: u32,
    wake: Arc<RecvWake>,
    /// Set once the socket is built.
    recv: OnceLock<RecvWakerRegistration>,
    /// A send wait is running. It signals once.
    send_armed: Arc<AtomicBool>,
    send: Mutex<Option<SendWakerRegistration>>,
}

struct RecvWake {
    signal: ReadinessSignal,
    /// A message came, and nothing has looked for one since.
    unseen: AtomicBool,
}

impl Wake for RecvWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.unseen.store(true, Ordering::Release);
        self.signal.force_wake();
    }
}

struct SendWake {
    wake: Arc<RecvWake>,
    armed: Arc<AtomicBool>,
}

impl Wake for SendWake {
    fn wake(self: Arc<Self>) {
        // Before the signal, so that whoever it wakes can arm the next wait.
        self.armed.store(false, Ordering::Release);
        self.wake.signal.force_wake();
    }
}

impl SocketFd {
    pub(crate) fn new(fork_gen: u32) -> Self {
        Self {
            fork_gen,
            wake: Arc::new(RecvWake {
                signal: ReadinessSignal::new(),
                unseen: AtomicBool::new(false),
            }),
            recv: OnceLock::new(),
            send_armed: Arc::default(),
            send: Mutex::new(None),
        }
    }

    /// Let the socket signal the descriptor. Called once, when both exist.
    pub(crate) fn attach(&self, socket: &Socket) {
        let registration = socket.register_recv_waker(Waker::from(self.wake.clone()));
        let _ = self.recv.set(registration);
        self.arm_send(socket);
    }

    /// Consume the wake. What changes after that signals again.
    fn consume(&self) {
        self.wake.signal.wait_timeout(Duration::ZERO);
    }

    /// Consume the wake, then read `EVENTS`.
    fn events(&self, inner: &SocketInner) -> i32 {
        self.consume();
        self.wake.unseen.store(false, Ordering::Release);
        let events = poll::events(inner);
        if events & POLLOUT == 0
            && can_send(inner.socket_type)
            && let Some(socket) = inner.blocking_socket_in_use()
        {
            self.arm_send(&socket);
        }

        events
    }

    /// Signal the descriptor once a send can proceed.
    fn arm_send(&self, socket: &Socket) {
        // Before the wait starts: it may end at once.
        if !can_send(socket.socket_type()) || self.send_armed.swap(true, Ordering::AcqRel) {
            return;
        }
        let waker = Waker::from(Arc::new(SendWake {
            wake: self.wake.clone(),
            armed: self.send_armed.clone(),
        }));
        *self.send.lock().unwrap() = Some(socket.register_send_waker(waker));
    }
}

/// Whether a send can wait for space. A REP can reply at once, or not before
/// its next request, which signals by itself.
fn can_send(socket_type: SocketType) -> bool {
    !matches!(
        socket_type,
        SocketType::Pull
            | SocketType::Sub
            | SocketType::Dish
            | SocketType::Gather
            | SocketType::Rep
    )
}

/// Read `FD`. The descriptor stays open until the socket closes. Windows has
/// none.
pub(crate) fn open(inner: &SocketInner) -> PyResult<i32> {
    if cfg!(not(unix)) {
        return Ok(-1);
    }
    let (fd, attached) = inner.open_blocking_fd()?;
    // Messages that came earlier did not signal it.
    if attached && fd.events(inner) & POLLIN != 0 {
        fd.wake.signal.force_wake();
    }

    Ok(fd.wake.signal.fd())
}

/// Read `EVENTS`.
pub(crate) fn events(inner: &SocketInner) -> i32 {
    match inner.blocking_fd() {
        Some(fd) => fd.events(inner),
        None => poll::events(inner),
    }
}

/// A receive would block, and the application may wait on the descriptor
/// next. Consume the wake. It can stand for a message that came after the
/// receive looked, so look again.
pub(crate) fn recv_blocked(inner: &SocketInner) -> Option<Message> {
    let fd = inner.blocking_fd()?;
    fd.consume();
    fd.wake.unseen.store(false, Ordering::Release);
    // Without a socket there is no message, and this must not build one.
    fd.recv.get()?;

    let socket = inner.ensure_blocking_socket().ok()?;
    if crate::socket::sends_next(socket.as_ref()) {
        return None;
    }
    socket.try_recv().ok()
}

/// A REP has sent its reply. A request that waited is input now, and the
/// descriptor told of it before.
pub(crate) fn sent(inner: &SocketInner) {
    if inner.socket_type == SocketType::Rep
        && let Some(fd) = inner.blocking_fd()
        && poll::recv_ready(inner)
    {
        fd.wake.signal.force_wake();
    }
}

/// A send would block, and the application may wait on the descriptor next.
/// Consume the wake and signal once a send can proceed.
pub(crate) fn send_blocked(inner: &SocketInner) {
    let Some(fd) = inner.blocking_fd() else {
        return;
    };
    fd.consume();
    if let Ok(socket) = inner.ensure_blocking_socket() {
        fd.arm_send(&socket);
    }
    // The consumed wake may have announced a message. Announce it once more,
    // for the application that receives when the descriptor turns readable.
    if fd.wake.unseen.swap(false, Ordering::AcqRel) {
        fd.wake.signal.force_wake();
    }
}
