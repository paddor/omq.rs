//! Readiness of sockets: `poll()`, `select()` and `EVENTS`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use omq_proto::error::Error as PError;
use omq_tokio::SocketType;
use pyo3::PyResult;

use crate::notify::ReadinessSignal;
use crate::poll_cancel::PollCancel;
use crate::runtime::global_recv_signal;
use crate::socket::SocketInner;

struct ForwardRecvWake(Arc<ReadinessSignal>);

impl std::task::Wake for ForwardRecvWake {
    fn wake(self: Arc<Self>) {
        self.0.force_wake();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.force_wake();
    }
}

/// What a call waits for.
#[derive(Default)]
pub(crate) struct PollSet {
    pub pollin: Vec<Arc<SocketInner>>,
    pub pollout: Vec<Arc<SocketInner>>,
    pub fds: Fds,
}

/// Socket ids, or `!descriptor`, with their events.
pub(crate) type Ready = Vec<(i64, i32)>;

pub(crate) const POLLIN: i32 = 1;
pub(crate) const POLLOUT: i32 = 2;
#[cfg(unix)]
const POLLERR: i32 = 4;
#[cfg(unix)]
const POLLPRI: i32 = 8;

/// Whether a receive would find a message now. Probing a blocking socket
/// moves one message into `rxmsgs`, where the next receive takes it. With
/// `CONFLATE`, it stays where a newer one can replace it.
pub(crate) fn recv_ready(inner: &SocketInner) -> bool {
    if !inner.rxbuf.lock().unwrap().is_empty() || !inner.rxmsgs.lock().unwrap().is_empty() {
        return true;
    }
    let materialized_guard = inner.materialized.read();
    if let Some(materialized) = materialized_guard.as_ref().filter(|m| m.is_current()) {
        let mut consumers = materialized.recv_cons.lock().unwrap();
        consumers.refresh(materialized.recv_config.as_ref());
        return consumers.has_data();
    }
    drop(materialized_guard);
    let Some(sock) = inner.blocking_socket_in_use() else {
        return false;
    };
    let sock = sock.into_async();
    if let Some(waits) = sock.latest_waits() {
        return waits;
    }
    match sock.try_recv_for_external_recv() {
        Ok(msg) => {
            inner.rxmsgs.lock().unwrap().push(msg);
            true
        }
        Err(_) => false,
    }
}

/// libzmq `POLLOUT`: whether a nonblocking send of a complete message
/// would be accepted now. REQ/REP cannot send with frames left to read.
pub(crate) fn send_ready(inner: &SocketInner) -> bool {
    if matches!(inner.socket_type, SocketType::Req | SocketType::Rep)
        && !inner.rxbuf.lock().unwrap().is_empty()
    {
        return false;
    }
    let materialized_guard = inner.materialized.read();
    if let Some(materialized) = materialized_guard.as_ref().filter(|m| m.is_current()) {
        return materialized.socket.send_ready();
    }
    drop(materialized_guard);
    match inner.blocking_socket_in_use() {
        Some(sock) => sock.send_ready(),
        None => drops_without_peers(inner.socket_type) && !inner.is_closed(),
    }
}

/// Whether a socket takes messages at any time and drops those for nobody.
fn drops_without_peers(socket_type: SocketType) -> bool {
    matches!(
        socket_type,
        SocketType::Pub
            | SocketType::XPub
            | SocketType::XSub
            | SocketType::Router
            | SocketType::Stream
            | SocketType::Server
            | SocketType::Radio
            | SocketType::Peer
    )
}

/// The `EVENTS` bits: what a receive and a send would find now.
pub(crate) fn events(inner: &SocketInner) -> i32 {
    let mut events = 0;
    if recv_ready(inner) {
        events |= POLLIN;
    }
    if send_ready(inner) {
        events |= POLLOUT;
    }
    events
}

/// One-shot wake for when a socket may have become writable.
enum SendWait {
    Blocking(#[allow(dead_code)] omq_tokio::blocking::SendWakerRegistration),
    Async(tokio::task::AbortHandle),
}

impl Drop for SendWait {
    fn drop(&mut self) {
        if let Self::Async(task) = self {
            task.abort();
        }
    }
}

fn arm_send_wait(inner: &SocketInner, waker: &std::task::Waker) -> Option<SendWait> {
    if let Some(materialized) = inner.materialized.read().as_ref() {
        let socket = materialized.socket.clone();
        let waker = waker.clone();
        let task = inner.ctx.runtime_handle().ok()?.spawn(async move {
            socket.wait_send_ready().await;
            waker.wake();
        });
        return Some(SendWait::Async(task.abort_handle()));
    }
    let sock = inner.ensure_blocking_socket().ok()?;
    Some(SendWait::Blocking(sock.register_send_waker(waker.clone())))
}

/// Unparks one polling thread.
struct ThreadWake {
    thread: std::thread::Thread,
    woken: AtomicBool,
}

impl std::task::Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

/// Block until something in `set` is ready, until `timeout` elapses, or until
/// `cancel` ends the wait. Sockets need a backend to end a wait. Fails if
/// nothing is ready because a socket closed or its context ended.
pub fn wait_ready(
    set: &PollSet,
    timeout: Option<Duration>,
    cancel: Option<&PollCancel>,
) -> Result<Ready, PError> {
    if set.pollin.is_empty() && set.pollout.is_empty() && set.fds.is_empty() {
        return Ok(vec![]);
    }
    let ready = set.poll()?;
    if !ready.is_empty() || timeout == Some(Duration::ZERO) {
        return Ok(ready);
    }
    let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
    let async_input = || {
        let mut sockets = set.pollin.iter();
        sockets.any(|inner| inner.materialized.read().is_some())
    };
    if !set.fds.is_empty() || async_input() {
        return wait_ready_shared(set, deadline, cancel);
    }

    // Blocking sockets and send waits wake this thread directly.
    let wake = Arc::new(ThreadWake {
        thread: std::thread::current(),
        woken: AtomicBool::new(false),
    });
    let waker = std::task::Waker::from(wake.clone());
    let _recv_registrations: Vec<_> = set
        .pollin
        .iter()
        .filter_map(|inner| inner.blocking_socket_in_use())
        .map(|sock| sock.register_recv_waker(waker.clone()))
        .collect();
    if let Some(cancel) = cancel {
        cancel.register(&waker);
    }
    loop {
        // Send waits fire once: re-arm them before each check.
        let _send_waits = set.arm_send_waits(&waker);
        let ready = set.poll()?;
        if !ready.is_empty() || cancel.is_some_and(PollCancel::is_canceled) {
            return Ok(ready);
        }
        while !wake.woken.swap(false, Ordering::AcqRel) {
            match deadline {
                None => std::thread::park(),
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Ok(vec![]);
                    }
                    std::thread::park_timeout(deadline - now);
                }
            }
        }
    }
}

impl PollSet {
    /// What is ready now.
    fn poll(&self) -> Result<Ready, PError> {
        let mut ready = self.fds.poll();
        let mut add = |inner: &SocketInner, event: i32| {
            let id = inner.id.cast_signed();
            match ready.iter_mut().find(|(seen, _)| *seen == id) {
                Some((_, events)) => *events |= event,
                None => ready.push((id, event)),
            }
        };
        for inner in &self.pollin {
            if recv_ready(inner) {
                add(inner, POLLIN);
            }
        }
        for inner in &self.pollout {
            if send_ready(inner) {
                add(inner, POLLOUT);
            }
        }
        let mut sockets = self.pollin.iter().chain(&self.pollout);
        if ready.is_empty() && sockets.any(|inner| inner.is_closed()) {
            return Err(PError::Closed);
        }
        Ok(ready)
    }

    fn arm_send_waits(&self, waker: &std::task::Waker) -> Vec<SendWait> {
        let sockets = self.pollout.iter();
        sockets
            .filter_map(|inner| arm_send_wait(inner, waker))
            .collect()
    }
}

/// Wait on a private signal subscribed to the process-global receive signal.
/// Every waiter sees each wake even when another thread drains the shared fd.
fn wait_ready_shared(
    set: &PollSet,
    deadline: Option<Instant>,
    cancel: Option<&PollCancel>,
) -> Result<Ready, PError> {
    let recv_signal = global_recv_signal().subscribe();
    // Native blocking sockets wake threads, not the readiness fd. Forward
    // their wakeups into the fd for the duration of this wait.
    let waker = std::task::Waker::from(Arc::new(ForwardRecvWake(recv_signal.clone())));
    let _registrations: Vec<_> = set
        .pollin
        .iter()
        .filter(|inner| inner.materialized.read().is_none())
        .filter_map(|inner| inner.blocking_socket_in_use())
        .map(|sock| sock.register_recv_waker(waker.clone()))
        .collect();
    if let Some(cancel) = cancel {
        cancel.register(&waker);
    }

    recv_signal.park_begin();
    let result = loop {
        let _send_waits = set.arm_send_waits(&waker);
        let ready = set.poll();
        let canceled = cancel.is_some_and(PollCancel::is_canceled);
        if canceled || !ready.as_ref().is_ok_and(Vec::is_empty) {
            break ready;
        }
        let wait_dur = match deadline {
            Some(d) => {
                let now = Instant::now();
                if now >= d {
                    break ready;
                }
                d - now
            }
            None => Duration::MAX,
        };
        set.fds.wait(&recv_signal, wait_dur);
    };
    recv_signal.park_end();
    result
}

/// Descriptors that are polled next to sockets.
#[derive(Default)]
pub(crate) struct Fds(#[cfg(unix)] Vec<libc::pollfd>);

#[cfg(unix)]
impl Fds {
    /// From `(descriptor, events)` pairs with the event bits of libzmq.
    pub(crate) fn new(fds: &[(i32, i32)]) -> PyResult<Self> {
        let interest = |&(fd, events): &(i32, i32)| {
            let wanted = EVENT_BITS.iter().filter(|(bit, _)| events & bit != 0);
            libc::pollfd {
                fd,
                events: wanted.fold(0, |all, (_, event)| all | event),
                revents: 0,
            }
        };
        Ok(Self(fds.iter().map(interest).collect()))
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn poll(&self) -> Ready {
        let mut fds = self.0.clone();
        if fds.is_empty() || crate::notify::poll(&mut fds, Duration::ZERO) <= 0 {
            return vec![];
        }
        let hit = fds.iter().filter(|fd| fd.revents != 0);
        hit.map(|fd| (i64::from(!fd.fd), zmq_events(fd.revents)))
            .collect()
    }

    /// Until a wake of `signal`, an event, or `timeout`.
    fn wait(&self, signal: &ReadinessSignal, timeout: Duration) {
        if self.0.is_empty() {
            signal.wait_timeout(timeout);
            return;
        }
        let mut fds = self.0.clone();
        fds.push(libc::pollfd {
            fd: signal.fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        crate::notify::poll(&mut fds, timeout);
        signal.wait_timeout(Duration::ZERO);
    }
}

#[cfg(unix)]
const EVENT_BITS: [(i32, i16); 3] = [
    (POLLIN, libc::POLLIN),
    (POLLOUT, libc::POLLOUT),
    (POLLPRI, libc::POLLPRI),
];

/// As in libzmq, everything else is an error.
#[cfg(unix)]
fn zmq_events(revents: i16) -> i32 {
    let mut known = 0;
    let mut events = 0;
    for (bit, event) in EVENT_BITS {
        known |= event;
        if revents & event != 0 {
            events |= bit;
        }
    }
    if revents & !known != 0 {
        events |= POLLERR;
    }
    events
}

#[cfg(not(unix))]
impl Fds {
    pub(crate) fn new(fds: &[(i32, i32)]) -> PyResult<Self> {
        if fds.is_empty() {
            Ok(Self())
        } else {
            Err(crate::error::not_implemented("poll of descriptors"))
        }
    }

    fn is_empty(&self) -> bool {
        true
    }

    fn poll(&self) -> Ready {
        vec![]
    }

    fn wait(&self, signal: &ReadinessSignal, timeout: Duration) {
        signal.wait_timeout(timeout);
    }
}
