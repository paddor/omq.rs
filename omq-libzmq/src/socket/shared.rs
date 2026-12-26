//! Socket types that several threads may use at once: CLIENT, SERVER and the
//! others that libzmq calls thread-safe. All other types pay nothing for this.

use std::collections::VecDeque;
use std::ffi::c_int;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use omq_tokio::SocketType;
use omq_tokio::proto::PeerProperties;
use rustc_hash::FxHashMap;

use super::OmqSocket;
use super::state::Staged;
use crate::error::{ENOTSOCK, ETERM};
use crate::handle::SocketRef;
use crate::notify::NotifyHandle;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A number for the calling thread.
fn thread_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static ID: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    ID.with(|id| *id)
}

/// What the threads of one socket share. Its receive queues are for one
/// thread, so the threads take turns.
#[derive(Debug, Default)]
pub(crate) struct Shared {
    turns: Mutex<Turns>,
    /// `zmq_close` was called. Other threads may still be in a call.
    closed: AtomicBool,
    /// PEER only, the other types send single frames: each thread sends whole
    /// messages of its own.
    staged: Option<Mutex<FxHashMap<u64, Staged>>>,
}

#[derive(Debug, Default)]
struct Turns {
    /// Threads that wait for input, in a receive or a poll. One descriptor
    /// wakes them all, see [`RecvTurn`].
    waiting: usize,
    /// PEER only: the thread that the unread frames in [`super::RecvState`]
    /// belong to, and those of other threads. Each gets whole messages.
    owner: u64,
    unread: FxHashMap<u64, Unread>,
}

/// Frames that follow the ones a thread has received.
#[derive(Debug, Default)]
struct Unread {
    plain: VecDeque<Bytes>,
    authenticated: VecDeque<(Bytes, Arc<PeerProperties>)>,
}

fn without_properties(
    plain: &mut VecDeque<Bytes>,
    authenticated: &mut VecDeque<(Bytes, Arc<PeerProperties>)>,
) {
    authenticated.extend(plain.drain(..).map(|frame| (frame, Arc::default())));
}

impl Shared {
    /// `None` for a type that only one thread at a time may use.
    pub(super) fn new(socket_type: SocketType) -> Option<Box<Self>> {
        use SocketType::{Channel, Client, Dish, Gather, Peer, Radio, Scatter, Server};
        let single_frame = matches!(
            socket_type,
            Client | Server | Radio | Dish | Scatter | Gather | Channel
        );
        (single_frame || socket_type == Peer).then(|| {
            Box::new(Self {
                staged: (!single_frame).then(Mutex::default),
                ..Self::default()
            })
        })
    }

    pub(super) fn close(&self) {
        // Release: pairs with the load in `OmqSocket::ended`.
        self.closed.store(true, Ordering::Release);
    }

    /// The frames that the calling thread has staged.
    pub(crate) fn take_staged(&self) -> Staged {
        let staged = self.staged.as_ref();
        staged
            .and_then(|staged| lock(staged).remove(&thread_id()))
            .unwrap_or_default()
    }

    pub(crate) fn keep_staged(&self, frames: Staged) {
        if let Some(staged) = self.staged.as_ref().filter(|_| !frames.is_empty()) {
            lock(staged).insert(thread_id(), frames);
        }
    }

    fn take_turn(&self, socket: &OmqSocket) -> MutexGuard<'_, Turns> {
        let mut turns = lock(&self.turns);
        if socket.socket_type == SocketType::Peer {
            turns.switch_unread(socket);
        }
        turns
    }
}

impl Turns {
    /// Put the unread frames of the calling thread in place.
    fn switch_unread(&mut self, socket: &OmqSocket) {
        let thread = thread_id();
        let last = std::mem::replace(&mut self.owner, thread);
        if last == thread {
            return;
        }

        let recv = &socket.recv;
        let mut plain = lock(&recv.drain);
        // SAFETY: the calling thread has the turn.
        let authenticated = unsafe { recv.authenticated_drain.get() };
        let own = self.unread.remove(&thread).unwrap_or_default();
        // Relaxed: only read with the turn.
        recv.drain_nonempty
            .store(!own.plain.is_empty(), Ordering::Relaxed);
        let left = Unread {
            plain: std::mem::replace(&mut *plain, own.plain),
            authenticated: std::mem::replace(authenticated, own.authenticated),
        };
        if !left.plain.is_empty() || !left.authenticated.is_empty() {
            self.unread.insert(last, left);
        }
    }
}

/// The right to use the receive queues of a socket. Must not be held during a
/// wait or while code of the application runs.
///
/// Of a thread-safe socket, only one thread has it at a time. One descriptor
/// tells all of them about input, and only once until it is reset. So nobody
/// resets it without the turn, and whoever gives the turn back while others
/// wait looks for more input and signals again. For the other types, the
/// application sees to it that no two threads are here.
pub(crate) struct RecvTurn<'a> {
    socket: &'a OmqSocket,
    turns: Option<MutexGuard<'a, Turns>>,
    /// The descriptor was reset after a wait.
    reset: bool,
}

impl OmqSocket {
    #[inline]
    pub(crate) fn recv_turn(&self) -> RecvTurn<'_> {
        let shared = self.shared.as_deref();
        RecvTurn {
            socket: self,
            turns: shared.map(|shared| shared.take_turn(self)),
            reset: false,
        }
    }

    /// The error of every call from now on: the context was shut down, or
    /// another thread has closed this thread-safe socket.
    pub(crate) fn ended(&self) -> Option<c_int> {
        if self.ctx.is_effectively_terminated() {
            return Some(ETERM);
        }
        let shared = self.shared.as_ref()?;
        // Acquire: pairs with the store in `Shared::close`.
        shared.closed.load(Ordering::Acquire).then_some(ENOTSOCK)
    }
}

impl<'a> RecvTurn<'a> {
    #[inline]
    pub(crate) fn socket(&self) -> &'a OmqSocket {
        self.socket
    }

    /// Let other threads receive. The caller has all it needs.
    #[inline]
    pub(crate) fn end(&mut self) {
        if let Some(turns) = self.turns.take() {
            // An application may wait for `ZMQ_FD` meanwhile, which does not
            // count as a thread that waits.
            let watched = self.reset && self.socket.notify.is_watched();
            give_back(self.socket, turns, watched);
        }
    }

    /// The socket keeps the properties of its peers from now on. The rest of
    /// each message that a thread has begun to read has none.
    pub(super) fn keep_properties(&mut self) {
        let recv = &self.socket.recv;
        // SAFETY: the calling thread has the turn.
        let authenticated = unsafe { recv.authenticated_drain.get() };
        without_properties(&mut lock(&recv.drain), authenticated);
        // Relaxed: only read with the turn.
        recv.drain_nonempty.store(false, Ordering::Relaxed);

        let unread = self
            .turns
            .iter_mut()
            .flat_map(|turns| turns.unread.values_mut());
        for frames in unread {
            without_properties(&mut frames.plain, &mut frames.authenticated);
        }
    }

    /// Wait for a signal and reset it. The caller found no input before, and
    /// has to look again. Fails with `EINTR` when a signal handler ended the
    /// wait, but as in libzmq not for a thread-safe socket.
    pub(crate) fn wait(&mut self, timeout_ms: c_int) -> Result<(), c_int> {
        let notify = self.socket.notify.recv_notifier();
        let shared = self.socket.shared.as_deref();
        if let Some(mut turns) = self.turns.take() {
            turns.waiting += 1;
        }

        let waited = notify.wait_for_readable_or_signal(timeout_ms);
        self.turns = shared.map(|shared| shared.take_turn(self.socket));
        if let Some(turns) = &mut self.turns {
            turns.waiting -= 1;
        }

        if waited == Ok(true) {
            notify.drain();
            self.reset = true;
        }
        waited.map(drop).or_else(|errno| match shared {
            Some(_) => Ok(()),
            None => Err(errno),
        })
    }
}

impl Drop for RecvTurn<'_> {
    #[inline]
    fn drop(&mut self) {
        self.end();
    }
}

#[inline(never)]
fn give_back(socket: &OmqSocket, turns: MutexGuard<'_, Turns>, watched: bool) {
    let awaited = turns.waiting > 0 || watched;
    if awaited && (socket.ended().is_some() || crate::poll::input_ready(socket)) {
        socket.notify.recv_notifier().signal();
    }
    drop(turns);
}

/// A thread-safe socket that a thread polls. Its handle stays valid meanwhile,
/// and the thread counts as one that waits for input.
pub(crate) struct Polled<'a>(SocketRef<'a>);

impl<'a> Polled<'a> {
    /// `None` for the other types.
    pub(crate) fn new(socket: SocketRef<'a>) -> Option<Self> {
        lock(&socket.shared.as_ref()?.turns).waiting += 1;
        Some(Self(socket))
    }

    pub(crate) fn socket(&self) -> &OmqSocket {
        &self.0
    }
}

impl Drop for Polled<'_> {
    fn drop(&mut self) {
        if let Some(shared) = &self.0.shared {
            lock(&shared.turns).waiting -= 1;
        }
    }
}
