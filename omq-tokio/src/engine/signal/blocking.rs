//! Blocking-thread wakeups: parked receive callers, deferred user wakers,
//! and receive cancellation.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use smallvec::SmallVec;

use super::park::Parker;

/// Naps of a blocking call inside a Tokio task, each twice as long as the last.
const SHORTEST_NAP: Duration = Duration::from_micros(20);
const LONGEST_NAP: Duration = Duration::from_millis(10);

#[derive(Debug)]
struct Unpark(Parker);

impl std::task::Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    // Every call wakes this same OS thread. Retain no future or socket state.
    static BLOCKING_UNPARK: Arc<Unpark> = Arc::new(Unpark(Parker::current()));
}

#[derive(Debug, Default)]
struct Woken(AtomicBool);

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

thread_local! {
    /// Kept, so that a blocking call allocates nothing.
    static YIELD_WOKEN: Arc<Woken> = Arc::default();
}

/// Whether the calling thread runs the tasks of a Tokio runtime. That runtime
/// keeps the wake of a `yield_now` until the running task has returned.
fn wakes_are_deferred() -> bool {
    let woken = YIELD_WOKEN.try_with(Arc::clone).unwrap_or_default();
    woken.0.store(false, Ordering::Relaxed);
    let waker = std::task::Waker::from(woken.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    let _ = std::pin::pin!(tokio::task::yield_now()).poll(&mut cx);

    !woken.0.load(Ordering::Relaxed)
}

/// Poll `future` on the calling thread and park it between wakeups.
///
/// Unlike a wait on a std channel, the thread may park again in a child
/// forked after it parked here. omq-libzmq waits through it.
///
/// The caller may be a Tokio task that cannot return before this does. Its
/// budget for channel operations would run out for good, so `future` is polled
/// without one. Wakes that its runtime defers never come, so the thread looks
/// again by itself after short naps.
#[doc(hidden)]
pub fn block_on<F: Future>(future: F) -> F::Output {
    let unpark = BLOCKING_UNPARK
        .try_with(Arc::clone)
        // A later TLS destructor may still need to perform a blocking call.
        .unwrap_or_else(|_| Arc::new(Unpark(Parker::current())));
    // After a fork the cached parker belongs to the parent.
    let unpark = if unpark.0.is_current() {
        unpark
    } else {
        Arc::new(Unpark(Parker::current()))
    };
    let parker = unpark.0.clone();
    let waker = std::task::Waker::from(unpark);
    let mut cx = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(tokio::task::unconstrained(future));
    let mut naps = None;

    loop {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }

        let nap = naps.get_or_insert_with(|| wakes_are_deferred().then_some(SHORTEST_NAP));
        if let Some(nap) = nap {
            parker.park_timeout(*nap);
            *nap = LONGEST_NAP.min(*nap * 2);
        } else {
            parker.park();
        }
    }
}

/// Registered OS threads awaiting socket data. Ready receives never register.
///
/// Each call owns its waiter. A producer wakes every armed caller once; one
/// caller cannot replace another clone's thread or consume its wake token.
#[derive(Debug)]
pub(crate) struct BlockingSignal {
    active: AtomicUsize,
    waiters: Mutex<Vec<Arc<BlockingThread>>>,
}

#[derive(Debug)]
struct BlockingThread {
    target: WakeTarget,
    armed: AtomicBool,
}

#[derive(Debug)]
enum WakeTarget {
    /// A parked receive. One wake per arm.
    Thread(Parker),
    /// A foreign readiness waiter. Woken on every publication.
    Waker(std::task::Waker),
}

struct CachedBlockingThread {
    signal: Weak<BlockingSignal>,
    state: Arc<BlockingThread>,
}

thread_local! {
    // Weak signals retain no socket resources. Thread exit releases cached
    // waiters; new registrations prune sockets that have already closed.
    static BLOCKING_THREADS: RefCell<Vec<CachedBlockingThread>> = const { RefCell::new(Vec::new()) };
}

fn blocking_thread(signal: &Arc<BlockingSignal>) -> Arc<BlockingThread> {
    let new = || {
        Arc::new(BlockingThread {
            target: WakeTarget::Thread(Parker::current()),
            armed: AtomicBool::new(true),
        })
    };

    BLOCKING_THREADS
        .try_with(|cache| {
            let mut cache = cache.borrow_mut();
            if let Some(cached) = cache.iter().find(|cached| {
                cached.signal.as_ptr() == Arc::as_ptr(signal)
                // Active guards and the signal's list own other references.
                // A nested call must get a separate waiter.
                && Arc::strong_count(&cached.state) == 1
                // After a fork the cached parker belongs to the parent.
                && matches!(&cached.state.target, WakeTarget::Thread(parker) if parker.is_current())
            }) {
                return cached.state.clone();
            }

            cache.retain(|cached| cached.signal.strong_count() != 0);
            let state = new();
            cache.push(CachedBlockingThread {
                signal: Arc::downgrade(signal),
                state: state.clone(),
            });

            state
        })
        .unwrap_or_else(|_| new()) // Thread-local teardown is outside steady state.
}

/// Receive guards this thread holds, and user wakers deferred until the
/// outermost one releases.
struct ReceiveGuards {
    held: Cell<usize>,
    pending: Cell<bool>,
    deferred: RefCell<Vec<Arc<BlockingThread>>>,
}

thread_local! {
    static RECEIVE_GUARDS: ReceiveGuards = const {
        ReceiveGuards {
            held: Cell::new(0),
            pending: Cell::new(false),
            deferred: RefCell::new(Vec::new()),
        }
    };
}

/// A receive guard was acquired on this thread.
#[inline]
pub(crate) fn enter_receive_guard() {
    let _ = RECEIVE_GUARDS.try_with(|guards| guards.held.set(guards.held.get() + 1));
}

/// A receive guard was released. The outermost release runs deferred wakers.
#[inline]
pub(crate) fn leave_receive_guard() {
    let wakers = RECEIVE_GUARDS.try_with(|guards| {
        let held = guards.held.get().saturating_sub(1);
        guards.held.set(held);
        (held == 0 && guards.pending.replace(false))
            .then(|| std::mem::take(&mut *guards.deferred.borrow_mut()))
    });

    if let Ok(Some(wakers)) = wakers {
        run_wakers(wakers);
    }
}

fn defer_wakers(wakers: &mut SmallVec<[Arc<BlockingThread>; 4]>) -> bool {
    RECEIVE_GUARDS
        .try_with(|guards| {
            if guards.held.get() == 0 {
                return false;
            }

            guards.deferred.borrow_mut().extend(wakers.drain(..));
            guards.pending.set(true);
            true
        })
        .unwrap_or(false)
}

fn run_wakers(wakers: impl IntoIterator<Item = Arc<BlockingThread>>) {
    for waiter in wakers {
        if let WakeTarget::Waker(waker) = &waiter.target {
            waker.wake_by_ref();
        }
    }
}

pub(crate) struct BlockingWaiter<'a> {
    signal: &'a BlockingSignal,
    state: Arc<BlockingThread>,
}

impl BlockingSignal {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            waiters: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn register(self: &Arc<Self>) -> BlockingWaiter<'_> {
        let state = blocking_thread(self);
        state.armed.store(true, Ordering::SeqCst);
        let mut waiters = self.waiters.lock().unwrap();
        waiters.push(state.clone());
        self.active.fetch_add(1, Ordering::SeqCst);

        BlockingWaiter {
            signal: self,
            state,
        }
    }

    /// Publication precedes this call. Registration precedes the receiver's
    /// recheck. The fences prevent both sides from missing one another.
    #[inline]
    pub(crate) fn wake(&self) {
        fence(Ordering::SeqCst);
        self.wake_after_fence();
    }

    /// Publication must precede a `SeqCst` fence before calling this method.
    /// A preceding `DataSignal::mark` already provides that fence.
    #[inline]
    pub(crate) fn wake_after_fence(&self) {
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }

        let mut wakers = SmallVec::<[Arc<BlockingThread>; 4]>::new();
        {
            let waiters = self.waiters.lock().unwrap();
            for waiter in waiters.iter() {
                match &waiter.target {
                    WakeTarget::Thread(thread) => {
                        if waiter.armed.swap(false, Ordering::AcqRel) {
                            thread.unpark();
                        }
                    }
                    WakeTarget::Waker(_) => wakers.push(waiter.clone()),
                }
            }
        }

        // User wakers can reenter registration or panic. Keep them outside
        // the waiter lock, including their clone/drop callbacks. Under a
        // receive guard they wait until the guard releases, so a waker may
        // also reenter receive.
        if wakers.is_empty() || defer_wakers(&mut wakers) {
            return;
        }

        run_wakers(wakers);
    }

    /// Wake `waker` on every publication until the registration drops.
    /// The caller rechecks its queue after registering.
    pub(crate) fn register_waker(self: &Arc<Self>, waker: std::task::Waker) -> WakerRegistration {
        let state = Arc::new(BlockingThread {
            target: WakeTarget::Waker(waker),
            armed: AtomicBool::new(true),
        });
        self.waiters.lock().unwrap().push(state.clone());
        self.active.fetch_add(1, Ordering::SeqCst);

        WakerRegistration {
            signal: self.clone(),
            state,
        }
    }

    fn unregister(&self, state: &Arc<BlockingThread>) {
        let mut waiters = self.waiters.lock().unwrap();
        waiters.retain(|waiter| !Arc::ptr_eq(waiter, state));
        self.active.fetch_sub(1, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn has_waiter(&self, thread: std::thread::ThreadId) -> bool {
        self.waiters.lock().unwrap().iter().any(|waiter| {
            matches!(&waiter.target, WakeTarget::Thread(t) if t.thread_id() == thread)
                && waiter.armed.load(Ordering::Acquire)
        })
    }
}

impl BlockingWaiter<'_> {
    pub(crate) fn park(&self) {
        if self.state.armed.load(Ordering::Acquire)
            && let WakeTarget::Thread(parker) = &self.state.target
        {
            parker.park();
        }
    }

    pub(crate) fn park_timeout(&self, timeout: Duration) {
        if self.state.armed.load(Ordering::Acquire)
            && let WakeTarget::Thread(parker) = &self.state.target
        {
            parker.park_timeout(timeout);
        }
    }

    #[inline]
    pub(crate) fn prepare_sleep(&self) {
        // Order registration before the queue recheck, including rearming an
        // existing waiter after a spurious wake or another clone's drain.
        self.state.armed.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }
}

impl Drop for BlockingWaiter<'_> {
    fn drop(&mut self) {
        self.signal.unregister(&self.state);
    }
}

/// Owned [`BlockingSignal::register_waker`] registration.
#[derive(Debug)]
pub(crate) struct WakerRegistration {
    signal: Arc<BlockingSignal>,
    state: Arc<BlockingThread>,
}

impl Drop for WakerRegistration {
    fn drop(&mut self) {
        self.signal.unregister(&self.state);
    }
}

/// Cancellation handle for blocking receive calls.
#[derive(Debug)]
pub struct BlockingRecvCancel {
    canceled: AtomicBool,
    /// [`current_thread_token`] of the thread that
    /// [`Self::register_current_thread_once`] registered, or 0.
    registered: AtomicU64,
    threads: Mutex<CancelThreads>,
}

/// A number that no other thread of the process ever has, and never 0. Reading
/// it is cheaper than a [`Parker`].
#[inline]
fn current_thread_token() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local!(static TOKEN: u64 = NEXT.fetch_add(1, Ordering::Relaxed));
    TOKEN.with(|token| *token)
}

/// The threads that `cancel` wakes.
#[derive(Debug, Default)]
struct CancelThreads {
    /// Registered until another thread registers.
    registered: Option<Parker>,
    /// Registered for the duration of a call. Calls of several threads can
    /// overlap and end in any order.
    calls: Vec<(u64, Parker)>,
    next_call: u64,
}

impl BlockingRecvCancel {
    /// Create a cancel handle in the active state.
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self {
            canceled: AtomicBool::new(false),
            registered: AtomicU64::new(0),
            threads: Mutex::default(),
        }
    }

    /// Cancel current and future receive waits.
    #[inline]
    pub fn cancel(&self) {
        self.canceled.store(true, Ordering::Release);
        let threads = self.threads.lock().unwrap();
        let calls = threads.calls.iter().map(|(_, thread)| thread);
        for thread in threads.registered.iter().chain(calls) {
            thread.unpark();
        }
    }

    /// Returns whether this handle has been canceled.
    #[inline]
    #[must_use]
    pub fn is_canceled(&self) -> bool {
        self.canceled.load(Ordering::Acquire)
    }

    /// Let `cancel` wake `thread` until the guard drops.
    #[inline]
    pub(crate) fn register(&self, thread: &Parker) -> BlockingRecvCancelGuard<'_> {
        let mut threads = self.threads.lock().unwrap();
        let call = threads.next_call;
        threads.next_call += 1;
        threads.calls.push((call, thread.clone()));
        drop(threads);

        if self.is_canceled() {
            thread.unpark();
        }

        BlockingRecvCancelGuard { cancel: self, call }
    }

    /// Register the current OS thread once for repeated cancelable receives.
    ///
    /// This avoids per-call registration when a foreign binding owns the
    /// blocking socket thread. A call from another thread moves the
    /// registration to that one.
    pub fn register_current_thread_once(&self) {
        let token = current_thread_token();
        if self.registered.load(Ordering::Acquire) == token {
            return;
        }

        let thread = Parker::current();
        let mut threads = self.threads.lock().unwrap();
        threads.registered = Some(thread.clone());
        self.registered.store(token, Ordering::Release);
        drop(threads);

        if self.is_canceled() {
            thread.unpark();
        }
    }

    #[inline]
    fn end_call(&self, call: u64) {
        let mut threads = self.threads.lock().unwrap();
        threads.calls.retain(|(id, _)| *id != call);
    }
}

impl Default for BlockingRecvCancel {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) struct BlockingRecvCancelGuard<'a> {
    cancel: &'a BlockingRecvCancel,
    call: u64,
}

impl Drop for BlockingRecvCancelGuard<'_> {
    fn drop(&mut self) {
        self.cancel.end_call(self.call);
    }
}

#[cfg(test)]
mod tests;
