use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

/// Native callbacks can run while an inproc producer owns its queue lock.
/// Windows Python hooks must be dispatched outside the producer call stack.
pub(crate) fn receive_callback(
    ready: Arc<ReadinessSignal>,
    all_ready: Arc<ReadinessSignal>,
    _runtime: &tokio::runtime::Handle,
) -> (
    Arc<dyn Fn() + Send + Sync>,
    Option<tokio::task::JoinHandle<()>>,
) {
    let callback: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        ready.signal();
        all_ready.signal();
    });
    native_callback(callback, _runtime)
}

pub(crate) fn native_callback(
    callback: Arc<dyn Fn() + Send + Sync>,
    _runtime: &tokio::runtime::Handle,
) -> (
    Arc<dyn Fn() + Send + Sync>,
    Option<tokio::task::JoinHandle<()>>,
) {
    #[cfg(unix)]
    {
        (callback, None)
    }
    #[cfg(windows)]
    {
        let (wake, task) = deferred_callback(callback, _runtime);
        (wake, Some(task))
    }
}

#[cfg(any(windows, test))]
fn deferred_callback(
    callback: Arc<dyn Fn() + Send + Sync>,
    runtime: &tokio::runtime::Handle,
) -> (Arc<dyn Fn() + Send + Sync>, tokio::task::JoinHandle<()>) {
    let pending = Arc::new(AtomicBool::new(false));
    let signal = Arc::new(omq_tokio::engine::StateSignal::new());
    let task_pending = pending.clone();
    let task_signal = signal.clone();
    let task = runtime.spawn(async move {
        loop {
            task_signal
                .wait_until(|| task_pending.load(Ordering::Acquire))
                .await;
            // Clear before dispatch: a wake during a Python callback keeps
            // a fresh permit for the next iteration.
            if task_pending.swap(false, Ordering::AcqRel) {
                callback();
            }
        }
    });
    let wake = Arc::new(move || {
        if !pending.swap(true, Ordering::AcqRel) {
            signal.notify_changed();
        }
    });
    (wake, task)
}

#[cfg(windows)]
use pyo3::prelude::*;
#[cfg(windows)]
use pyo3::types::PyAny;

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub(crate) use unix::{EventFdSignal as UnixSignal, poll};
#[cfg(windows)]
pub(crate) use windows::WindowsSignal;

#[cfg(any(windows, test))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum AsyncCallbackState {
    #[default]
    Idle,
    Scheduled,
    ScheduledPending,
}

#[cfg(any(windows, test))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DispatchClaim {
    pub async_callback: bool,
    pub sync_event: bool,
}

#[cfg(any(windows, test))]
#[derive(Debug, Default)]
pub(crate) struct CallbackDispatch {
    state: AsyncCallbackState,
}

#[cfg(any(windows, test))]
impl CallbackDispatch {
    pub fn claim(&mut self, callback_enabled: bool, sync_enabled: bool) -> DispatchClaim {
        let async_callback = if callback_enabled {
            match self.state {
                AsyncCallbackState::Idle => {
                    self.state = AsyncCallbackState::Scheduled;
                    true
                }
                AsyncCallbackState::Scheduled | AsyncCallbackState::ScheduledPending => {
                    self.state = AsyncCallbackState::ScheduledPending;
                    false
                }
            }
        } else {
            false
        };
        DispatchClaim {
            async_callback,
            // Sync waiters must not depend on an async drain completing.
            sync_event: sync_enabled,
        }
    }

    pub fn finish(&mut self) -> bool {
        let needs_followup = self.state == AsyncCallbackState::ScheduledPending;
        self.state = AsyncCallbackState::Idle;
        needs_followup
    }

    pub fn abort(&mut self) {
        self.state = AsyncCallbackState::Idle;
    }
}

/// Internal backend for the socket wakeup primitive.
///
/// The shared `ReadinessSignal` facade exposes the generic park/wake interface;
/// the backend carries the platform-specific wake transport.
#[cfg(unix)]
type SignalBackend = UnixSignal;

#[cfg(windows)]
type SignalBackend = WindowsSignal;

/// Platform-agnostic readiness signal for async socket wake-up paths.
///
/// The `parking` flag avoids syscalls on the hot path. The consumer
/// sets it before sleeping; the producer only writes to the backend
/// wake transport when it sees the flag.
///
/// Both sides store, then load: the consumer its flag or subscription, then
/// the queue; the producer the queue, then the flag and subscriptions. A
/// sequentially consistent fence between the two steps on each side makes
/// sure at least one of them sees the other. Release and acquire alone let
/// both miss, and the consumer sleeps with a message queued.
pub(crate) struct ReadinessSignal {
    parking: AtomicBool,
    backend: SignalBackend,
    listener_count: AtomicUsize,
    listeners: Mutex<Vec<Weak<Self>>>,
}

impl ReadinessSignal {
    pub fn new() -> Self {
        Self {
            parking: AtomicBool::new(false),
            backend: SignalBackend::new(),
            listener_count: AtomicUsize::new(0),
            listeners: Mutex::new(Vec::new()),
        }
    }

    /// Wake waiters after a queue or protocol state change.
    pub fn signal(&self) {
        // Order the caller's change before both loads below.
        fence(Ordering::SeqCst);
        #[cfg(unix)]
        {
            self.backend.signal(self.parking.load(Ordering::Acquire));
        }
        #[cfg(windows)]
        {
            self.backend.signal(self.parking.load(Ordering::Acquire));
        }
        if self.listener_count.load(Ordering::Acquire) != 0 {
            let mut listeners = self.listeners.lock().unwrap();
            let live: Vec<_> = listeners.iter().filter_map(Weak::upgrade).collect();
            listeners.retain(|listener| listener.strong_count() != 0);
            self.listener_count
                .store(listeners.len(), Ordering::Release);
            drop(listeners);
            for listener in live {
                listener.force_wake();
            }
        }
    }

    /// Give each blocking waiter its own wake transport. A receive signal
    /// wakes every waiter, even when another thread drains the shared fd.
    /// Check the queue after this call and before waiting.
    pub fn subscribe(&self) -> Arc<Self> {
        let listener = Arc::new(Self::new());
        let mut listeners = self.listeners.lock().unwrap();
        listeners.retain(|listener| listener.strong_count() != 0);
        listeners.push(Arc::downgrade(&listener));
        self.listener_count
            .store(listeners.len(), Ordering::Release);
        drop(listeners);
        fence(Ordering::SeqCst);
        listener
    }

    pub fn force_wake(&self) {
        self.backend.force_wake();
    }

    #[cfg(windows)]
    pub fn mark_drain_complete(&self) {
        self.backend.mark_drain_complete();
    }

    /// Ask for a wake on the next [`signal`](Self::signal). Check the queue
    /// after this call and before waiting.
    pub fn park_begin(&self) {
        self.parking.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
    }

    pub fn park_end(&self) {
        self.parking.store(false, Ordering::Relaxed);
    }

    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        self.backend.wait_timeout(timeout)
    }

    #[cfg(unix)]
    pub fn fd(&self) -> i32 {
        self.backend.fd()
    }

    #[cfg(not(unix))]
    pub fn fd(&self) -> i32 {
        -1
    }

    #[cfg(unix)]
    pub fn dup_fd(&self) -> std::io::Result<std::os::fd::OwnedFd> {
        self.backend.dup_fd()
    }

    #[cfg(windows)]
    pub fn set_wakeup_hooks(
        &self,
        async_callback: Option<Py<PyAny>>,
        sync_event: Option<Py<PyAny>>,
    ) {
        self.backend.set_wakeup_hooks(async_callback, sync_event);
    }

    #[cfg(windows)]
    pub fn set_wakeup_mode(&self, mode: u32) {
        self.backend.set_wakeup_mode(mode);
    }

    #[cfg(windows)]
    pub fn clear_wakeup_mode(&self, mode: u32) {
        self.backend.clear_wakeup_mode(mode);
    }

    /// Permanently arm the signal so wakeups are emitted even when no
    /// thread is currently parked in the wait loop.
    pub fn arm_persistent(&self) {
        self.park_begin();
    }
}

#[cfg(test)]
mod tests {
    use super::{CallbackDispatch, ReadinessSignal};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn shared_receive_signal_wakes_each_subscriber() {
        let shared = ReadinessSignal::new();
        let first = shared.subscribe();
        let second = shared.subscribe();
        first.park_begin();
        second.park_begin();
        shared.signal();
        assert!(first.wait_timeout(Duration::ZERO));
        assert!(second.wait_timeout(Duration::ZERO));
        first.park_end();
        second.park_end();
    }

    /// Race a waiter that announces itself and then checks the queue against
    /// a producer that fills the queue and then signals. An empty check must
    /// come with a wake. Without the fences this fails under Miri, and now and
    /// then on a CPU that runs an acquire load before an earlier store.
    fn waiter_never_misses(announce: fn(&Arc<ReadinessSignal>) -> Arc<ReadinessSignal>) {
        let rounds = if cfg!(miri) { 20 } else { 100_000 };
        let slot = std::sync::Mutex::new((Arc::default(), Arc::new(ReadinessSignal::new())));
        let (started, finished) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let missed = std::thread::scope(|scope| {
            scope.spawn(|| {
                for round in 1..=rounds {
                    let (queued, signal): (Arc<AtomicBool>, Arc<ReadinessSignal>);
                    loop {
                        if started.load(Ordering::Acquire) == round {
                            (queued, signal) = slot.lock().unwrap().clone();
                            break;
                        }
                        std::thread::yield_now();
                    }
                    finished.store(2 * round - 1, Ordering::Release);
                    for _ in 0..round % 32 {
                        std::hint::spin_loop();
                    }
                    queued.store(true, Ordering::Release);
                    signal.signal();
                    finished.store(2 * round, Ordering::Release);
                }
            });
            (1..=rounds)
                .filter(|&round| {
                    let queued = Arc::new(AtomicBool::new(false));
                    let signal = Arc::new(ReadinessSignal::new());
                    *slot.lock().unwrap() = (queued.clone(), signal.clone());
                    started.store(round, Ordering::Release);
                    while finished.load(Ordering::Acquire) < 2 * round - 1 {
                        std::thread::yield_now();
                    }
                    let waiter = announce(&signal);
                    let sleeps = !queued.load(Ordering::Acquire);
                    while finished.load(Ordering::Acquire) < 2 * round {
                        std::thread::yield_now();
                    }
                    sleeps && !waiter.wait_timeout(Duration::ZERO)
                })
                .count()
        });
        assert_eq!(missed, 0, "waits without a wake although a message came");
    }

    #[test]
    fn first_park_never_misses_a_message() {
        waiter_never_misses(|signal| {
            signal.park_begin();
            signal.clone()
        });
    }

    #[test]
    fn new_subscriber_never_misses_a_message() {
        waiter_never_misses(|signal| signal.subscribe());
    }

    #[test]
    fn native_callback_defers_hooks_and_preserves_a_wake_during_dispatch() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::{Arc, Mutex};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        type Wake = Arc<dyn Fn() + Send + Sync>;
        let followup = Arc::new(Mutex::new(None::<Wake>));
        let callback_calls = calls.clone();
        let callback_followup = followup.clone();
        let callback = Arc::new(move || {
            if callback_calls.fetch_add(1, Ordering::Relaxed) == 0 {
                let wake = callback_followup.lock().unwrap().clone().unwrap();
                wake();
            }
        });
        let (wake, task) = super::deferred_callback(callback, runtime.handle());
        *followup.lock().unwrap() = Some(wake.clone());
        for _ in 0..32 {
            wake();
        }
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "producer must never invoke hooks"
        );
        runtime.block_on(async {
            tokio::task::yield_now().await;
        });
        assert_eq!(
            calls.load(Ordering::Relaxed),
            2,
            "one coalesced batch and its followup"
        );
        task.abort();
        followup.lock().unwrap().take();
    }

    #[test]
    fn parking_state_tracks_wait_loop() {
        let signal = ReadinessSignal::new();
        signal.park_begin();
        assert!(signal.parking.load(Ordering::Acquire));
        signal.park_end();
        assert!(!signal.parking.load(Ordering::Acquire));
    }

    #[test]
    fn callback_dispatch_coalesces_one_followup() {
        let mut dispatch = CallbackDispatch::default();

        assert!(dispatch.claim(true, false).async_callback);
        assert!(!dispatch.claim(true, false).async_callback);
        assert!(!dispatch.claim(true, false).async_callback);
        assert!(dispatch.finish());
        assert!(dispatch.claim(true, false).async_callback);
    }

    #[test]
    fn failed_callback_dispatch_can_be_claimed_again() {
        let mut dispatch = CallbackDispatch::default();

        assert!(dispatch.claim(true, false).async_callback);
        dispatch.abort();

        assert!(dispatch.claim(true, false).async_callback);
    }

    #[test]
    fn sync_dispatch_is_independent_of_async_coalescing() {
        let mut dispatch = CallbackDispatch::default();

        assert!(dispatch.claim(true, true).sync_event);
        let claim = dispatch.claim(true, true);

        assert!(!claim.async_callback);
        assert!(claim.sync_event);
    }
}
