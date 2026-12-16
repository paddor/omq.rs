#![cfg(target_pointer_width = "64")]

use loom::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering, fence};
use loom::sync::{Arc, Mutex};
use loom::thread;

// Compile the production publication/ledger code with Loom's atomics.
#[path = "../src/network_limit/ledger.rs"]
mod byte_ledger;

// Compile the production transitions against Loom's admission mutex.
#[path = "../src/engine/write_ownership.rs"]
mod write_ownership;

#[test]
fn byte_ledger_conserves_credit_across_two_concurrent_lanes() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);

    model.check(|| {
        let reports = Arc::new([
            byte_ledger::Reports::default(),
            byte_ledger::Reports::default(),
        ]);
        let grants = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
        let mut accounts = [
            byte_ledger::Ledger::default(),
            byte_ledger::Ledger::default(),
        ];

        for index in 0..2 {
            accounts[index].grant(4, &grants[index]);
        }

        let lanes: Vec<_> = (0..2)
            .map(|index| {
                let reports = reports.clone();
                let grants = grants.clone();

                thread::spawn(move || {
                    let credit = grants[index].load(Ordering::Acquire);
                    let spent = index as u64 + 1;
                    reports[index].publish([spent, credit - spent, 1, 0, 0]);
                })
            })
            .collect();

        let mut available = 0;
        let mut spent = 0;

        for _ in 0..2 {
            for index in 0..2 {
                let updates = accounts[index].collect(&reports[index]);
                available += updates.returned;
                spent += updates.spent;
                #[cfg(feature = "dart")]
                assert_eq!((updates.refunded, updates.debt), (0, 0));
                assert_eq!(
                    available + spent + accounts.iter().map(|a| a.held).sum::<u64>(),
                    8
                );

                if available != 0 {
                    available -= 1;
                    accounts[index].grant(1, &grants[index]);
                }
            }
        }

        for lane in lanes {
            lane.join().unwrap();
        }

        for index in 0..2 {
            let updates = accounts[index].collect(&reports[index]);
            available += updates.returned;
            spent += updates.spent;
        }

        assert_eq!(spent, 3);
        assert_eq!(available + accounts.iter().map(|a| a.held).sum::<u64>(), 5);
    });
}

#[test]
fn byte_grant_racing_cancellation_is_returned_or_wakes_the_idle_lane() {
    loom::model(|| {
        let reports = Arc::new(byte_ledger::Reports::default());
        reports.demand.store(1, Ordering::Release);
        let granted = Arc::new(AtomicU64::new(0));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::IDLE, true));

        let allocator = {
            let reports = reports.clone();
            let granted = granted.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                let mut account = byte_ledger::Ledger::default();
                if reports.demand.load(Ordering::Acquire) != 0 {
                    account.grant(8, &granted);
                    signal.mark();
                }

                account
            })
        };

        reports.publish([0; 5]); // Cancel before collecting a concurrent grant.
        signal.begin_drain();
        let returned = granted.load(Ordering::Acquire);
        reports.publish([0, returned, 0, 0, 0]);
        signal.clear_after(true);
        let mut account = allocator.join().unwrap();
        let first = account.collect(&reports);
        assert_eq!(first.returned, returned);

        if account.held != 0 {
            assert!(!signal.is_idle());
        }

        reports.publish([0, granted.load(Ordering::Acquire), 0, 0, 0]);
        let last = account.collect(&reports);
        assert_eq!(first.returned + last.returned, account.granted);
        assert_eq!(account.held, 0);
    });
}

#[test]
fn byte_ledger_handles_cumulative_counter_wrap_without_duplicate_credit() {
    loom::model(|| {
        let reports = byte_ledger::Reports::default();
        let granted = Arc::new(AtomicU64::new(0));
        let mut account = byte_ledger::Ledger::default();
        let initial = u64::MAX - 4;
        account.grant(initial, &granted);
        reports.publish([initial, 0, 1, 0, 0]);
        assert_eq!(account.collect(&reports).spent, initial);

        let allocator = {
            let granted = granted.clone();
            thread::spawn(move || {
                account.grant(8, &granted);
                account
            })
        };

        let observed = granted.load(Ordering::Acquire);
        let credit = observed.wrapping_sub(initial);
        assert!(credit == 0 || credit == 8);

        reports.publish([observed, 0, 1, 0, 0]);
        let mut account = allocator.join().unwrap();
        let first = account.collect(&reports).spent;

        reports.publish([granted.load(Ordering::Acquire), 0, 0, 0, 0]);
        let last = account.collect(&reports).spent;
        assert_eq!(first + last, 8);
        assert_eq!(account.held, 0);
    });
}

#[test]
fn a_drain_pass_resumed_without_a_fence_cannot_lose_a_publication() {
    loom::model(|| {
        let published = Arc::new(AtomicUsize::new(0));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::IDLE, true));

        let producer = {
            let published = published.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                for _ in 0..2 {
                    published.fetch_add(1, Ordering::Release);
                    signal.mark();
                }
            })
        };

        // Two passes without a clear between them, as a receiver takes one
        // message per call. Only a pass that writes the state fences.
        signal.begin_drain();
        let mut seen = published.load(Ordering::Acquire);
        signal.begin_drain();
        seen = seen.max(published.load(Ordering::Acquire));
        signal.clear_after(true);
        producer.join().unwrap();
        assert!(seen == 2 || !signal.is_idle());
    });
}

#[test]
fn byte_grant_publication_cannot_be_lost_during_lane_drain() {
    loom::model(|| {
        let granted = Arc::new(AtomicUsize::new(0));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::IDLE, true));

        let allocator = {
            let granted = granted.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                granted.store(8, Ordering::Release);
                signal.mark();
            })
        };

        signal.begin_drain();
        let collected = granted.load(Ordering::Acquire);
        signal.clear_after(true);
        allocator.join().unwrap();
        assert!(collected == 8 || !signal.is_idle());
        // Cumulative publication is collected once even after a repeated wake.
        let remaining = granted.load(Ordering::Acquire) - collected;
        assert_eq!(collected + remaining, 8);
    });
}

#[test]
fn independently_published_spend_and_return_reports_preserve_burst_capacity() {
    loom::model(|| {
        let spent = Arc::new(AtomicUsize::new(0));
        let returned = Arc::new(AtomicUsize::new(0));

        let lane = {
            let spent = spent.clone();
            let returned = returned.clone();

            thread::spawn(move || {
                spent.store(3, Ordering::Release);
                returned.store(5, Ordering::Release);
            })
        };

        let mut held = 8;
        let mut available = 0;
        let mut last = (0, 0);

        for _ in 0..2 {
            // Refill before observing reports; unseen spend remains held.
            available = 8 - held;
            let current = (
                spent.load(Ordering::Acquire),
                returned.load(Ordering::Acquire),
            );
            held -= current.0 - last.0 + current.1 - last.1;
            available += current.1 - last.1;
            assert!(held + available <= 8);
            last = current;
        }

        lane.join().unwrap();
        held -= 3 - last.0 + 5 - last.1;
        available += 5 - last.1;
        assert_eq!(held, 0);
        assert!(available <= 8);
    });
}

#[test]
fn observing_lane_generation_before_empty_probe_cannot_hide_publication() {
    loom::model(|| {
        let data = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicUsize::new(0));

        let producer = {
            let data = data.clone();
            let ready = ready.clone();

            thread::spawn(move || {
                data.store(true, Ordering::Release);
                ready.store(1, Ordering::Release);
            })
        };

        let seen = ready.load(Ordering::Acquire);
        let observed = data.load(Ordering::Acquire);
        producer.join().unwrap();
        assert!(observed || ready.load(Ordering::Acquire) != seen);
    });
}

#[test]
fn publication_fence_covers_async_and_blocking_waiter_registration() {
    loom::model(|| {
        let published = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let woke = Arc::new(AtomicBool::new(false));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::IDLE, true));

        let producer = {
            let published = published.clone();
            let active = active.clone();
            let woke = woke.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                published.store(true, Ordering::Release);
                signal.mark();

                // Reuse mark's fence before checking blocking registration.
                if active.load(Ordering::Acquire) != 0 {
                    woke.store(true, Ordering::Release);
                }
            })
        };

        let blocking = {
            let published = published.clone();
            let active = active.clone();

            thread::spawn(move || {
                active.fetch_add(1, Ordering::SeqCst);
                fence(Ordering::SeqCst);
                published.load(Ordering::Acquire)
            })
        };

        signal.begin_drain();
        let ready = published.load(Ordering::Acquire);
        signal.clear_after(!ready);
        producer.join().unwrap();
        assert!(ready || !signal.is_idle());
        assert!(blocking.join().unwrap() || woke.load(Ordering::Acquire));
    });
}

#[test]
fn targeted_source_waiter_registration_cannot_miss_publication() {
    loom::model(|| {
        let published = Arc::new(AtomicBool::new(false));
        let waiters = Arc::new(AtomicUsize::new(0));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::IDLE, true));

        let producer = {
            let published = published.clone();
            let waiters = waiters.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                published.store(true, Ordering::Release);
                // DataSignal::mark orders queue publication before this load.
                fence(Ordering::SeqCst);

                if waiters.load(Ordering::Acquire) != 0 {
                    signal.mark();
                }
            })
        };

        waiters.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        signal.begin_drain();
        let ready = published.load(Ordering::Acquire);
        signal.clear_after(!ready);
        producer.join().unwrap();
        assert!(ready || !signal.is_idle());
        waiters.fetch_sub(1, Ordering::SeqCst);
    });
}

#[test]
fn source_claim_racing_close_cannot_hide_control_work() {
    loom::model(|| {
        const LIVE: u8 = 1;
        const CLAIMED: u8 = 2;
        let status = Arc::new(AtomicU8::new(LIVE));
        let pending = Arc::new(AtomicBool::new(false));

        let closer = {
            let status = status.clone();
            let pending = pending.clone();

            thread::spawn(move || {
                if status.fetch_and(!LIVE, Ordering::AcqRel) & CLAIMED != 0 {
                    pending.swap(true, Ordering::Release);
                }
            })
        };

        if status.fetch_or(CLAIMED, Ordering::AcqRel) & LIVE == 0 {
            pending.swap(true, Ordering::Release);
        }

        closer.join().unwrap();
        assert!(pending.load(Ordering::Acquire));
    });
}

#[test]
fn source_receipt_release_racing_control_scan_is_resumed_or_pending() {
    loom::model(|| {
        const CLAIMED: u8 = 4;
        let status = Arc::new(AtomicU8::new(CLAIMED));
        let pending = Arc::new(AtomicBool::new(false));

        let releaser = {
            let status = status.clone();
            let pending = pending.clone();

            thread::spawn(move || {
                status.fetch_and(!CLAIMED, Ordering::AcqRel);
                pending.swap(true, Ordering::Release);
            })
        };

        let resumed =
            pending.swap(false, Ordering::AcqRel) && status.load(Ordering::Acquire) & CLAIMED == 0;
        releaser.join().unwrap();
        assert!(resumed || pending.load(Ordering::Acquire));
    });
}

/// Tokio `Notify` as `StateSignal` uses it: `enable` registers a waiter and
/// `notify_waiters` wakes every registered one.
#[derive(Debug, Default)]
struct ModelNotify {
    registered: usize,
    woken: bool,
}

/// `StateSignal` with the atomics and orderings of `engine/signal.rs`.
#[derive(Debug)]
struct ModelStateSignal {
    generation: AtomicU64,
    waiters: AtomicUsize,
    notify: Mutex<ModelNotify>,
}

impl ModelStateSignal {
    fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            waiters: AtomicUsize::new(0),
            notify: Mutex::new(ModelNotify::default()),
        }
    }

    fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    fn notify_changed(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);

        if self.waiters.load(Ordering::SeqCst) != 0 {
            let mut notify = self.notify.lock().unwrap();
            if notify.registered != 0 {
                notify.woken = true;
            }
        }
    }

    /// `changed_after` up to its await: `true` when it returns at once. A
    /// waiter that awaits stays counted, as a parked task does.
    fn register_and_check(&self, seen: u64) -> bool {
        if self.generation() != seen {
            return true;
        }

        self.notify.lock().unwrap().registered += 1;
        self.waiters.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        self.generation() != seen
    }

    fn has_woken_waiter(&self) -> bool {
        self.notify.lock().unwrap().woken
    }
}

#[derive(Debug, Default)]
struct DataSignalState {
    state: u8,
}

#[derive(Debug)]
struct ModelDataSignal {
    state: Mutex<DataSignalState>,
}

impl ModelDataSignal {
    fn new() -> Self {
        Self {
            state: Mutex::new(DataSignalState::default()),
        }
    }

    fn mark(&self) {
        let mut state = self.state.lock().unwrap();
        state.state = match state.state {
            0 => 1,
            1 | 3 => state.state,
            2 => 3,
            _ => unreachable!("invalid data signal state"),
        };
    }

    fn begin_drain(&self) {
        let mut state = self.state.lock().unwrap();
        if state.state == 1 {
            state.state = 2;
        }
    }

    fn clear_after(&self, is_empty: bool) {
        let mut state = self.state.lock().unwrap();
        state.state = match (state.state, is_empty) {
            (_, false) | (3, true) => 1,
            (2, true) => 0,
            (0 | 1, true) => state.state,
            _ => unreachable!("invalid data signal state"),
        }
    }

    fn ready(&self) -> bool {
        self.state.lock().unwrap().state != 0
    }
}

/// `DataSignal` with the atomics and orderings of `engine/signal.rs`.
///
/// `ModelDataSignal` above serializes every transition through a mutex, so
/// it cannot show races between the ring tail and the signal state. This
/// model keeps both as independent atomics, as the real code does.
#[derive(Debug)]
struct AtomicDataSignal {
    state: AtomicU8,
    /// `true` models the current code. `false` models the protocol without
    /// the sequentially consistent fences, which can strand an item.
    fenced: bool,
}

impl AtomicDataSignal {
    const IDLE: u8 = 0;
    const PENDING: u8 = 1;
    const DRAINING: u8 = 2;
    const DIRTY: u8 = 3;

    fn new(state: u8, fenced: bool) -> Self {
        Self {
            state: AtomicU8::new(state),
            fenced,
        }
    }

    /// Returns `true` when the mark fired a wake.
    fn mark(&self) -> bool {
        if self.fenced {
            fence(Ordering::SeqCst);
        }

        let mut state = self.state.load(Ordering::Acquire);
        loop {
            match state {
                Self::IDLE => match self.state.compare_exchange(
                    Self::IDLE,
                    Self::PENDING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return true,
                    Err(next) => state = next,
                },
                Self::PENDING | Self::DIRTY => return false,
                Self::DRAINING => match self.state.compare_exchange(
                    Self::DRAINING,
                    Self::DIRTY,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return false,
                    Err(next) => state = next,
                },
                _ => unreachable!("invalid data signal state"),
            }
        }
    }

    fn begin_drain(&self) {
        let state = self.state.load(Ordering::Acquire);
        if self.fenced && matches!(state, Self::DRAINING | Self::DIRTY) {
            return;
        }

        if state == Self::PENDING {
            let _ = self.state.compare_exchange(
                Self::PENDING,
                Self::DRAINING,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }

        if self.fenced {
            fence(Ordering::SeqCst);
        }
    }

    fn clear_after(&self, is_empty: bool) {
        if !is_empty {
            self.rearm();
            return;
        }

        let mut state = self.state.load(Ordering::Acquire);
        loop {
            match state {
                Self::DRAINING => match self.state.compare_exchange(
                    Self::DRAINING,
                    Self::IDLE,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return,
                    Err(next) => state = next,
                },
                Self::DIRTY => {
                    self.rearm();
                    return;
                }
                Self::PENDING | Self::IDLE => return,
                _ => unreachable!("invalid data signal state"),
            }
        }
    }

    fn rearm(&self) {
        let mut state = self.state.load(Ordering::Acquire);
        while state != Self::PENDING {
            match self.state.compare_exchange(
                state,
                Self::PENDING,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(next) => state = next,
            }
        }
    }

    fn is_idle(&self) -> bool {
        self.state.load(Ordering::Acquire) == Self::IDLE
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelFanoutEntry {
    Plain,
    Dict,
    Compressed(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelLaneEntry {
    CompressionUpdate,
    Dispatch(u8),
}

#[derive(Debug)]
struct ModelLaneDistributorState {
    entries: Vec<ModelLaneEntry>,
    pending_compression: bool,
}

#[derive(Debug)]
struct ModelLaneDistributor {
    state: Mutex<ModelLaneDistributorState>,
    cap: usize,
}

impl ModelLaneDistributor {
    fn new(cap: usize) -> Self {
        Self {
            state: Mutex::new(ModelLaneDistributorState {
                entries: Vec::new(),
                pending_compression: false,
            }),
            cap,
        }
    }

    fn set_compression(&self) {
        self.state.lock().unwrap().pending_compression = true;
    }

    fn try_dispatch(&self, id: u8) -> bool {
        let mut state = self.state.lock().unwrap();
        if !self.try_push_pending_compression(&mut state) {
            return false;
        }

        if state.entries.len() >= self.cap {
            return false;
        }

        state.entries.push(ModelLaneEntry::Dispatch(id));
        true
    }

    fn drain(&self) -> Vec<ModelLaneEntry> {
        std::mem::take(&mut self.state.lock().unwrap().entries)
    }

    fn try_push_pending_compression(&self, state: &mut ModelLaneDistributorState) -> bool {
        if !state.pending_compression {
            return true;
        }

        if state.entries.len() >= self.cap {
            return false;
        }

        state.entries.push(ModelLaneEntry::CompressionUpdate);
        state.pending_compression = false;
        true
    }
}

#[derive(Debug)]
struct ModelFanoutSlot {
    entries: Mutex<Vec<ModelFanoutEntry>>,
    msg_cap: usize,
    dict_queued: AtomicBool,
    dict_shipped: AtomicBool,
}

impl ModelFanoutSlot {
    fn new(msg_cap: usize) -> Self {
        Self {
            entries: Mutex::new(Vec::new()),
            msg_cap,
            dict_queued: AtomicBool::new(false),
            dict_shipped: AtomicBool::new(false),
        }
    }

    fn push_plain(&self) {
        self.push_unprotected(ModelFanoutEntry::Plain);
    }

    fn push_dict(&self) -> bool {
        let mut entries = self.entries.lock().unwrap();
        if !Self::make_room(&mut entries, self.msg_cap) {
            return false;
        }

        entries.push(ModelFanoutEntry::Dict);
        self.dict_queued.store(true, Ordering::Release);
        true
    }

    fn push_compressed(&self, id: u8) -> bool {
        if !self.dict_ready() {
            return false;
        }

        self.push_unprotected(ModelFanoutEntry::Compressed(id))
    }

    fn drain(&self) -> Vec<ModelFanoutEntry> {
        let mut entries = self.entries.lock().unwrap();
        let drained = std::mem::take(&mut *entries);

        if drained
            .iter()
            .any(|entry| matches!(entry, ModelFanoutEntry::Dict))
        {
            self.dict_queued.store(false, Ordering::Release);
            self.dict_shipped.store(true, Ordering::Release);
        }

        drained
    }

    fn snapshot(&self) -> Vec<ModelFanoutEntry> {
        self.entries.lock().unwrap().clone()
    }

    fn dict_ready(&self) -> bool {
        self.dict_queued.load(Ordering::Acquire) || self.dict_shipped.load(Ordering::Acquire)
    }

    fn push_unprotected(&self, entry: ModelFanoutEntry) -> bool {
        let mut entries = self.entries.lock().unwrap();
        if !Self::make_room(&mut entries, self.msg_cap) {
            return false;
        }

        entries.push(entry);
        true
    }

    fn make_room(entries: &mut Vec<ModelFanoutEntry>, msg_cap: usize) -> bool {
        while entries.len() >= msg_cap {
            let Some(pos) = entries
                .iter()
                .position(|entry| !matches!(entry, ModelFanoutEntry::Dict))
            else {
                return false;
            };

            entries.remove(pos);
        }

        true
    }
}

fn assert_compressed_payloads_follow_dict(entries: &[ModelFanoutEntry]) {
    let mut saw_dict = false;
    for entry in entries {
        match entry {
            ModelFanoutEntry::Dict => saw_dict = true,
            ModelFanoutEntry::Compressed(_) => {
                assert!(
                    saw_dict,
                    "compressed fan-out payload must not overtake or orphan dict: {entries:?}"
                );
            }
            ModelFanoutEntry::Plain => {}
        }
    }
}

#[derive(Debug)]
struct ModelBlockingRecvWaker {
    active: AtomicUsize,
    armed: AtomicBool,
    thread: Mutex<bool>,
    unparked: AtomicBool,
}

impl ModelBlockingRecvWaker {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            armed: AtomicBool::new(false),
            thread: Mutex::new(false),
            unparked: AtomicBool::new(false),
        }
    }

    fn register(&self) {
        let mut thread = self.thread.lock().unwrap();
        *thread = true;
        self.armed.store(true, Ordering::Relaxed);
        self.active.fetch_add(1, Ordering::SeqCst);
    }

    fn prepare_sleep(&self) {
        self.armed.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }

    fn cancel_sleep(&self) {
        self.armed.store(false, Ordering::Release);
    }

    fn wake(&self) {
        fence(Ordering::SeqCst);
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }

        if *self.thread.lock().unwrap() && self.armed.swap(false, Ordering::AcqRel) {
            self.unparked.store(true, Ordering::Release);
        }
    }

    fn was_unparked(&self) -> bool {
        self.unparked.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
struct ModelBlockingRecvCancel {
    canceled: AtomicBool,
    registered: AtomicBool,
    thread_present: Mutex<bool>,
    unparked: AtomicBool,
}

impl ModelBlockingRecvCancel {
    fn new() -> Self {
        Self {
            canceled: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            thread_present: Mutex::new(false),
            unparked: AtomicBool::new(false),
        }
    }

    fn register_current_thread_once(&self) {
        if self
            .registered
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        *self.thread_present.lock().unwrap() = true;
        if self.canceled.load(Ordering::Acquire) {
            self.unparked.store(true, Ordering::Release);
        }
    }

    fn cancel(&self) {
        self.canceled.store(true, Ordering::Release);
        if *self.thread_present.lock().unwrap() {
            self.unparked.store(true, Ordering::Release);
        }
    }

    fn was_unparked(&self) -> bool {
        self.unparked.load(Ordering::Acquire)
    }
}

#[test]
fn state_signal_catches_change_between_check_and_wait_registration() {
    loom::model(|| {
        let signal = Arc::new(ModelStateSignal::new());
        let full = Arc::new(AtomicBool::new(true));
        let observed = Arc::new(AtomicBool::new(false));

        let waiter_signal = signal.clone();
        let waiter_full = full.clone();
        let waiter_observed = observed.clone();

        let waiter = thread::spawn(move || {
            let seen = waiter_signal.generation();
            if !waiter_full.load(Ordering::SeqCst) {
                waiter_observed.store(true, Ordering::SeqCst);
                return;
            }

            thread::yield_now();

            if waiter_signal.register_and_check(seen) || !waiter_full.load(Ordering::SeqCst) {
                waiter_observed.store(true, Ordering::SeqCst);
            }
        });

        let releaser_signal = signal.clone();
        let releaser_full = full.clone();
        let releaser = thread::spawn(move || {
            releaser_full.store(false, Ordering::SeqCst);
            releaser_signal.notify_changed();
        });

        waiter.join().unwrap();
        releaser.join().unwrap();

        assert!(
            observed.load(Ordering::SeqCst) || signal.has_woken_waiter(),
            "generation change must be observed or wake a registered waiter"
        );
    });
}

fn fanout_scan_generation_model(refresh_between_targets: bool) {
    let signal = Arc::new(ModelStateSignal::new());
    let full = Arc::new(AtomicBool::new(true));

    let writer = {
        let signal = signal.clone();
        let full = full.clone();

        thread::spawn(move || {
            full.store(false, Ordering::SeqCst);
            signal.notify_changed();
        })
    };

    let mut seen = signal.generation();
    let pending = full.load(Ordering::SeqCst);
    // Continue scanning other peers after yielding to their consumers.
    thread::yield_now();

    if refresh_between_targets {
        seen = signal.generation();
    }

    let changed = signal.register_and_check(seen);
    writer.join().unwrap();
    assert!(
        !pending || changed || signal.has_woken_waiter(),
        "earlier full lane lost its capacity wake"
    );
}

#[test]
fn fanout_scan_keeps_capacity_generation_across_budget_yields() {
    loom::model(|| fanout_scan_generation_model(false));
}

#[test]
#[should_panic(expected = "earlier full lane lost its capacity wake")]
fn fanout_refreshing_generation_between_targets_can_lose_capacity() {
    loom::model(|| fanout_scan_generation_model(true));
}

#[test]
fn native_slot_release_wakes_after_the_earlier_admission_capacity_edge() {
    loom::model(|| {
        let signal = Arc::new(ModelStateSignal::new());
        // Admission may be decremented before fanring publishes its head.
        signal.notify_changed();
        let slot_full = Arc::new(AtomicBool::new(true));

        let releaser = {
            let signal = signal.clone();
            let slot_full = slot_full.clone();

            thread::spawn(move || {
                slot_full.store(false, Ordering::SeqCst);
                // Forward the ring's space wake as well as Admission::drop.
                signal.notify_changed();
            })
        };

        let seen = signal.generation();
        let pending = slot_full.load(Ordering::SeqCst);
        let changed = signal.register_and_check(seen);
        releaser.join().unwrap();
        assert!(!pending || changed || signal.has_woken_waiter());
    });
}

/// Two send futures share one inbox producer. The first has already observed
/// a full ring and registered the bridge waker. The second can observe the
/// consumer's released slot before fanring delivers the capacity wake.
fn peer_shared_sender_capacity_handoff_model(relay_ready: bool, parked: bool, fast_ready: bool) {
    let full = Arc::new(AtomicBool::new(true));
    let waiting = Arc::new(AtomicBool::new(true));
    let registered = Arc::new(Mutex::new(true));
    let signal = Arc::new(ModelStateSignal::new());
    let seen = signal.generation();

    if parked {
        assert!(!signal.register_and_check(seen));
    }

    let consumer = {
        let full = full.clone();
        let waiting = waiting.clone();
        let registered = registered.clone();
        let signal = signal.clone();

        thread::spawn(move || {
            // fanring publishes credits before notifying its single waiter.
            full.store(false, Ordering::Release);
            let wake = std::mem::replace(&mut *registered.lock().unwrap(), false);

            if wake {
                // The inbox bridge waker forwards the ring's capacity edge.
                waiting.store(false, Ordering::Release);
                signal.notify_changed();
            }
        })
    };

    let sender = {
        let waiting = waiting.clone();
        let registered = registered.clone();
        let signal = signal.clone();

        thread::spawn(move || {
            // engine::producer_ready, serialized with the first caller by
            // the lane mutex. Both calls use the same bridge waker.
            if fast_ready && !waiting.load(Ordering::Acquire) && !full.load(Ordering::Acquire) {
                return;
            }

            let was_waiting = waiting.swap(true, Ordering::AcqRel);
            if full.load(Ordering::Acquire) {
                *registered.lock().unwrap() = true;
                if full.load(Ordering::Acquire) {
                    return;
                }
            }

            // fanring::Sender::poll_ready cancels its registration on Ready.
            *registered.lock().unwrap() = false;
            waiting.store(false, Ordering::Release);

            if relay_ready && was_waiting {
                signal.notify_changed();
            }
        })
    };

    consumer.join().unwrap();
    sender.join().unwrap();
    // Cover a caller already parked and one not yet polling changed_after.
    // Registration racing with notify is covered independently above.
    let observed = !parked && signal.register_and_check(seen);
    assert!(
        observed || signal.has_woken_waiter(),
        "shared sender parked after another caller canceled its capacity wake"
    );
}

#[test]
fn peer_shared_sender_capacity_handoff_wakes_existing_waiters() {
    for fast_ready in [false, true] {
        for parked in [false, true] {
            loom::model(move || {
                peer_shared_sender_capacity_handoff_model(true, parked, fast_ready);
            });
        }
    }
}

#[test]
#[should_panic(expected = "shared sender parked")]
fn peer_shared_sender_without_capacity_handoff_can_lose_wake() {
    loom::model(|| peer_shared_sender_capacity_handoff_model(false, true, true));
}

#[test]
fn blocking_recv_cancel_registration_cannot_lose_cancel_wake() {
    loom::model(|| {
        let cancel = Arc::new(ModelBlockingRecvCancel::new());

        let register_cancel = cancel.clone();
        let register = thread::spawn(move || {
            thread::yield_now();
            register_cancel.register_current_thread_once();
        });

        let fire_cancel = cancel.clone();
        let fire = thread::spawn(move || {
            thread::yield_now();
            fire_cancel.cancel();
        });

        register.join().unwrap();
        fire.join().unwrap();

        assert!(
            cancel.was_unparked(),
            "cancel racing with thread registration must leave an unpark token"
        );
    });
}

#[test]
fn blocking_recv_lazy_registration_and_rearm_cannot_lose_publication() {
    for rearm in [false, true] {
        loom::model(move || {
            let waker = Arc::new(ModelBlockingRecvWaker::new());
            if rearm {
                waker.register();
                waker.cancel_sleep();
            }

            let message = Arc::new(AtomicBool::new(false));
            let receiver = {
                let waker = waker.clone();
                let message = message.clone();

                thread::spawn(move || {
                    if !rearm {
                        waker.register();
                    }

                    waker.prepare_sleep();
                    // Exactly one queue recheck before parking, with no final
                    // load that could hide a missing publication wake.
                    message.load(Ordering::Acquire)
                })
            };

            let sender = {
                let waker = waker.clone();
                thread::spawn(move || {
                    message.store(true, Ordering::Release);
                    waker.wake();
                })
            };

            let observed = receiver.join().unwrap();
            sender.join().unwrap();
            assert!(
                observed || waker.was_unparked(),
                "registered receiver lost publication"
            );
        });
    }
}

#[test]
fn blocking_recv_waker_does_not_lose_wake_around_sleep_prepare() {
    loom::model(|| {
        let waker = Arc::new(ModelBlockingRecvWaker::new());
        let has_message = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let parked = Arc::new(AtomicBool::new(false));
        let lost = Arc::new(AtomicBool::new(false));

        let recv_waker = waker.clone();
        let recv_has_message = has_message.clone();
        let recv_observed = observed.clone();
        let recv_parked = parked.clone();
        let recv_lost = lost.clone();

        let receiver = thread::spawn(move || {
            recv_waker.register();
            if recv_has_message.load(Ordering::Acquire) {
                recv_observed.store(true, Ordering::Release);
                return;
            }

            thread::yield_now();
            recv_waker.prepare_sleep();
            thread::yield_now();

            if recv_has_message.load(Ordering::Acquire) {
                recv_waker.cancel_sleep();
                recv_observed.store(true, Ordering::Release);
                return;
            }

            thread::yield_now();
            if recv_has_message.load(Ordering::Acquire) {
                recv_waker.cancel_sleep();
                recv_observed.store(true, Ordering::Release);
                return;
            }

            recv_parked.store(true, Ordering::Release);
            thread::yield_now();

            if recv_has_message.load(Ordering::Acquire) && !recv_waker.was_unparked() {
                recv_lost.store(true, Ordering::Release);
            }
        });

        let send_waker = waker.clone();
        let send_has_message = has_message.clone();
        let sender = thread::spawn(move || {
            thread::yield_now();
            send_has_message.store(true, Ordering::Release);
            send_waker.wake();
        });

        receiver.join().unwrap();
        sender.join().unwrap();

        assert!(
            !lost.load(Ordering::Acquire),
            "message became available while receiver could park without an unpark token"
        );
        assert!(
            observed.load(Ordering::Acquire)
                || !parked.load(Ordering::Acquire)
                || waker.was_unparked(),
            "receiver must observe message or get an unpark token"
        );
    });
}

#[test]
fn data_signal_rearm_catches_push_between_clear_and_next_wait() {
    loom::model(|| {
        let signal = Arc::new(ModelDataSignal::new());
        let empty = Arc::new(AtomicBool::new(true));

        let consumer_signal = signal.clone();
        let consumer_empty = empty.clone();
        let consumer = thread::spawn(move || {
            consumer_signal.begin_drain();
            thread::yield_now();
            consumer_signal.clear_after(consumer_empty.load(Ordering::SeqCst));
        });

        let producer_signal = signal.clone();
        let producer_empty = empty.clone();
        let producer = thread::spawn(move || {
            producer_empty.store(false, Ordering::SeqCst);
            producer_signal.mark();
        });

        consumer.join().unwrap();
        producer.join().unwrap();

        assert!(
            signal.ready(),
            "data signal must stay ready when producer races with drain clear"
        );
    });
}

#[test]
fn fanout_dict_entry_stays_before_compressed_payloads_under_hwm() {
    loom::model(|| {
        let slot = Arc::new(ModelFanoutSlot::new(2));
        let wire = Arc::new(Mutex::new(Vec::new()));

        slot.push_plain();

        let sender_slot = slot.clone();
        let sender = thread::spawn(move || {
            assert!(sender_slot.push_dict(), "dict must fit by evicting plain");
            thread::yield_now();
            let _ = sender_slot.push_compressed(1);
            thread::yield_now();
            let _ = sender_slot.push_compressed(2);
        });

        let drain_slot = slot.clone();
        let drain_wire = wire.clone();

        let drainer = thread::spawn(move || {
            for _ in 0..3 {
                thread::yield_now();
                let drained = drain_slot.drain();
                thread::yield_now();
                drain_wire.lock().unwrap().extend(drained);
            }
        });

        sender.join().unwrap();
        drainer.join().unwrap();

        let mut observed = wire.lock().unwrap().clone();
        observed.extend(slot.snapshot());
        assert_compressed_payloads_follow_dict(&observed);
    });
}

#[test]
fn fanout_pending_compression_update_precedes_accepted_try_send_dispatches() {
    loom::model(|| {
        let distributor = Arc::new(ModelLaneDistributor::new(1));

        distributor.set_compression();

        let sender_dist = distributor.clone();
        let sender = thread::spawn(move || {
            let mut accepted = Vec::new();
            if sender_dist.try_dispatch(1) {
                accepted.push(1);
            }

            thread::yield_now();
            if sender_dist.try_dispatch(2) {
                accepted.push(2);
            }

            accepted
        });

        let drain_dist = distributor.clone();
        let drainer = thread::spawn(move || {
            let mut observed = Vec::new();
            thread::yield_now();
            observed.extend(drain_dist.drain());
            thread::yield_now();
            observed.extend(drain_dist.drain());

            observed
        });

        let accepted = sender.join().unwrap();
        let mut observed = drainer.join().unwrap();

        observed.extend(distributor.drain());
        let update_pos = observed
            .iter()
            .position(|entry| *entry == ModelLaneEntry::CompressionUpdate);

        for id in accepted {
            let dispatch_pos = observed
                .iter()
                .position(|entry| *entry == ModelLaneEntry::Dispatch(id))
                .unwrap_or_else(|| panic!("accepted dispatch {id} missing from {observed:?}"));
            assert!(
                update_pos.is_some_and(|pos| pos < dispatch_pos),
                "accepted dispatch {id} must follow compression update: {observed:?}"
            );
        }
    });
}

#[test]
fn space_signal_catches_release_or_drop_after_full_retry() {
    loom::model(|| {
        let signal = Arc::new(ModelStateSignal::new());
        let full = Arc::new(AtomicBool::new(true));
        let alive = Arc::new(AtomicBool::new(true));
        let observed = Arc::new(AtomicBool::new(false));

        let sender_signal = signal.clone();
        let sender_full = full.clone();
        let sender_alive = alive.clone();
        let sender_observed = observed.clone();

        let sender = thread::spawn(move || {
            if !sender_full.load(Ordering::SeqCst) || !sender_alive.load(Ordering::SeqCst) {
                sender_observed.store(true, Ordering::SeqCst);
                return;
            }

            let seen = sender_signal.generation();
            thread::yield_now();

            if sender_signal.register_and_check(seen)
                || !sender_full.load(Ordering::SeqCst)
                || !sender_alive.load(Ordering::SeqCst)
            {
                sender_observed.store(true, Ordering::SeqCst);
            }
        });

        let releaser_signal = signal.clone();
        let releaser_full = full.clone();
        let releaser_alive = alive.clone();
        let releaser = thread::spawn(move || {
            releaser_full.store(false, Ordering::SeqCst);
            releaser_signal.notify_changed();
            thread::yield_now();
            releaser_alive.store(false, Ordering::SeqCst);
            releaser_signal.notify_changed();
        });

        sender.join().unwrap();
        releaser.join().unwrap();

        assert!(
            observed.load(Ordering::SeqCst) || signal.has_woken_waiter(),
            "space wait must observe either capacity release or pipe teardown"
        );
    });
}

#[test]
fn pipe_wait_tracks_space_and_route_activation() {
    loom::model(|| {
        let pipe_space = Arc::new(ModelStateSignal::new());
        let route_changed = Arc::new(ModelStateSignal::new());
        let pipe_full = Arc::new(AtomicBool::new(true));
        let route_available = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));

        let sender_pipe_space = pipe_space.clone();
        let sender_route_changed = route_changed.clone();
        let sender_pipe_full = pipe_full.clone();
        let sender_route_available = route_available.clone();
        let sender_observed = observed.clone();

        let sender = thread::spawn(move || {
            let pipe_seen = sender_pipe_space.generation();
            let route_seen = sender_route_changed.generation();
            thread::yield_now();

            if sender_pipe_space.register_and_check(pipe_seen)
                || sender_route_changed.register_and_check(route_seen)
                || !sender_pipe_full.load(Ordering::SeqCst)
                || sender_route_available.load(Ordering::SeqCst)
            {
                sender_observed.store(true, Ordering::SeqCst);
            }
        });

        let releaser_pipe_space = pipe_space.clone();
        let releaser_route_changed = route_changed.clone();
        let releaser_pipe_full = pipe_full.clone();
        let releaser_route_available = route_available.clone();
        let releaser = thread::spawn(move || {
            releaser_pipe_full.store(false, Ordering::SeqCst);
            releaser_pipe_space.notify_changed();
            thread::yield_now();
            releaser_route_available.store(true, Ordering::SeqCst);
            releaser_route_changed.notify_changed();
        });

        sender.join().unwrap();
        releaser.join().unwrap();

        assert!(
            observed.load(Ordering::SeqCst)
                || pipe_space.has_woken_waiter()
                || route_changed.has_woken_waiter(),
            "pipe wait must wake on either pipe space or route activation"
        );
    });
}

/// A producer that publishes with a release store and then finds the
/// signal already pending skips its wake. The consumer must still see that
/// item before it parks, or the item waits for the next send.
#[test]
fn data_signal_skipped_mark_cannot_strand_published_item() {
    loom::model(|| data_signal_skipped_mark_model(true));
}

/// Without the fences the same handoff loses the item. This keeps the
/// model above honest: it must be able to observe the race it rules out.
#[test]
#[should_panic(expected = "consumer parked without a wake")]
fn data_signal_without_fences_can_strand_published_item() {
    loom::model(|| data_signal_skipped_mark_model(false));
}

fn data_signal_skipped_mark_model(fenced: bool) {
    {
        // One item is published and marked. The consumer has not drained.
        let tail = Arc::new(AtomicUsize::new(1));
        let signal = Arc::new(AtomicDataSignal::new(AtomicDataSignal::PENDING, fenced));

        let producer = {
            let tail = tail.clone();
            let signal = signal.clone();

            thread::spawn(move || {
                // yring flush, then DataSignal::mark.
                tail.store(2, Ordering::Release);
                signal.mark();
            })
        };

        // Lane worker: drain passes until the signal lets it park.
        let mut consumed = 0;
        for _ in 0..3 {
            signal.begin_drain();
            consumed = tail.load(Ordering::Acquire);
            let is_empty = tail.load(Ordering::Acquire) == consumed;
            signal.clear_after(is_empty);

            if signal.is_idle() {
                break;
            }
        }

        let parked = signal.is_idle();

        producer.join().unwrap();
        // A parked consumer with no pending wake must have seen every item.
        assert!(
            !(parked && signal.is_idle() && consumed < 2),
            "item 2 is published but the consumer parked without a wake"
        );
    }
}

#[test]
fn direct_idle_publication_cannot_miss_queue_admission() {
    loom::model(|| {
        use write_ownership::WriteOwnership;
        let owner = Arc::new(Mutex::new(WriteOwnership::new()));
        let queued = Arc::new(AtomicBool::new(false));

        let producer = {
            let owner = owner.clone();
            let queued = queued.clone();

            thread::spawn(move || {
                let mut owner = owner.lock().unwrap();
                if !owner.is_idle() {
                    assert!(owner.claim_driver());
                    queued.store(true, Ordering::Release);
                }
            })
        };

        owner
            .lock()
            .unwrap()
            .publish_idle(|| !queued.load(Ordering::Acquire));
        producer.join().unwrap();
        assert!(!owner.lock().unwrap().is_idle() || !queued.load(Ordering::Acquire));
    });
}

#[test]
fn pending_write_excludes_direct_send_until_completion_or_close() {
    loom::model(|| {
        use write_ownership::WriteOwnership;
        let owner = Arc::new(Mutex::new(WriteOwnership::new()));
        let pending = Arc::new(AtomicBool::new(true));

        let sender = {
            let owner = owner.clone();
            let pending = pending.clone();

            thread::spawn(move || {
                let mut owner = owner.lock().unwrap();
                if owner.is_idle() {
                    assert!(!pending.load(Ordering::Acquire));
                } else if !owner.is_closed() {
                    owner.claim_driver();
                }
            })
        };

        let closer = {
            let owner = owner.clone();
            thread::spawn(move || owner.lock().unwrap().close())
        };

        // No mutex held while the driver's write future is pending/canceled.
        thread::yield_now();
        pending.store(false, Ordering::Release);
        owner
            .lock()
            .unwrap()
            .publish_idle(|| !pending.load(Ordering::Acquire));
        sender.join().unwrap();
        closer.join().unwrap();
        assert!(owner.lock().unwrap().is_closed());
    });
}

// Model the semaphore count with an atomic. A direct sender must either
// observe returned credit on recheck or receive the corresponding wake.
#[test]
fn metadata_credit_return_cannot_pass_a_parking_producer() {
    loom::model(|| {
        let state = Arc::new((AtomicBool::new(false), AtomicUsize::new(0)));
        let producer = state.clone();
        let parked = thread::spawn(move || {
            if producer.1.load(Ordering::Acquire) != 0 {
                return false;
            }
            producer.0.swap(true, Ordering::AcqRel);
            producer.1.load(Ordering::Acquire) == 0
        });
        state.1.fetch_add(1, Ordering::Release);
        let notified = state.0.swap(false, Ordering::AcqRel);
        assert!(!parked.join().unwrap() || notified);
    });
}
