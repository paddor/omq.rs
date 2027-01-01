use super::{MultiWaitCell, Park, WAITING, WaitCell};
use crate::compat::{Ordering, lock};
use std::sync::mpsc::sync_channel;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn notify_does_not_wait_for_a_registered_recheck() {
    let cell = WaitCell::new();
    let (done_tx, done_rx) = sync_channel(1);
    std::thread::scope(|scope| {
        let registration = cell.prepare();
        let notifier = &cell;
        scope.spawn(move || {
            notifier.notify();
            done_tx.send(()).unwrap();
        });
        let finished = done_rx.recv_timeout(TIMEOUT).is_ok();
        let timed_out = registration.wait_timeout(TIMEOUT);
        assert!(finished, "notify waited for the registered recheck");
        assert!(!timed_out, "wait missed a notify that raced its recheck");
    });
}

#[test]
fn multi_notify_one_does_not_wait_for_a_registered_recheck() {
    let cell = MultiWaitCell::new();
    let (done_tx, done_rx) = sync_channel(1);
    std::thread::scope(|scope| {
        let registration = cell.prepare();
        let notifier = &cell;
        scope.spawn(move || {
            notifier.notify_one();
            done_tx.send(()).unwrap();
        });
        let finished = done_rx.recv_timeout(TIMEOUT).is_ok();
        let timed_out = registration.wait_timeout(TIMEOUT);
        assert!(finished, "notify_one waited for the registered recheck");
        assert!(
            !timed_out,
            "wait missed a notify_one that raced its recheck"
        );
    });
}

#[test]
fn multi_notify_all_does_not_wait_for_a_registered_recheck() {
    let cell = MultiWaitCell::new();
    let (done_tx, done_rx) = sync_channel(1);
    std::thread::scope(|scope| {
        let registration = cell.prepare();
        let notifier = &cell;
        scope.spawn(move || {
            notifier.notify_all();
            done_tx.send(()).unwrap();
        });
        let finished = done_rx.recv_timeout(TIMEOUT).is_ok();
        let timed_out = registration.wait_timeout(TIMEOUT);
        assert!(finished, "notify_all waited for the registered recheck");
        assert!(
            !timed_out,
            "wait missed a notify_all that raced its recheck"
        );
    });
}

#[test]
fn finished_registrations_leave_no_waiter_behind() {
    let cell = WaitCell::new();
    drop(cell.prepare());
    cell.prepare().wait_timeout(Duration::ZERO);
    assert_eq!(cell.state.load(Ordering::Acquire) & WAITING, 0);

    let cell = MultiWaitCell::new();
    drop(cell.prepare());
    cell.prepare().wait_timeout(Duration::ZERO);
    assert_eq!(*lock(&cell.mutex), 0);
    assert_eq!(cell.state.0.load(Ordering::Acquire) & WAITING, 0);
}

#[cfg(feature = "async")]
mod asynchronous {
    use super::super::{ASYNC_WAITING, AsyncWait, WaitCell};
    use crate::compat::Ordering;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::task::{Wake, Waker};

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn counting_waker() -> (Arc<Wakes>, Waker) {
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        (wakes, waker)
    }

    fn count(wakes: &Wakes) -> usize {
        wakes.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[test]
    fn cancel_without_registration_leaves_the_cell_untouched() {
        let cell = WaitCell::new();
        AsyncWait::default().cancel(&cell);
        assert_eq!(cell.state.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn notify_wakes_a_registered_waiter_and_cancel_stops_later_wakes() {
        let cell = WaitCell::new();
        let (wakes, waker) = counting_waker();
        let mut wait = AsyncWait::default();

        wait.register(&cell, &waker);
        assert_ne!(cell.state.load(Ordering::Relaxed) & ASYNC_WAITING, 0);
        cell.notify();
        assert_eq!(count(&wakes), 1);

        wait.register(&cell, &waker);
        wait.cancel(&cell);
        assert_eq!(cell.state.load(Ordering::Relaxed) & ASYNC_WAITING, 0);
        cell.notify();
        assert_eq!(count(&wakes), 1);
    }

    #[test]
    fn registration_after_cancel_is_woken_again() {
        let cell = WaitCell::new();
        let (wakes, waker) = counting_waker();
        let mut wait = AsyncWait::default();
        wait.register(&cell, &waker);
        wait.cancel(&cell);
        wait.register(&cell, &waker);
        cell.notify();
        assert_eq!(count(&wakes), 1);
    }
}
