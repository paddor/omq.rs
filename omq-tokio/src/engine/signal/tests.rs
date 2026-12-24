use std::sync::Arc;

use tokio::time::{Duration, timeout};

use super::*;
use crate::test_util::counting_waker;

#[test]
fn any_changed_observes_changes_before_first_poll_and_after_cancellation() {
    let signal = Arc::new(StateSignal::new());
    let mut wait = std::pin::pin!(any_changed([signal.clone()]).wait());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    signal.notify_changed();
    assert!(wait.as_mut().poll(&mut cx).is_ready());

    let mut cancelled = Box::pin(any_changed([signal.clone()]).wait());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    let mut wait = std::pin::pin!(any_changed([signal.clone()]).wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    signal.notify_changed();
    assert!(wait.as_mut().poll(&mut cx).is_ready());
    assert!(
        std::pin::pin!(any_changed([]).wait())
            .as_mut()
            .poll(&mut cx)
            .is_pending()
    );
}

#[test]
fn any_changed_registers_every_signal_and_wakes_the_task() {
    for count in [1, 4, 8] {
        let signals: Vec<_> = (0..count).map(|_| Arc::new(StateSignal::new())).collect();
        let mut wait = std::pin::pin!(any_changed(signals.iter().cloned()).wait());
        let (counter, waker) = counting_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        signals.last().unwrap().notify_changed();
        assert!(counter.count() != 0);
        assert!(wait.as_mut().poll(&mut cx).is_ready());
    }
}

/// An inproc port picks `changed` while pending and its sink's signal once
/// open. Opening notifies `changed`; later space wakes go to the sink only.
/// A generation read after that notify, from a signal picked before it,
/// would wait on `changed` forever.
#[test]
fn stable_generation_follows_a_switch_between_choice_and_read() {
    let pending = Arc::new(StateSignal::new());
    let open = Arc::new(StateSignal::new());
    let opened = std::sync::atomic::AtomicBool::new(false);
    let choose = || {
        if opened.swap(true, Ordering::SeqCst) {
            return open.clone();
        }

        // Picked while pending; the port opens before the caller reads.
        pending.notify_changed();
        pending.clone()
    };

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut wait = std::pin::pin!(changed_since([stable_generation(choose)]).wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    open.notify_changed();
    assert!(wait.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn stable_generation_keeps_the_first_read_of_a_stable_choice() {
    let signal = Arc::new(StateSignal::new());
    let (chosen, seen) = stable_generation(|| signal.clone());
    assert!(Arc::ptr_eq(&chosen, &signal));
    assert_eq!(seen, 0);

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut wait = std::pin::pin!(changed_since([(chosen, seen)]).wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    signal.notify_changed();
    assert!(wait.as_mut().poll(&mut cx).is_ready());
}

#[cfg(feature = "dart")]
#[test]
fn dart_forwarded_waker_can_register_another_endpoint() {
    struct RegisterEndpoint {
        space: Arc<StateSignal>,
        endpoint: Arc<DataSignal>,
    }

    impl std::task::Wake for RegisterEndpoint {
        fn wake(self: Arc<Self>) {
            assert!(self.space.endpoints.get().unwrap().try_lock().is_ok());
            self.space.dart_forward_to(&self.endpoint);
        }
    }

    let space = Arc::new(StateSignal::new());
    let endpoint = Arc::new(DataSignal::new());
    let extra = Arc::new(DataSignal::new());
    space.dart_forward_to(&endpoint);
    let waker = std::task::Waker::from(Arc::new(RegisterEndpoint {
        space: space.clone(),
        endpoint: extra.clone(),
    }));
    let mut cx = std::task::Context::from_waker(&waker);

    let mut wait = std::pin::pin!(endpoint.ready());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    space.notify_changed();
    assert!(wait.as_mut().poll(&mut cx).is_ready());

    space.notify_changed();
    assert!(!extra.is_idle());
}

#[cfg(feature = "dart")]
#[test]
fn dart_space_signal_supports_many_endpoints_and_prunes_dropped_ones() {
    let space = StateSignal::new();
    let dropped = Arc::new(DataSignal::new());
    space.dart_forward_to(&dropped);
    drop(dropped);
    let endpoints: Vec<_> = (0..129).map(|_| Arc::new(DataSignal::new())).collect();

    for endpoint in &endpoints {
        space.dart_forward_to(endpoint);
        space.dart_forward_to(endpoint);
    }

    assert_eq!(
        space.endpoints.get().unwrap().lock().unwrap().len(),
        endpoints.len()
    );
    space.notify_changed();
    assert!(endpoints.iter().all(|endpoint| !endpoint.is_idle()));
}

#[tokio::test]
async fn first_mark_wakes() {
    let sig = Arc::new(DataSignal::new());
    let s = sig.clone();
    let handle = tokio::spawn(async move { timeout(Duration::from_secs(1), s.notified()).await });
    tokio::task::yield_now().await;
    sig.mark();
    assert!(handle.await.unwrap().is_ok());
}

#[tokio::test]
async fn second_mark_coalesces() {
    let sig = Arc::new(DataSignal::new());
    sig.mark();
    sig.mark();
    timeout(Duration::from_secs(1), sig.ready())
        .await
        .expect("pending signal should be ready");

    sig.begin_drain();
    sig.clear_after(true);
    let s = sig.clone();
    let handle = tokio::spawn(async move { timeout(Duration::from_millis(20), s.ready()).await });
    assert!(
        handle.await.unwrap().is_err(),
        "no wake after clear without new mark",
    );
}

#[tokio::test]
async fn rearm_fires_when_nonempty() {
    let sig = Arc::new(DataSignal::new());
    sig.mark();
    let s = sig.clone();
    let _ = timeout(Duration::from_secs(1), s.notified()).await;
    sig.begin_drain();
    assert!(sig.clear_after(false));

    let s2 = sig.clone();
    let handle = tokio::spawn(async move { timeout(Duration::from_secs(1), s2.notified()).await });
    assert!(handle.await.unwrap().is_ok());
}

#[tokio::test]
async fn rearm_silent_when_empty() {
    let sig = Arc::new(DataSignal::new());
    sig.mark();
    let s = sig.clone();
    let _ = timeout(Duration::from_secs(1), s.notified()).await;
    sig.begin_drain();
    assert!(!sig.clear_after(true));

    let s2 = sig.clone();
    let handle =
        tokio::spawn(async move { timeout(Duration::from_millis(20), s2.notified()).await });
    assert!(
        handle.await.unwrap().is_err(),
        "rearm with is_empty=true must not wake",
    );
}

#[tokio::test]
async fn clear_after_rearms_when_marked_during_drain_even_if_empty_stale() {
    let sig = Arc::new(DataSignal::new());
    sig.mark();
    sig.begin_drain();
    sig.mark();
    assert!(sig.clear_after(true));
    timeout(Duration::from_secs(1), sig.ready())
        .await
        .expect("dirty drain should preserve readiness");
}

#[tokio::test]
async fn wake_all_wakes_multiple() {
    let sig = Arc::new(DataSignal::new());
    let mut handles = Vec::new();

    for _ in 0..3 {
        let s = sig.clone();
        handles.push(tokio::spawn(async move {
            timeout(Duration::from_secs(1), s.notified()).await
        }));
    }

    tokio::task::yield_now().await;
    sig.wake_all();

    for h in handles {
        assert!(h.await.unwrap().is_ok());
    }
}

/// Receives share one signal. Each arms its wait, looks at the queue again and
/// then polls. A close in between wakes all of them once, and the first one to
/// see it clears the signal for the others.
#[test]
fn wake_all_reaches_an_unpolled_wait_after_another_consumer_cleared_the_signal() {
    use futures::FutureExt;

    let signal = DataSignal::new();
    let armed = signal.ready();
    signal.wake_all();
    signal.begin_drain();
    signal.clear_after(true);

    assert!(armed.now_or_never().is_some(), "the wake was lost");
    assert!(signal.ready().now_or_never().is_none());
}

#[tokio::test]
async fn ready_observes_pending_after_cancelled_waiter() {
    let sig = DataSignal::new();
    let mut notified = Box::pin(sig.notified());
    notified.as_mut().enable();

    sig.mark();
    drop(notified);

    timeout(Duration::from_secs(1), sig.ready())
        .await
        .expect("pending flag should keep readiness visible");
}

#[tokio::test]
async fn state_signal_observes_change_after_waiter_creation() {
    let sig = StateSignal::new();
    let seen = sig.generation();
    let wait = sig.changed_after(seen);
    tokio::pin!(wait);
    sig.notify_changed();
    timeout(Duration::from_secs(1), wait)
        .await
        .expect("generation change should wake waiter");
}

#[tokio::test]
async fn state_signal_observes_change_before_await() {
    let sig = StateSignal::new();
    let seen = sig.generation();
    sig.notify_changed();
    timeout(Duration::from_secs(1), sig.changed_after(seen))
        .await
        .expect("generation change should be stateful");
}

#[test]
fn state_signal_counts_only_parked_waiters() {
    let sig = StateSignal::new();
    // No waiter: the notify only advances the generation.
    sig.notify_changed();

    let (counter, waker) = counting_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    let mut wait = std::pin::pin!(sig.changed_after(sig.generation()));
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sig.waiters.load(Ordering::SeqCst), 1);

    sig.notify_changed();
    assert_eq!(counter.count(), 1);
    assert!(wait.as_mut().poll(&mut cx).is_ready());
    assert_eq!(sig.waiters.load(Ordering::SeqCst), 0);

    let mut cancelled = Box::pin(sig.changed_after(sig.generation()));
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    assert_eq!(sig.waiters.load(Ordering::SeqCst), 0);
}
