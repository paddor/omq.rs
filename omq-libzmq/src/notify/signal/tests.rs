use super::*;
use std::sync::atomic::AtomicU32;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn a_signal_is_claimed_once_until_the_reset() {
    let state = SignalState::default();
    assert!(state.claim());
    assert!(!state.claim());

    state.reset();
    assert!(state.claim());
}

#[test]
fn a_watched_descriptor_gets_every_signal() {
    let state = SignalState::default();
    assert!(!state.is_watched());
    assert!(state.watch());
    assert!(!state.watch());
    assert!(state.claim());
    assert!(state.claim());
}

/// The channel stands for the descriptor. A consumer that resets it and then
/// finds nothing new must get a signal for the next change.
#[test]
fn no_change_is_missed_without_a_signal() {
    const CHANGES: u32 = 200_000;
    let state = SignalState::default();
    let changes = AtomicU32::new(0);
    let (signal, signals) = mpsc::channel();

    std::thread::scope(|scope| {
        scope.spawn(|| {
            let signal = signal;
            for _ in 0..CHANGES {
                changes.fetch_add(1, Ordering::Release);
                if state.claim() {
                    signal.send(()).unwrap();
                }
            }
            // Keep the channel open, so a missed signal is a timeout.
            while changes.load(Ordering::Relaxed) != 0 {
                std::thread::park_timeout(Duration::from_millis(1));
            }
        });

        while changes.load(Ordering::Acquire) != CHANGES {
            signals
                .recv_timeout(Duration::from_secs(20))
                .expect("a change without a signal");
            while signals.try_recv().is_ok() {}
            state.reset();
        }
        changes.store(0, Ordering::Relaxed);
    });
}
