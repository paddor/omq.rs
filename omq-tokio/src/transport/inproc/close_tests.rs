//! Close progress of a connect-side backlog.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::{InprocPort, InprocSender};
use crate::engine::signal::StateSignal;

/// A closing socket registers its progress signal and then checks for a
/// backlog. The relay clears the backlog and then looks for that signal. One
/// of the two must see the other, or the close waits for its deadline.
#[test]
fn close_sees_the_backlog_clear_or_its_progress_wake() {
    const ROUNDS: usize = 100_000;
    let senders: Vec<_> = (0..ROUNDS)
        .map(|_| {
            let (_, pre_ready) = crate::engine::send_pipe(1);
            InprocSender::new(
                InprocPort::new(),
                crate::engine::SendPipeLease::owned(pre_ready),
            )
        })
        .collect();
    let senders = Arc::new(senders);
    // Both threads spin on these, so they meet within nanoseconds.
    let started = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let relay = std::thread::spawn({
        let (senders, started, finished) = (senders.clone(), started.clone(), finished.clone());
        move || {
            for (round, sender) in senders.iter().enumerate() {
                while started.load(Ordering::Acquire) <= round {
                    std::hint::spin_loop();
                }
                sender.flush_backlog();
                finished.store(round + 1, Ordering::Release);
            }
        }
    });
    for (round, sender) in senders.iter().enumerate() {
        let progress = Arc::new(StateSignal::new());
        let seen = progress.generation();
        started.store(round + 1, Ordering::Release);
        // Sweep the close across the flush.
        for _ in 0..round % 64 {
            std::hint::spin_loop();
        }
        sender.watch_close(&progress);
        let drained = sender.is_empty();
        while finished.load(Ordering::Acquire) <= round {
            std::hint::spin_loop();
        }
        assert!(
            drained || progress.generation() != seen,
            "round {round}: the close saw a backlog and got no wake when it cleared"
        );
    }
    relay.join().unwrap();
}
