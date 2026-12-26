//! Publications that meet the close of a no-drop publisher.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;

use super::super::super::submit::Submitter;
use super::*;

const ROUNDS: usize = 5_000;

/// Publish on one thread and close on another, both at about the same time.
/// `publish` returns whether the socket accepted the message.
fn race(publish: fn(&Submitter) -> bool) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let mut sockets: Vec<_> = (0..ROUNDS)
        .map(|_| {
            let mut sender = blocking_sender();
            let peer = add_inbox_peer(&mut sender, 0);
            (sender, peer)
        })
        .collect();

    let submitters: Vec<_> = sockets
        .iter()
        .map(|(sender, _)| sender.submitter())
        .collect();
    // Both threads spin on these, so they meet within nanoseconds.
    let started = Arc::new(AtomicUsize::new(0));
    let accepted = std::thread::spawn({
        let started = started.clone();
        move || {
            let publish_at = |(round, submitter)| {
                while started.load(Ordering::Acquire) <= round {
                    std::hint::spin_loop();
                }

                publish(submitter)
            };

            let accepted: Vec<_> = submitters.iter().enumerate().map(publish_at).collect();
            accepted
        }
    });

    let mut drained = Vec::with_capacity(ROUNDS);
    for (round, (sender, _)) in sockets.iter().enumerate() {
        started.store(round + 1, Ordering::Release);
        // Sweep the close across the publication.
        for _ in 0..round % 128 {
            std::hint::spin_loop();
        }

        sender.stop_admission();
        drained.push(sender.is_drained());
    }

    let accepted = accepted.join().unwrap();
    for (round, (sender, peer)) in sockets.iter_mut().enumerate() {
        let delivered = peer.try_recv().is_ok();
        assert_eq!(accepted[round], delivered, "round {round}: wrong result");
        assert!(
            !drained[round] || !delivered,
            "round {round}: a publication after the close saw nothing queued"
        );
        sender.shutdown();
    }
}

#[test]
fn try_send_tells_whether_it_came_before_the_close() {
    race(|submitter| submitter.try_send(Message::single("late")).is_ok());
}

#[test]
fn send_tells_whether_it_came_before_the_close() {
    race(|submitter| {
        let send = submitter.send(Message::single("late")).now_or_never();
        send.expect("the peer has space").is_ok()
    });
}
