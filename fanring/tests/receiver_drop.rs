use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

#[cfg(miri)]
const RACE_ROUNDS: usize = 2;
#[cfg(not(miri))]
const RACE_ROUNDS: usize = 256;

#[derive(Debug)]
struct Counted {
    id: usize,
    drops: Arc<Vec<AtomicUsize>>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.drops[self.id].fetch_add(1, Ordering::Relaxed);
    }
}

fn counters(count: usize) -> Arc<Vec<AtomicUsize>> {
    Arc::new((0..count).map(|_| AtomicUsize::new(0)).collect())
}

fn counted(drops: &Arc<Vec<AtomicUsize>>, id: usize) -> Counted {
    Counted {
        id,
        drops: drops.clone(),
    }
}

/// Panics in `drop` when armed.
#[derive(Debug)]
struct Bomb(bool);

impl Drop for Bomb {
    fn drop(&mut self) {
        assert!(!self.0, "payload destructor panics");
    }
}

fn assert_drops(drops: &[AtomicUsize], expected: usize) {
    for (id, count) in drops.iter().enumerate() {
        assert_eq!(count.load(Ordering::Relaxed), expected, "payload {id}");
    }
}

macro_rules! receiver_drop_tests {
    ($kind:ident) => {
        mod $kind {
            use super::*;
            use fanring::teardown::Coordinated;
            use fanring::$kind::channel_with_policy;
            fn channel<T>(
                capacity: usize,
            ) -> (
                fanring::$kind::Sender<T, Coordinated>,
                fanring::$kind::Receiver<T, Coordinated>,
            ) {
                channel_with_policy(capacity)
            }

            /// Discarding a lane drops its payloads. A destructor that
            /// panics there must not leave the sender of any lane parked.
            #[test]
            fn panicking_payload_drop_still_disconnects_every_sender() {
                use fanring::$kind::SendTimeoutError;
                use std::time::Duration;

                let (mut first, rx) = channel::<Bomb>(1);
                let mut second = first.try_clone().unwrap();
                first.try_send(Bomb(true)).unwrap();
                second.try_send(Bomb(true)).unwrap();
                std::thread::scope(|scope| {
                    // Both lanes are full, so both sends park until the
                    // receiver is gone.
                    let blocked = [first, second].map(|mut sender| {
                        scope
                            .spawn(move || sender.send_timeout(Bomb(false), Duration::from_secs(5)))
                    });
                    // Let them park, so that only a wake ends the wait.
                    std::thread::sleep(Duration::from_millis(50));
                    let dropped =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(rx)));
                    assert!(dropped.is_err(), "the payload panic must propagate");
                    for sender in blocked {
                        assert!(matches!(
                            sender.join().unwrap(),
                            Err(SendTimeoutError::Disconnected(_))
                        ));
                    }
                });
            }

            /// Every payload of a lane is dropped once, also after one of
            /// them panics. A second panic must not abort the process.
            #[test]
            fn panicking_payloads_in_one_lane_drop_once_and_raise_one_panic() {
                let drops = counters(4);
                let (mut tx, rx) = channel(4);
                for (id, armed) in [true, false, true, true].into_iter().enumerate() {
                    tx.try_send((counted(&drops, id), Bomb(armed))).unwrap();
                }
                let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(rx)));
                assert!(dropped.is_err(), "the payload panic must propagate");
                assert_drops(&drops, 1);
                assert!(tx.is_disconnected());
                drop(tx);
                assert_drops(&drops, 1);
            }

            #[test]
            fn default_defers_each_lane_until_its_sender_drops() {
                for register in [false, true] {
                    let drops = counters(2);
                    let (mut tx, mut rx) = fanring::$kind::channel(4);
                    let mut cloned = tx.try_clone().unwrap();
                    if register {
                        assert!(rx.try_recv().is_err());
                    }
                    tx.try_send(counted(&drops, 0)).unwrap();
                    cloned.try_send(counted(&drops, 1)).unwrap();
                    drop(rx);
                    assert!(tx.is_disconnected());
                    assert!(cloned.is_disconnected());
                    assert_drops(&drops, 0);
                    drop(cloned);
                    assert_eq!(drops[0].load(Ordering::Relaxed), 0);
                    assert_eq!(drops[1].load(Ordering::Relaxed), 1);
                    drop(tx);
                    assert_drops(&drops, 1);
                }
            }

            #[test]
            fn both_policies_preserve_operations_and_sender_disconnect() {
                fn check<P: fanring::teardown::Teardown>() {
                    let (mut tx, mut rx) = channel_with_policy::<_, P>(4);
                    let mut cloned = tx.try_clone().unwrap();
                    tx.send_timeout(1, std::time::Duration::ZERO).unwrap();
                    cloned.send(2).unwrap();
                    drop((tx, cloned));
                    let mut values: Vec<_> = rx.iter().collect();
                    values.sort_unstable();
                    assert_eq!(values, [1, 2]);
                    assert!(rx.try_iter().next().is_none());
                    assert!(rx.into_iter().next().is_none());
                }
                check::<fanring::teardown::Deferred>();
                check::<Coordinated>();
            }

            #[test]
            fn queued_reply_disconnects_while_sender_lives() {
                let (mut tx, rx) = channel(4);
                let (reply_tx, reply_rx) = std::sync::mpsc::channel::<()>();
                tx.try_send(reply_tx).unwrap();
                drop(rx);
                assert!(tx.is_disconnected());
                assert_eq!(
                    reply_rx.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Disconnected)
                );
                drop(tx);
            }

            #[test]
            fn initial_and_cloned_lanes_drop_unread_values() {
                for register in [false, true] {
                    let drops = counters(8);
                    let (mut tx0, mut rx) = channel(4);
                    let mut tx1 = tx0.try_clone().unwrap();
                    if register {
                        assert!(rx.try_recv().is_err());
                    }
                    for id in 0..4 {
                        tx0.try_send(counted(&drops, id)).unwrap();
                        tx1.try_send(counted(&drops, id + 4)).unwrap();
                    }
                    drop(rx);
                    assert_drops(&drops, 1);
                    assert!(tx0.is_disconnected());
                    assert!(tx1.is_disconnected());
                    drop((tx0, tx1));
                    assert_drops(&drops, 1);
                }
            }

            #[test]
            fn partial_batch_drops_only_unread_values() {
                let drops = counters(128);
                let (mut tx, mut rx) = channel(128);
                for id in 0..128 {
                    tx.try_send(counted(&drops, id)).unwrap();
                }
                let received: Vec<_> = (0..3).map(|_| rx.try_recv().unwrap()).collect();
                drop(rx);
                for (id, count) in drops.iter().enumerate() {
                    let expected = usize::from(!received.iter().any(|value| value.id == id));
                    assert_eq!(count.load(Ordering::Relaxed), expected, "payload {id}");
                }
                drop(received);
                assert_drops(&drops, 1);
                drop(tx);
                assert_drops(&drops, 1);
            }

            #[test]
            fn send_racing_close_drops_values_before_sender_drops() {
                for _ in 0..RACE_ROUNDS {
                    let drops = counters(2);
                    let (mut tx, rx) = channel(2);
                    tx.try_send(counted(&drops, 0)).unwrap();
                    let barrier = Arc::new(Barrier::new(2));
                    let sender_barrier = barrier.clone();
                    let value = counted(&drops, 1);
                    let sender = std::thread::spawn(move || {
                        sender_barrier.wait();
                        drop(tx.try_send(value));
                        tx
                    });
                    barrier.wait();
                    drop(rx);
                    let tx = sender.join().unwrap();
                    assert_drops(&drops, 1);
                    assert!(tx.is_disconnected());
                    drop(tx);
                    assert_drops(&drops, 1);
                }
            }

            #[test]
            fn registration_and_send_racing_close_release_values() {
                for _ in 0..RACE_ROUNDS {
                    let drops = counters(1);
                    let (root, rx) = channel(2);
                    let barrier = Arc::new(Barrier::new(2));
                    let sender_barrier = barrier.clone();
                    let value = counted(&drops, 0);
                    let registrar = std::thread::spawn(move || {
                        sender_barrier.wait();
                        let mut child = root.try_clone();
                        if let Some(tx) = &mut child {
                            drop(tx.try_send(value));
                        } else {
                            drop(value);
                        }
                        (root, child)
                    });
                    barrier.wait();
                    drop(rx);
                    let senders = registrar.join().unwrap();
                    assert_drops(&drops, 1);
                    drop(senders);
                    assert_drops(&drops, 1);
                }
            }
        }
    };
}

receiver_drop_tests!(mpsc);
receiver_drop_tests!(mpmc);

#[test]
fn nonlast_mpmc_receiver_preserves_private_and_shared_batches() {
    for clone_before_prefetch in [false, true] {
        let drops = counters(128);
        let (mut tx, mut rx0) =
            fanring::mpmc::channel_with_policy::<_, fanring::teardown::Coordinated>(128);
        for id in 0..128 {
            tx.try_send(counted(&drops, id)).unwrap();
        }
        let rx1 = clone_before_prefetch.then(|| rx0.clone());
        let received = rx0.try_recv().unwrap();
        let mut rx1 = rx1.unwrap_or_else(|| rx0.clone());
        drop(rx0);
        assert_drops(&drops, 0);
        assert!(!tx.is_disconnected());
        // Orphaned work and the partially consumed lane must remain readable.
        let mut received = vec![received];
        received.extend((0..127).map(|_| rx1.try_recv().unwrap()));
        assert_drops(&drops, 0);
        drop(rx1);
        assert!(tx.is_disconnected());
        assert_drops(&drops, 0);
        drop(received);
        assert_drops(&drops, 1);
        drop(tx);
        assert_drops(&drops, 1);
    }
}

#[test]
fn last_mpmc_receiver_drops_orphaned_work_and_requeued_lane() {
    let drops = counters(128);
    let (mut tx, mut rx0) =
        fanring::mpmc::channel_with_policy::<_, fanring::teardown::Coordinated>(128);
    let rx1 = rx0.clone();
    for id in 0..128 {
        tx.try_send(counted(&drops, id)).unwrap();
    }
    drop(rx0.try_recv().unwrap());
    drop(rx0);
    drop(rx1);
    assert_drops(&drops, 1);
    assert!(tx.is_disconnected());
    drop(tx);
    assert_drops(&drops, 1);
}

/// A receive can stage values outside their lane. The last receiver drops
/// those too, without waiting for a sender to exit.
#[test]
fn panicking_staged_payloads_drop_once_and_raise_one_panic() {
    use fanring::mpmc::channel_with_policy;
    use fanring::teardown::Coordinated;

    let drops = counters(4);
    let (mut tx, mut rx) = channel_with_policy::<_, Coordinated>(4);
    for (id, armed) in [false, true, false, true].into_iter().enumerate() {
        tx.try_send((counted(&drops, id), Bomb(armed))).unwrap();
    }
    drop(rx.try_recv().unwrap());
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(rx)));
    assert!(dropped.is_err(), "the payload panic must propagate");
    assert_drops(&drops, 1);
    drop(tx);
    assert_drops(&drops, 1);
}

/// A deferred batch that a closed lane leaves to its sender drops there.
#[test]
fn panicking_payloads_in_a_deferred_batch_drop_once_and_raise_one_panic() {
    use fanring::mpsc::channel_with_policy;
    use fanring::teardown::Coordinated;

    let drops = counters(3);
    let (mut tx, rx) = channel_with_policy::<_, Coordinated>(4);
    for (id, armed) in [true, true, false].into_iter().enumerate() {
        tx.try_send_deferred((counted(&drops, id), Bomb(armed)))
            .unwrap();
    }
    drop(rx);
    let flushed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx.flush()));
    assert!(flushed.is_err(), "the payload panic must propagate");
    assert_drops(&drops, 1);
    drop(tx);
    assert_drops(&drops, 1);
}

/// The panic of a payload destructor ends `close_lane` early for the caller,
/// but the lane must be gone and the receiver usable.
#[test]
fn close_lane_retires_the_lane_when_a_payload_destructor_panics() {
    use fanring::mpsc::{TryRecvError, channel_with_policy};
    use fanring::teardown::Coordinated;

    let (mut other, mut rx) = channel_with_policy::<_, Coordinated>(2);
    let mut tx = other.try_clone().unwrap();
    let lane = tx.lane();
    tx.try_send(Bomb(true)).unwrap();
    let closed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rx.close_lane(&lane)));
    assert!(closed.is_err(), "the payload panic must propagate");
    assert!(tx.is_disconnected());
    assert_eq!(other.registered_lanes(), 1);
    assert!(rx.close_lane(&lane).is_err(), "the lane is retired");
    other.try_send(Bomb(false)).unwrap();
    assert!(rx.try_recv().is_ok());
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}
