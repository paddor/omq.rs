//! MPSC deferred batches: publication, wakes, and teardown racing a batch.
//! Endpoints stay alive across joins so a disconnect cannot hide a missed
//! wake.

use crate::support::{DropCount, model};
use fanring::mpsc::{RecvError, TrySendError};
use fanring::teardown::{Coordinated, Deferred};
use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;

macro_rules! wake_models {
    ($module:ident, $policy:ty) => {
        mod $module {
            use super::*;

            fn channel<T>(
                capacity: usize,
            ) -> (
                fanring::mpsc::Sender<T, $policy>,
                fanring::mpsc::Receiver<T, $policy>,
            ) {
                fanring::mpsc::channel_with_policy(capacity)
            }

            /// Receives `count` values on another thread.
            fn receive(
                mut rx: fanring::mpsc::Receiver<usize, $policy>,
                count: usize,
            ) -> thread::JoinHandle<(fanring::mpsc::Receiver<usize, $policy>, Vec<usize>)> {
                thread::spawn(move || {
                    let values = (0..count).map(|_| rx.recv().unwrap()).collect();
                    (rx, values)
                })
            }

            #[test]
            fn flush_wakes_a_parked_receiver() {
                model(|| {
                    let (mut tx, rx) = channel(2);
                    let receiver = receive(rx, 2);
                    tx.try_send_deferred(0).unwrap();
                    tx.try_send_deferred(1).unwrap();
                    tx.flush();
                    let (_rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0, 1]);
                    drop(tx);
                });
            }

            #[test]
            fn waiting_send_announces_an_unsignaled_value() {
                model(|| {
                    let (mut tx, rx) = channel(1);
                    let receiver = receive(rx, 2);
                    tx.try_send_unsignaled(0).unwrap();
                    tx.send(1).unwrap();
                    let (_rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0, 1]);
                    drop(tx);
                });
            }

            #[test]
            fn batches_racing_a_drain_are_not_lost() {
                model(|| {
                    let (mut tx, rx) = channel(2);
                    let receiver = receive(rx, 2);
                    tx.try_send_deferred(0).unwrap();
                    tx.flush();
                    tx.try_send_deferred(1).unwrap();
                    tx.flush();
                    let (_rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0, 1]);
                    drop(tx);
                });
            }

            #[test]
            fn blocking_send_after_a_full_batch_wakes_the_receiver() {
                model(|| {
                    let (mut tx, rx) = channel(2);
                    let receiver = receive(rx, 3);
                    tx.try_send_deferred(0).unwrap();
                    tx.try_send_deferred(1).unwrap();
                    // The ring holds only unpublished values. Waiting for
                    // capacity must publish and signal them first.
                    tx.send(2).unwrap();
                    let (_rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0, 1, 2]);
                    drop(tx);
                });
            }

            #[test]
            fn a_failed_send_signals_the_batch() {
                model(|| {
                    let (mut tx, rx) = channel(2);
                    let receiver = receive(rx, 2);
                    tx.try_send_deferred(0).unwrap();
                    tx.try_send_deferred(1).unwrap();
                    // Full unless the receiver already freed a slot. Either
                    // way the batch is visible without a flush.
                    let result = tx.try_send(2);
                    assert!(matches!(result, Ok(()) | Err(TrySendError::Full(2))));
                    let (_rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0, 1]);
                    drop(tx);
                });
            }

            #[test]
            fn an_unsignaled_send_signals_the_batch() {
                model(|| {
                    let (mut tx, rx) = channel(2);
                    let receiver = receive(rx, 1);
                    tx.try_send_deferred(0).unwrap();
                    tx.try_send_unsignaled(1).unwrap();
                    let (mut rx, values) = receiver.join().unwrap();
                    assert_eq!(values, [0]);
                    // The unsignaled value itself needs a later signal.
                    tx.flush();
                    assert_eq!(rx.recv(), Ok(1));
                    drop(tx);
                });
            }

            #[test]
            fn sender_drop_publishes_an_open_batch() {
                model(|| {
                    let (mut tx, mut rx) = channel(2);
                    let receiver = thread::spawn(move || {
                        assert_eq!(rx.recv(), Ok(0));
                        assert_eq!(rx.recv(), Ok(1));
                        assert_eq!(rx.recv(), Err(RecvError));
                    });
                    tx.try_send_deferred(0).unwrap();
                    tx.try_send_deferred(1).unwrap();
                    drop(tx);
                    receiver.join().unwrap();
                });
            }
        }
    };
}

wake_models!(deferred, Deferred);
wake_models!(coordinated, Coordinated);

fn coordinated<T>(
    capacity: usize,
) -> (
    fanring::mpsc::Sender<T, Coordinated>,
    fanring::mpsc::Receiver<T, Coordinated>,
) {
    fanring::mpsc::channel_with_policy(capacity)
}

fn counters<const N: usize>() -> [Arc<AtomicUsize>; N] {
    std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)))
}

fn drops<const N: usize>(counters: &[Arc<AtomicUsize>; N]) -> [usize; N] {
    std::array::from_fn(|i| counters[i].load(Ordering::Relaxed))
}

#[test]
fn coordinated_flush_racing_receiver_drop_drops_each_value_once() {
    model(|| {
        let counts = counters::<2>();
        let (mut tx, rx) = coordinated(2);
        let values = counts.clone().map(DropCount);
        let sender = thread::spawn(move || {
            for value in values {
                drop(tx.try_send_deferred(value));
            }
            tx.flush();
            tx
        });
        drop(rx);
        let tx = sender.join().unwrap();
        // Coordinated teardown does not wait for the sender to drop.
        assert_eq!(drops(&counts), [1, 1]);
        drop(tx);
        assert_eq!(drops(&counts), [1, 1]);
    });
}

#[test]
fn coordinated_sends_ending_a_batch_racing_receiver_drop_drop_each_value_once() {
    model(|| {
        let counts = counters::<3>();
        let (mut tx, rx) = coordinated(4);
        let [a, b, c] = counts.clone().map(DropCount);
        let sender = thread::spawn(move || {
            // A disconnect may end the batch at either deferred send; the
            // ordinary send ends it otherwise. No flush.
            drop(tx.try_send_deferred(a));
            drop(tx.try_send_deferred(b));
            drop(tx.try_send(c));
            tx
        });
        drop(rx);
        let tx = sender.join().unwrap();
        assert_eq!(drops(&counts), [1, 1, 1]);
        drop(tx);
        assert_eq!(drops(&counts), [1, 1, 1]);
    });
}

#[test]
fn coordinated_sender_drop_with_an_open_batch_racing_receiver_drop() {
    model(|| {
        let counts = counters::<2>();
        let (mut tx, rx) = coordinated(2);
        let values = counts.clone().map(DropCount);
        let sender = thread::spawn(move || {
            for value in values {
                drop(tx.try_send_deferred(value));
            }
            drop(tx);
        });
        drop(rx);
        sender.join().unwrap();
        assert_eq!(drops(&counts), [1, 1]);
    });
}

#[test]
fn coordinated_close_lane_racing_a_batch_drops_it_with_the_sender_alive() {
    model(|| {
        let counts = counters::<2>();
        let (mut tx, mut rx) = coordinated(2);
        let lane = tx.lane();
        let [first, second] = counts.clone().map(DropCount);
        // Let the receiver adopt the lane before the race.
        tx.try_send(first).unwrap();
        drop(rx.recv().unwrap());
        rx.release_consumed();
        let sender = thread::spawn(move || {
            drop(tx.try_send_deferred(second));
            tx.flush();
            tx
        });
        rx.close_lane(&lane).unwrap();
        let tx = sender.join().unwrap();
        assert_eq!(drops(&counts), [1, 1]);
        assert!(tx.is_disconnected());
        drop(tx);
        drop(rx);
        assert_eq!(drops(&counts), [1, 1]);
    });
}

#[test]
fn deferred_flush_racing_receiver_drop_keeps_values_until_sender_drop() {
    model(|| {
        let counts = counters::<2>();
        let (mut tx, rx) = fanring::mpsc::channel::<DropCount>(2);
        let values = counts.clone().map(DropCount);
        let sender = thread::spawn(move || {
            for value in values {
                drop(tx.try_send_deferred(value));
            }
            tx.flush();
            tx
        });
        drop(rx);
        let tx = sender.join().unwrap();
        // A value refused as disconnected returns to the sender and drops.
        assert!(drops(&counts).iter().all(|&count| count <= 1));
        drop(tx);
        assert_eq!(drops(&counts), [1, 1]);
    });
}
