//! Deferred sends: publication on flush, full, other sends, and drop, and
//! value ownership after receiver drop, under both teardown policies.

use fanring::mpsc::{Receiver, Sender, TryRecvError, TrySendError};
use fanring::teardown::{Coordinated, Deferred, Teardown};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// More values than a ring starts with, so a batch spans ring growth.
const GROWN_BATCH: usize = 3000;

fn channel<T, P: Teardown>(capacity: usize) -> (Sender<T, P>, Receiver<T, P>) {
    fanring::mpsc::channel_with_policy(capacity)
}

#[derive(Debug)]
struct Tracked(Arc<AtomicUsize>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn check_publish_on_flush_full_and_drop<P: Teardown>() {
    let (mut tx, mut rx) = channel::<_, P>(2);
    tx.try_send_deferred(0).unwrap();
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    tx.flush();
    assert_eq!(rx.try_recv_fair(), Ok(0));
    rx.release_consumed();
    tx.try_send_deferred(1).unwrap();
    tx.try_send_deferred(2).unwrap();
    assert_eq!(tx.try_send_deferred(3), Err(TrySendError::Full(3)));
    assert_eq!(rx.try_recv_fair(), Ok(1));
    assert_eq!(rx.try_recv_fair(), Ok(2));
    rx.release_consumed();
    tx.try_send_deferred(3).unwrap();
    drop(tx);
    assert_eq!(rx.try_recv_fair(), Ok(3));
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Disconnected));
}

#[test]
fn deferred_sends_publish_on_flush_full_and_drop() {
    check_publish_on_flush_full_and_drop::<Deferred>();
    check_publish_on_flush_full_and_drop::<Coordinated>();
}

fn check_ordinary_send_publishes_the_batch<P: Teardown>() {
    let (mut tx, mut rx) = channel::<_, P>(4);
    tx.try_send_deferred(0).unwrap();
    tx.try_send(1).unwrap();
    tx.try_send_deferred(2).unwrap();
    tx.try_send(3).unwrap();
    for expected in 0..4 {
        assert_eq!(rx.try_recv_fair(), Ok(expected));
    }
}

#[test]
fn an_ordinary_send_publishes_the_batch_first() {
    check_ordinary_send_publishes_the_batch::<Deferred>();
    check_ordinary_send_publishes_the_batch::<Coordinated>();
}

fn check_failed_send_signals_the_batch<P: Teardown>() {
    let (mut tx, mut rx) = channel::<_, P>(2);
    tx.try_send_deferred(0).unwrap();
    tx.try_send_deferred(1).unwrap();
    assert_eq!(tx.try_send(2), Err(TrySendError::Full(2)));
    // No flush: the failed send published and signaled the batch.
    assert_eq!(rx.try_recv_fair(), Ok(0));
    assert_eq!(rx.try_recv_fair(), Ok(1));
}

#[test]
fn a_failed_send_publishes_and_signals_the_batch() {
    check_failed_send_signals_the_batch::<Deferred>();
    check_failed_send_signals_the_batch::<Coordinated>();
}

fn check_unsignaled_send_signals_the_batch<P: Teardown>() {
    let (mut tx, mut rx) = channel::<_, P>(2);
    tx.try_send_deferred(0).unwrap();
    tx.try_send_unsignaled(1).unwrap();
    assert_eq!(rx.try_recv_fair(), Ok(0));
    tx.flush();
    assert_eq!(rx.try_recv_fair(), Ok(1));
}

#[test]
fn an_unsignaled_send_signals_the_batch_first() {
    check_unsignaled_send_signals_the_batch::<Deferred>();
    check_unsignaled_send_signals_the_batch::<Coordinated>();
}

fn check_grown_batch_arrives_in_order<P: Teardown>() {
    let (mut tx, mut rx) = channel::<_, P>(4096);
    for value in 0..GROWN_BATCH {
        tx.try_send_deferred(value).unwrap();
    }
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    tx.flush();
    for expected in 0..GROWN_BATCH {
        assert_eq!(rx.try_recv_fair(), Ok(expected));
    }
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
}

#[test]
fn a_batch_spanning_ring_growth_arrives_in_order() {
    check_grown_batch_arrives_in_order::<Deferred>();
    check_grown_batch_arrives_in_order::<Coordinated>();
}

#[test]
fn deferred_values_remain_owned_across_receiver_drop() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = fanring::mpsc::channel(2);
    assert!(tx.try_send_deferred(Tracked(drops.clone())).is_ok());
    drop(rx);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    let returned = tx.try_send_deferred(Tracked(drops.clone())).err().unwrap();
    assert!(matches!(returned, TrySendError::Disconnected(_)));
    drop(returned);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn coordinated_flush_drops_a_batch_its_receiver_left_behind() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = channel::<_, Coordinated>(4);
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    drop(rx);
    // The open batch owns cleanup of its values until it ends.
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    tx.flush();
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    assert!(tx.is_disconnected());
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn coordinated_flush_drops_a_grown_batch_its_receiver_left_behind() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = channel::<_, Coordinated>(4096);
    for _ in 0..GROWN_BATCH {
        tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    }
    drop(rx);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    tx.flush();
    assert_eq!(drops.load(Ordering::Relaxed), GROWN_BATCH);
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), GROWN_BATCH);
}

#[test]
fn coordinated_disconnected_send_drops_the_open_batch() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = channel::<_, Coordinated>(4);
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    drop(rx);
    let returned = tx.try_send_deferred(Tracked(drops.clone())).err().unwrap();
    assert!(matches!(returned, TrySendError::Disconnected(_)));
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    drop(returned);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn coordinated_ordinary_send_after_receiver_drop_drops_the_open_batch() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = channel::<_, Coordinated>(4);
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    drop(rx);
    let returned = tx.try_send(Tracked(drops.clone())).err().unwrap();
    assert!(matches!(returned, TrySendError::Disconnected(_)));
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    drop(returned);
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn coordinated_sender_drop_drops_an_open_batch_its_receiver_left_behind() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx) = channel::<_, Coordinated>(4);
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    drop(rx);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(tx);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn coordinated_close_lane_leaves_an_open_batch_to_its_flush() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, mut rx) = channel::<_, Coordinated>(4);
    let lane = tx.lane();
    tx.try_send(Tracked(drops.clone())).unwrap();
    drop(rx.try_recv_fair().unwrap());
    tx.try_send_deferred(Tracked(drops.clone())).unwrap();
    rx.close_lane(&lane).unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    tx.flush();
    assert_eq!(drops.load(Ordering::Relaxed), 2);
    assert!(tx.is_disconnected());
}

/// Panics in `drop` when armed.
#[derive(Debug)]
struct Bomb(bool);

impl Drop for Bomb {
    fn drop(&mut self) {
        assert!(!self.0, "payload destructor panics");
    }
}

#[test]
fn coordinated_sender_drop_announces_itself_when_its_batch_panics() {
    let (mut tx, mut rx) = channel::<_, Coordinated>(4);
    let lane = tx.lane();
    tx.try_send(Bomb(false)).unwrap();
    drop(rx.try_recv_fair().unwrap());
    // The closed lane leaves the open batch to the sender's drop.
    tx.try_send_deferred(Bomb(true)).unwrap();
    rx.close_lane(&lane).unwrap();
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(tx)));
    assert!(dropped.is_err(), "the payload panic must propagate");
    assert_eq!(rx.sender_count(), 0);
    assert!(matches!(
        rx.try_recv_fair(),
        Err(TryRecvError::Disconnected)
    ));
}
