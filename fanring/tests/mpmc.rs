use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fanring::mpmc::{
    RecvError, RecvTimeoutError, SendTimeoutError, TryRecvError, TrySendError, channel,
};

/// 2^61 slots is a valid count, but 2^61 `u64` slots are not a valid
/// allocation.
#[test]
fn try_channel_rejects_a_ring_too_large_to_allocate() {
    let capacity = fanring::mpmc::MAX_CAPACITY_PER_SENDER / 2;
    assert_eq!(
        fanring::mpmc::try_channel::<u64>(capacity)
            .map(drop)
            .unwrap_err(),
        fanring::mpmc::ChannelError::CapacityTooLarge {
            requested: capacity,
            max: fanring::mpmc::MAX_CAPACITY_PER_SENDER / 8,
        }
    );
}

#[test]
fn cloned_receivers_distribute_messages() {
    let (mut tx, mut rx0) = channel(8);
    let mut rx1 = rx0.clone();
    for value in 0..8 {
        tx.try_send(value).unwrap();
    }

    let mut values = Vec::new();
    for _ in 0..4 {
        values.push(rx0.try_recv().unwrap());
        values.push(rx1.try_recv().unwrap());
    }
    values.sort_unstable();
    assert_eq!(values, (0..8).collect::<Vec<_>>());
}

#[test]
fn cloned_receiver_steals_prefetched_work() {
    let (mut tx, mut rx0) = channel(4);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    assert_eq!(rx0.try_recv(), Ok(1));

    let mut rx1 = rx0.clone();
    assert_eq!(rx1.try_recv(), Ok(2));
}

#[test]
fn receiver_drop_preserves_prefetched_work() {
    let (mut tx, mut rx0) = channel(4);
    let mut rx1 = rx0.clone();
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    assert_eq!(rx0.try_recv(), Ok(1));
    drop(rx0);
    assert_eq!(rx1.recv(), Ok(2));
}

#[test]
fn returning_to_one_receiver_drains_staged_work_before_new_lanes() {
    let (mut old_tx, mut survivor) = channel(128);
    for value in 0..64 {
        old_tx.try_send(value).unwrap();
    }
    assert_eq!(survivor.try_recv(), Ok(0));

    let other = survivor.clone();
    drop(other);

    let mut hot_tx = old_tx.try_clone().unwrap();
    for value in 64..128 {
        hot_tx.try_send(value).unwrap();
    }

    for value in 1..64 {
        assert_eq!(survivor.try_recv(), Ok(value));
    }
}

#[test]
fn receiver_drop_handoff_precedes_new_private_staging() {
    let (mut old_tx, mut dropped) = channel(128);
    let mut survivor = dropped.clone();
    for value in 0..64 {
        old_tx.try_send(value).unwrap();
    }
    assert_eq!(dropped.try_recv(), Ok(0));
    drop(dropped);

    let mut hot_tx = old_tx.try_clone().unwrap();
    for value in 64..128 {
        hot_tx.try_send(value).unwrap();
    }

    let mut received = (0..63)
        .map(|_| survivor.try_recv().unwrap())
        .collect::<Vec<_>>();
    received.sort_unstable();
    assert_eq!(received, (1..64).collect::<Vec<_>>());
}

#[test]
fn last_receiver_drop_disconnects_senders() {
    let (mut tx, rx0) = channel(1);
    let rx1 = rx0.clone();
    drop(rx0);
    assert_eq!(tx.try_send(1), Ok(()));
    drop(rx1);
    assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
}

#[test]
fn blocking_receivers_wake_for_distinct_messages() {
    let (mut tx, rx0) = channel(2);
    let rx1 = rx0.clone();
    std::thread::scope(|scope| {
        let a = scope.spawn(move || {
            let mut rx = rx0;
            rx.recv()
        });
        let b = scope.spawn(move || {
            let mut rx = rx1;
            rx.recv()
        });
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        let mut values = [a.join().unwrap().unwrap(), b.join().unwrap().unwrap()];
        values.sort_unstable();
        assert_eq!(values, [1, 2]);
    });
}

#[test]
fn dynamic_senders_share_receivers() {
    let (mut tx0, mut rx0) = channel(2);
    let mut tx1 = tx0.try_clone().unwrap();
    let mut rx1 = rx0.clone();
    tx0.try_send(1).unwrap();
    tx1.try_send(2).unwrap();
    let mut values = [rx0.try_recv().unwrap(), rx1.try_recv().unwrap()];
    values.sort_unstable();
    assert_eq!(values, [1, 2]);
}

#[test]
fn deadlines_report_unsatisfied_operation() {
    let (mut tx, mut rx) = channel(1);
    assert_eq!(
        rx.recv_deadline(Instant::now()),
        Err(RecvTimeoutError::Timeout)
    );

    tx.try_send(1).unwrap();
    assert_eq!(
        tx.send_deadline(2, Instant::now()),
        Err(SendTimeoutError::Timeout(2))
    );
}

#[test]
fn failed_send_paths_return_ownership_exactly_once() {
    struct Tracked(Arc<AtomicUsize>);

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, rx0) = channel(1);
    let rx1 = rx0.clone();
    tx.try_send(Tracked(drops.clone()))
        .unwrap_or_else(|_| unreachable!());

    let timed_out = match tx.send_timeout(Tracked(drops.clone()), Duration::ZERO) {
        Err(SendTimeoutError::Timeout(value)) => value,
        _ => panic!("full lane must time out"),
    };
    drop(timed_out);

    let still_full = match tx.try_send(Tracked(drops.clone())) {
        Err(TrySendError::Full(value)) => value,
        _ => panic!("first receiver keeps full lane connected"),
    };
    drop(rx0);
    assert!(!tx.is_disconnected());
    drop(rx1);

    let disconnected = match tx.try_send(still_full) {
        Err(TrySendError::Disconnected(value)) => value,
        _ => panic!("last receiver drop must disconnect sender"),
    };
    drop(disconnected);
    drop(tx);

    assert_eq!(drops.load(Ordering::Relaxed), 3);
}

#[test]
fn endpoint_counts_and_identity_are_exposed() {
    let (tx0, rx0) = channel::<u8>(1);
    let tx1 = tx0.try_clone().unwrap();
    let rx1 = rx0.clone();
    let (other_tx, other_rx) = channel::<u8>(1);

    assert!(tx0.same_channel(&tx1));
    assert!(!tx0.same_channel(&other_tx));
    assert!(rx0.same_channel(&rx1));
    assert!(!rx0.same_channel(&other_rx));
    assert_eq!(tx0.sender_count(), 2);
    assert_eq!(rx0.sender_count(), 2);
    assert_eq!(tx0.receiver_count(), 2);
    assert_eq!(rx0.receiver_count(), 2);

    drop(tx1);
    assert_eq!(tx0.sender_count(), 1);
    drop(rx1);
    assert_eq!(tx0.receiver_count(), 1);
    drop(rx0);
    assert_eq!(tx0.receiver_count(), 0);
    assert!(tx0.is_disconnected());
}

#[test]
fn receiver_iterators_cover_blocking_and_ready_values() {
    let (mut tx, mut rx) = channel(4);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [1, 2]);

    tx.try_send(3).unwrap();
    tx.try_send(4).unwrap();
    drop(tx);
    assert_eq!(rx.iter().collect::<Vec<_>>(), [3, 4]);

    let (mut tx, rx) = channel(1);
    tx.try_send(5).unwrap();
    drop(tx);
    assert_eq!(rx.into_iter().collect::<Vec<_>>(), [5]);
}

#[test]
fn receiver_reports_sender_disconnect_before_buffer_is_drained() {
    let (mut tx, mut rx) = channel(2);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    drop(tx);

    assert!(rx.is_disconnected());
    assert_eq!(rx.recv(), Ok(1));
    assert_eq!(rx.recv(), Ok(2));
    assert_eq!(rx.recv(), Err(RecvError));
}

#[test]
fn blocking_iterators_stay_exhausted_after_disconnect() {
    let (mut tx, mut rx) = channel(1);
    tx.try_send(1).unwrap();
    drop(tx);

    let mut iter = rx.iter();
    assert_eq!(iter.next(), Some(1));
    assert_eq!(iter.next(), None);
    assert_eq!(iter.next(), None);
}

#[test]
fn competing_receiver_may_observe_transient_empty() {
    let (mut tx, mut rx0) = channel(64);
    let mut rx1 = rx0.clone();
    for value in 0..64 {
        tx.try_send(value).unwrap();
    }

    assert_eq!(rx0.try_recv(), Ok(0));
    assert!(matches!(rx1.try_recv(), Ok(_) | Err(TryRecvError::Empty)));
}

#[test]
fn zero_sized_and_highly_aligned_values_round_trip() {
    #[derive(Debug, PartialEq, Eq)]
    struct ZeroSized;

    #[repr(align(256))]
    #[derive(Debug, PartialEq, Eq)]
    struct Aligned(usize);

    let (mut tx, mut rx) = channel(2);
    tx.try_send(ZeroSized).unwrap();
    tx.try_send(ZeroSized).unwrap();
    assert_eq!(rx.try_recv(), Ok(ZeroSized));
    assert_eq!(rx.try_recv(), Ok(ZeroSized));

    let (mut tx, mut rx) = channel(2);
    tx.try_send(Aligned(1)).unwrap();
    tx.try_send(Aligned(2)).unwrap();
    assert_eq!(rx.try_recv(), Ok(Aligned(1)));
    assert_eq!(rx.try_recv(), Ok(Aligned(2)));
}

#[test]
fn non_copy_values_survive_receiver_handoff() {
    let (mut tx, mut rx0) = channel(4);
    tx.try_send(String::from("first")).unwrap();
    tx.try_send(String::from("second")).unwrap();
    assert_eq!(rx0.try_recv().as_deref(), Ok("first"));

    let mut rx1 = rx0.clone();
    drop(rx0);
    assert_eq!(rx1.recv().as_deref(), Ok("second"));
}

#[test]
fn consumed_slots_return_once_the_receiver_catches_up() {
    // One value at a time through an 8-slot lane: each receive drains
    // everything the receiver saw. Those slots must return to the sender then,
    // not only after a whole release batch, or two values no longer fit.
    for receivers in [1, 2] {
        let (mut tx, mut rx) = channel::<u32>(8);
        let _other = (receivers == 2).then(|| rx.clone());
        for value in 0..7 {
            tx.try_send(value).unwrap();
            assert_eq!(rx.try_recv().unwrap(), value);
        }
        tx.try_send(7).unwrap();
        tx.try_send(8).unwrap();
        assert_eq!(rx.try_recv().unwrap(), 7);
        assert_eq!(rx.try_recv().unwrap(), 8);
    }
}

/// Many more lanes than one receive attempt retires, but few enough for the
/// time limits under Miri.
const MANY_SENDERS: usize = if cfg!(miri) { 50 } else { 2000 };

#[test]
fn timed_recv_reports_disconnect_after_many_senders_drop() {
    let (tx, mut rx) = channel::<u8>(1);
    let senders: Vec<_> = (0..MANY_SENDERS).map(|_| tx.try_clone().unwrap()).collect();
    drop(tx);
    drop(senders);
    // Each receive retires a bounded number of dead lanes. No sender remains
    // to notify a parked receiver, so the wait must keep retiring instead.
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5)),
        Err(RecvTimeoutError::Disconnected)
    );
}

#[test]
fn blocking_recv_returns_after_many_senders_drop() {
    let (tx, mut rx) = channel::<u8>(1);
    let senders: Vec<_> = (0..MANY_SENDERS).map(|_| tx.try_clone().unwrap()).collect();
    drop(tx);
    drop(senders);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    // A detached thread keeps a hang from stalling the test harness.
    std::thread::spawn(move || done_tx.send(rx.recv()).unwrap());
    assert_eq!(
        done_rx.recv_timeout(Duration::from_secs(10)),
        Ok(Err(RecvError))
    );
}
