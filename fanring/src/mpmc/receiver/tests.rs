use super::{LaneDrain, PREFETCH_LIMIT, RecvError, TRY_RECV_RETRIES};
use crate::blocking::{Blocking, Recheck};
use crate::error::RecvTimeoutError;
use crate::mpmc::{LANES_PER_PAGE, Sender, channel_with_policy};
use crate::teardown::{Coordinated, Deferred, Teardown};
use crate::wait::Park;
use std::time::{Duration, Instant};

fn check_new_page_requeue<P: Teardown>() {
    let (tx, mut rx) = channel_with_policy::<_, P>(PREFETCH_LIMIT + 1);
    // Registration can happen after acquire_lane refreshes its snapshot
    // and before acquire_ready_lane claims a bit in an existing group.
    let ready = rx.ready.borrow().clone();
    assert_eq!(ready.pages.len(), 1);
    let mut senders = vec![tx];
    for _ in 0..LANES_PER_PAGE {
        senders.push(senders[0].try_clone().unwrap());
    }
    for value in 0..=PREFETCH_LIMIT {
        senders.last_mut().unwrap().try_send(value).unwrap();
    }

    let (lane, publication) = rx.acquire_ready_lane(&ready).unwrap();
    assert_eq!(lane.key.slot, LANES_PER_PAGE);
    // One value remains in the newly registered ring after the first
    // batch, forcing the normal drain path to requeue its lane token.
    let drained = rx.drain_lane(lane);
    drop(publication);
    let LaneDrain::Item { value, effects } = drained else {
        panic!("newly registered lane has a published batch");
    };
    rx.apply_effects(effects);
    assert_eq!(value, 0);
    for expected in 1..=PREFETCH_LIMIT {
        assert_eq!(rx.try_recv(), Ok(expected));
    }
    drop(senders);
    assert_eq!(rx.recv(), Err(RecvError));
}

fn check_new_page_work_claim<P: Teardown>() {
    let (tx, mut rx) = channel_with_policy::<_, P>(PREFETCH_LIMIT + 1);
    let ready = rx.ready.borrow().clone();
    let mut senders = vec![tx];
    for _ in 0..LANES_PER_PAGE {
        senders.push(senders[0].try_clone().unwrap());
    }
    for value in 0..=PREFETCH_LIMIT {
        senders.last_mut().unwrap().try_send(value).unwrap();
    }
    // A receiver with the new topology drains one batch and requeues
    // the remaining value before the stale receiver claims the work bit.
    let mut fresh = rx.clone();
    for expected in 0..PREFETCH_LIMIT {
        assert_eq!(fresh.try_recv(), Ok(expected));
    }
    let claimed = rx.acquire_work_lane(&ready).map(|(lane, publication)| {
        let drained = rx.drain_lane(lane);
        drop(publication);
        let LaneDrain::Item { value, effects } = drained else {
            panic!("requeued lane has a remaining value");
        };
        rx.apply_effects(effects);
        value
    });
    // Claiming a bit through an older topology must not lose access to
    // the lane. A deferred claim must leave it reachable on the next scan.
    assert_eq!(
        claimed.map_or_else(|| rx.try_recv(), Ok),
        Ok(PREFETCH_LIMIT)
    );
    drop(senders);
    assert_eq!(rx.recv(), Err(RecvError));
}

#[test]
fn requeue_new_page_after_acquiring_through_stale_topology() {
    let checks: [fn(); 2] = [
        check_new_page_requeue::<Deferred>,
        check_new_page_requeue::<Coordinated>,
    ];
    for check in checks {
        #[cfg(all(feature = "loom", loom))]
        loom::model(check);
        #[cfg(not(all(feature = "loom", loom)))]
        check();
    }
}

#[test]
fn claim_new_page_work_through_stale_topology() {
    let checks: [fn(); 2] = [
        check_new_page_work_claim::<Deferred>,
        check_new_page_work_claim::<Coordinated>,
    ];
    for check in checks {
        #[cfg(all(feature = "loom", loom))]
        loom::model(check);
        #[cfg(not(all(feature = "loom", loom)))]
        check();
    }
}

/// Mark lanes without sending, as late senders do whose values are taken
/// already. Then send a value on another lane. Returns the senders.
fn announce_empty_lanes<P: Teardown>(tx: Sender<u32, P>, count: usize) -> Vec<Sender<u32, P>> {
    let mut senders = vec![tx];
    for _ in 0..count {
        senders.push(senders[0].try_clone().unwrap());
    }
    let (last, late) = senders.split_last_mut().unwrap();
    for tx in &*late {
        assert!(tx.shared.mark_ready(&tx.signal));
    }
    last.try_send(7).unwrap();
    senders
}

/// A receiver can take a value before its sender marks the lane. The late
/// mark then announces an empty lane. A blocking receiver that spends all
/// its attempts on such lanes must not sleep: it has not looked at the rest.
fn check_attempts_spent_on_empty_lanes<P: Teardown>() {
    let (tx, mut rx) = channel_with_policy::<_, P>(1);
    let _senders = announce_empty_lanes(tx, TRY_RECV_RETRIES + 1);

    match rx.recheck(()) {
        Recheck::Pending(()) => panic!("the receiver would sleep with a value left"),
        Recheck::Progressed((), effects) => rx.notify(effects),
        Recheck::Done(result, _) => assert_eq!(result, Ok(7)),
    }
    assert_eq!(rx.recv(), Ok(7));
}

#[test]
fn attempts_spent_on_empty_lanes_do_not_end_in_sleep() {
    let checks: [fn(); 2] = [
        check_attempts_spent_on_empty_lanes::<Deferred>,
        check_attempts_spent_on_empty_lanes::<Coordinated>,
    ];
    for check in checks {
        #[cfg(all(feature = "loom", loom))]
        loom::model(check);
        #[cfg(not(all(feature = "loom", loom)))]
        check();
    }
}

/// A timed receive can give up while it works through such lanes. The wake it
/// spent may have announced the value it did not reach, so another receiver
/// has to look.
#[cfg(not(all(feature = "loom", loom)))]
#[test]
fn timed_out_receiver_passes_its_wake_on() {
    // The attempt before registration, the recheck, and the last attempt.
    let lanes = 3 * (TRY_RECV_RETRIES + 1);
    let (tx, mut rx) = channel_with_policy::<_, Deferred>(1);
    let _senders = announce_empty_lanes(tx, lanes);
    let shared = rx.shared.clone();
    let parked = shared.data_waiters.prepare();

    assert_eq!(
        rx.recv_deadline(Instant::now()),
        Err(RecvTimeoutError::Timeout)
    );
    let timed_out = parked.wait_timeout(Duration::from_secs(5));
    assert!(!timed_out, "nobody looks for the value that is left");
    assert_eq!(rx.recv(), Ok(7));
}
