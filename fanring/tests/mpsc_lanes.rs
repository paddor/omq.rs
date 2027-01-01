#![cfg(not(all(feature = "loom", loom)))]

use fanring::mpsc::{RecvError, TryRecvError, TrySendError, channel};

#[test]
fn closed_lane_rejects_sends_with_cached_space() {
    fn check<P: fanring::teardown::Teardown>() {
        use fanring::mpsc::{SendError, SendTimeoutError};
        use std::time::{Duration, Instant};

        let (mut tx, mut rx) = fanring::mpsc::channel_with_policy::<_, P>(4);
        tx.try_send(0).unwrap();
        assert_eq!(rx.try_recv(), Ok(0));
        let old = tx.lane();
        rx.pause(&old).unwrap();
        rx.close_lane(&old).unwrap();
        let mut replacement = tx.try_register_bounded(1).unwrap();

        assert!(tx.is_disconnected());
        assert_eq!(tx.try_send(1), Err(TrySendError::Disconnected(1)));
        assert_eq!(
            tx.try_send_unsignaled(2),
            Err(TrySendError::Disconnected(2))
        );
        assert_eq!(tx.send(3), Err(SendError(3)));
        assert_eq!(
            tx.send_timeout(4, Duration::ZERO),
            Err(SendTimeoutError::Disconnected(4))
        );
        assert_eq!(
            tx.send_deadline(5, Instant::now()),
            Err(SendTimeoutError::Disconnected(5))
        );
        #[cfg(feature = "async")]
        assert_eq!(
            futures_lite::future::block_on(tx.send_async(6)),
            Err(SendError(6))
        );
        replacement.try_send(7).unwrap();
        assert_eq!(rx.with_lane_ids().try_recv(), Ok((replacement.lane(), 7)));
    }
    check::<fanring::teardown::Deferred>();
    check::<fanring::teardown::Coordinated>();
}

#[test]
fn closed_lane_rejects_deferred_sends() {
    let (mut tx, mut rx) = channel(4);
    tx.try_send_deferred(1).unwrap();
    rx.close_lane(&tx.lane()).unwrap();
    assert_eq!(tx.try_send_deferred(2), Err(TrySendError::Disconnected(2)));
    tx.flush();
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn readiness_poll_finds_unsignaled_values_without_resuming_paused_lanes() {
    let (mut a, mut rx) = channel(4);
    let mut b = a.try_register().unwrap();
    a.try_send_unsignaled(1).unwrap();
    a.try_send_unsignaled(2).unwrap();
    b.try_send_unsignaled(11).unwrap();
    b.try_send_unsignaled(12).unwrap();
    rx.poll_all_lanes();
    assert_eq!(rx.with_lane_ids().try_recv_fair(), Ok((a.lane(), 1)));
    rx.pause(&a.lane()).unwrap();
    // Repeated polling queues each active source only once.
    rx.poll_all_lanes();
    rx.poll_all_lanes();
    assert_eq!(rx.with_lane_ids().try_recv_fair(), Ok((b.lane(), 11)));
    assert_eq!(rx.with_lane_ids().try_recv_fair(), Ok((b.lane(), 12)));
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_from(&a.lane()), Ok(2));
    a.try_send_unsignaled(3).unwrap();
    rx.poll_all_lanes();
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    rx.resume(&a.lane()).unwrap();
    assert_eq!(rx.with_lane_ids().try_recv_fair(), Ok((a.lane(), 3)));
}

#[test]
fn mixed_capacity_lanes_keep_independent_bounds_and_pause_state() {
    fn check<P: fanring::teardown::Teardown>() {
        let (mut small, mut rx) = fanring::mpsc::channel_with_policy::<_, P>(2);
        let mut large = small.try_register_with_capacity(5).unwrap();
        let mut ordinary = large.try_register().unwrap();
        assert_eq!(small.capacity(), 2);
        assert_eq!(large.capacity(), 8);
        assert_eq!(ordinary.capacity(), 2);
        for value in 0..8 {
            large.try_send(value).unwrap();
        }
        assert!(matches!(large.try_send(8), Err(TrySendError::Full(8))));
        small.try_send(20).unwrap();
        ordinary.try_send(30).unwrap();
        rx.pause(&large.lane()).unwrap();
        assert_eq!(rx.try_recv_fair(), Ok(20));
        assert_eq!(rx.try_recv_fair(), Ok(30));
        assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
        assert_eq!(rx.try_recv_from(&large.lane()), Ok(0));
        rx.resume(&large.lane()).unwrap();
        for value in 1..8 {
            assert_eq!(rx.try_recv(), Ok(value));
        }
        rx.release_consumed();
        for value in 0..8 {
            large.try_send(value).unwrap();
        }
        assert!(large.is_full());
        let old = large.lane();
        rx.close_lane(&old).unwrap();
        let mut replacement = small.try_register_with_capacity(3).unwrap();
        assert_eq!(replacement.capacity(), 4);
        assert_ne!(replacement.lane(), old);
        assert_eq!(rx.try_recv_from(&old), Err(TryRecvError::Disconnected));
        replacement.try_send(99).unwrap();
        assert_eq!(rx.try_recv(), Ok(99));
    }
    check::<fanring::teardown::Deferred>();
    check::<fanring::teardown::Coordinated>();
}

#[test]
fn custom_capacity_registration_validates_before_allocation_and_reports_disconnect() {
    let (sender, receiver) = channel::<u8>(2);
    for capacity in [0, fanring::mpsc::MAX_CAPACITY_PER_SENDER + 1] {
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                sender.try_register_with_capacity(capacity)
            }))
            .is_err()
        );
        assert_eq!(sender.registered_lanes(), 1);
    }
    drop(receiver);
    assert!(matches!(
        sender.try_register_with_capacity(8),
        Err(fanring::mpsc::TryRegisterError::Disconnected)
    ));
}

#[test]
fn returned_ids_distinguish_identical_values_and_control_the_popped_lane() {
    let (mut tx0, mut rx) = channel(4);
    let mut tx1 = tx0.try_clone().unwrap();
    for _ in 0..3 {
        tx0.try_send(7).unwrap();
        tx1.try_send(7).unwrap();
    }
    let (lane, value) = rx.with_lane_ids().try_recv_fair().unwrap();
    assert_eq!(value, 7);
    let other = if lane == tx0.lane() {
        tx1.lane()
    } else {
        assert_eq!(lane, tx1.lane());
        tx0.lane()
    };
    rx.pause(&lane).unwrap();
    for _ in 0..3 {
        assert_eq!(rx.with_lane_ids().try_recv_fair(), Ok((other, 7)));
    }
    assert_eq!(rx.with_lane_ids().try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_from(&lane), Ok(7));
    assert_eq!(rx.with_lane_ids().try_recv(), Err(TryRecvError::Empty));
    rx.resume(&lane).unwrap();
    assert_eq!(rx.with_lane_ids().try_recv(), Ok((lane, 7)));
}

#[test]
fn tagged_and_plain_pops_share_cached_windows_and_maintenance_boundaries() {
    fn check<P: fanring::teardown::Teardown>() {
        let (mut tx, mut rx) = fanring::mpsc::channel_with_policy::<_, P>(256);
        let lane = tx.lane();
        for value in 0..200 {
            tx.try_send(Box::new(value)).unwrap();
        }
        for expected in 0..200 {
            if expected % 3 == 0 {
                assert_eq!(rx.try_recv(), Ok(Box::new(expected)));
            } else {
                let result = if expected % 3 == 1 {
                    rx.with_lane_ids().try_recv()
                } else {
                    rx.with_lane_ids().try_recv_fair()
                };
                assert_eq!(result, Ok((lane, Box::new(expected))));
            }
        }
        drop(tx);
        assert_eq!(
            rx.with_lane_ids().try_recv(),
            Err(TryRecvError::Disconnected)
        );
    }
    check::<fanring::teardown::Deferred>();
    check::<fanring::teardown::Coordinated>();
}

#[test]
fn returned_id_cannot_pause_replacement_after_its_source_disconnects() {
    let (mut tx, mut rx) = channel(2);
    tx.try_send(1).unwrap();
    let (old, _) = rx.with_lane_ids().try_recv().unwrap();
    rx.close_lane(&old).unwrap();
    let mut replacement = tx.try_register_bounded(1).unwrap();
    replacement.try_send(2).unwrap();
    let (new, value) = rx.with_lane_ids().try_recv_fair().unwrap();
    assert_eq!(new, replacement.lane());
    assert_ne!(new, old);
    assert_eq!(value, 2);
    assert_eq!(rx.pause(&old), Err(RecvError));
    assert_eq!(rx.resume(&old), Err(RecvError));
    assert_eq!(rx.try_recv_from(&old), Err(TryRecvError::Disconnected));
    rx.pause(&new).unwrap();
    replacement.try_send(3).unwrap();
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_from(&new), Ok(3));
}

#[test]
fn copied_ids_from_dropped_channels_cannot_select_a_new_channel() {
    let ids = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    (0..32)
                        .map(|_| {
                            let (tx, _rx) = channel::<()>(1);
                            tx.lane()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        ids.iter().collect::<std::collections::HashSet<_>>().len(),
        ids.len()
    );
    let (mut tx, mut rx) = channel(1);
    tx.try_send(9).unwrap();
    for old in ids {
        assert_eq!(rx.pause(&old), Err(RecvError));
        assert_eq!(rx.try_recv_from(&old), Err(TryRecvError::Disconnected));
    }
    assert_eq!(rx.with_lane_ids().try_recv(), Ok((tx.lane(), 9)));
}

#[test]
fn tagged_blocking_and_timed_receives_preserve_lane_and_disconnect() {
    use std::time::{Duration, Instant};
    let (mut tx, mut rx) = channel(2);
    let lane = tx.lane();
    assert_eq!(
        rx.with_lane_ids().recv_timeout(Duration::ZERO),
        Err(fanring::mpsc::RecvTimeoutError::Timeout)
    );
    let sender = std::thread::spawn(move || {
        for value in 0..6 {
            tx.send(value).unwrap();
        }
    });
    for value in 0..6 {
        let result = match value % 3 {
            0 => rx.with_lane_ids().recv(),
            1 => rx
                .with_lane_ids()
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| RecvError),
            _ => rx
                .with_lane_ids()
                .recv_deadline(Instant::now() + Duration::from_secs(5))
                .map_err(|_| RecvError),
        };
        assert_eq!(result, Ok((lane, value)));
        rx.release_consumed();
    }
    sender.join().unwrap();
    assert_eq!(rx.with_lane_ids().recv(), Err(RecvError));
}

#[cfg(feature = "async")]
#[test]
fn tagged_async_cancellation_leaves_value_and_source_available() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let (mut tx, mut rx) = channel(2);
    let lane = tx.lane();
    let mut cx = Context::from_waker(Waker::noop());
    let mut view = rx.with_lane_ids();
    {
        let mut pending = std::pin::pin!(view.recv_async());
        assert!(pending.as_mut().poll(&mut cx).is_pending());
    }
    tx.try_send(1).unwrap();
    assert_eq!(
        futures_lite::future::block_on(view.recv_async()),
        Ok((lane, 1))
    );
    tx.try_send(2).unwrap();
    assert_eq!(view.poll_recv(&mut cx), Poll::Ready(Ok((lane, 2))));
    drop(tx);
    assert_eq!(view.poll_recv(&mut cx), Poll::Ready(Err(RecvError)));
}

#[test]
fn paused_lane_stays_full_while_other_lanes_progress() {
    let (mut slow, mut rx) = channel(4);
    let mut fast = slow.try_clone().unwrap();
    let lane = slow.lane();
    for value in 0..4 {
        slow.try_send(value).unwrap();
    }
    assert_eq!(rx.try_recv_fair(), Ok(0));
    rx.pause(&lane).unwrap();
    rx.release_consumed();
    slow.try_send(4).unwrap();
    for value in 100..110 {
        fast.try_send(value).unwrap();
        assert_eq!(rx.try_recv_fair(), Ok(value));
        rx.release_consumed();
    }
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(slow.try_send(5), Err(TrySendError::Full(5)));
    rx.resume(&lane).unwrap();
    // Resumption schedules drainage. Only consumption returns ring capacity.
    assert_eq!(slow.try_send(5), Err(TrySendError::Full(5)));
    for value in 1..5 {
        assert_eq!(rx.try_recv_fair(), Ok(value));
    }
}

#[test]
fn pause_wakes_a_sender_blocked_on_consumed_slots() {
    use std::time::Duration;

    let (mut tx, mut rx) = channel(4);
    let lane = tx.lane();
    for value in 0..4 {
        tx.try_send(value).unwrap();
    }
    assert_eq!(rx.try_recv(), Ok(0));
    assert_eq!(rx.try_recv(), Ok(1));
    std::thread::scope(|scope| {
        let sender = scope.spawn(move || {
            tx.send_timeout(4, Duration::from_secs(10)).unwrap();
            tx
        });
        rx.pause(&lane).unwrap();
        let mut tx = sender.join().unwrap();
        // Both consumed slots are free; the unread values still hold the rest.
        tx.try_send(5).unwrap();
        assert_eq!(tx.try_send(6), Err(TrySendError::Full(6)));
    });
    rx.resume(&lane).unwrap();
    for value in 2..6 {
        assert_eq!(rx.try_recv(), Ok(value));
    }
}

/// Ordinary receives skip a paused lane, so a waiting receiver has to publish
/// the slots that targeted receives took from it.
#[test]
fn blocking_receives_publish_slots_consumed_from_a_paused_lane() {
    use std::time::{Duration, Instant};

    const SEND_LIMIT: Duration = Duration::from_secs(5);
    const RECEIVE_LIMIT: Duration = Duration::from_secs(30);
    type Receive = fn(&mut fanring::mpsc::Receiver<u32>) -> u32;
    let receives: [(&str, Receive); 5] = [
        ("recv", |rx| rx.recv().unwrap()),
        ("recv_timeout", |rx| rx.recv_timeout(RECEIVE_LIMIT).unwrap()),
        ("recv_deadline", |rx| {
            rx.recv_deadline(Instant::now() + RECEIVE_LIMIT).unwrap()
        }),
        ("recv_batch_into", |rx| {
            let mut batch = Vec::new();
            assert_eq!(rx.recv_batch_into(&mut batch, 1), Ok(1));
            batch[0]
        }),
        ("tagged recv", |rx| rx.with_lane_ids().recv().unwrap().1),
    ];
    for (name, receive) in receives {
        let (mut report, mut rx) = channel(4);
        let mut tx = report.try_clone().unwrap();
        let lane = tx.lane();
        for value in 0..4 {
            tx.try_send(value).unwrap();
        }
        rx.pause(&lane).unwrap();
        assert_eq!(rx.try_recv_from(&lane), Ok(0));
        std::thread::scope(|scope| {
            // The receiver waits for this report, and the send before it
            // waits for the slot the receiver has consumed.
            scope.spawn(move || {
                let sent = tx.send_timeout(4, SEND_LIMIT).is_ok();
                report.send(u32::from(sent)).unwrap();
            });
            assert_eq!(receive(&mut rx), 1, "{name} withholds a consumed slot");
        });
    }
}

#[test]
fn pause_covers_bulk_scan_iter_and_cached_fast_paths() {
    let (mut tx, mut rx) = channel(128);
    let lane = tx.lane();
    for value in 0..80 {
        tx.try_send(value).unwrap();
    }
    assert_eq!(rx.try_recv(), Ok(0));
    rx.pause(&lane).unwrap();
    let mut out = Vec::new();
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    assert_eq!(
        rx.try_recv_batch_into(&mut out, 80),
        Err(TryRecvError::Empty)
    );
    assert_eq!(
        rx.try_recv_scan_into_while(&mut out, 80, |_| true),
        Err(TryRecvError::Empty)
    );
    assert_eq!(rx.try_iter().next(), None);
    assert!(out.is_empty());
    rx.resume(&lane).unwrap();
    assert_eq!(rx.try_recv_batch_into(&mut out, 80), Ok(79));
    assert_eq!(out, (1..80).collect::<Vec<_>>());
}

#[test]
fn targeting_paused_lane_preserves_fifo_and_pause() {
    let (mut tx, mut rx) = channel(4);
    let lane = tx.lane();
    rx.pause(&lane).unwrap();
    rx.pause(&lane).unwrap();
    assert_eq!(rx.try_recv_from(&lane), Err(TryRecvError::Empty));
    tx.try_send(1).unwrap();
    tx.try_send_unsignaled(2).unwrap();
    assert_eq!(rx.try_recv_from(&lane), Ok(1));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_from(&lane), Ok(2));
    tx.try_send(3).unwrap();
    rx.resume(&lane).unwrap();
    rx.resume(&lane).unwrap();
    assert_eq!(rx.try_recv(), Ok(3));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn targeted_unsignaled_reads_keep_remaining_values_in_rotation() {
    let (mut tx, mut rx) = channel(4);
    let lane = tx.lane();
    tx.try_send_unsignaled(1).unwrap();
    tx.try_send_unsignaled(2).unwrap();
    assert_eq!(rx.try_recv_from(&lane), Ok(1));
    assert_eq!(rx.try_recv_fair(), Ok(2));
    assert_eq!(rx.try_recv_from(&lane), Err(TryRecvError::Empty));
    tx.try_send(3).unwrap();
    assert_eq!(rx.try_recv(), Ok(3));
}

#[test]
fn ids_reject_other_channels_and_reused_slots() {
    let (tx, mut rx) = channel::<usize>(2);
    let (foreign, _) = channel::<usize>(2);
    let old = tx.lane();
    assert_ne!(old, foreign.lane());
    assert_eq!(rx.pause(&foreign.lane()), Err(RecvError));
    assert_eq!(
        rx.try_recv_from(&foreign.lane()),
        Err(TryRecvError::Disconnected)
    );
    rx.close_lane(&old).unwrap();
    let mut replacement = tx.try_register_bounded(1).unwrap();
    assert_eq!(replacement.lane_id(), tx.lane_id());
    assert_ne!(replacement.lane(), old);
    assert_eq!(rx.pause(&old), Err(RecvError));
    assert_eq!(rx.resume(&old), Err(RecvError));
    assert_eq!(rx.close_lane(&old), Err(RecvError));
    assert_eq!(rx.try_recv_from(&old), Err(TryRecvError::Disconnected));
    replacement.try_send(7).unwrap();
    assert_eq!(rx.try_recv_fair(), Ok(7));
}

#[test]
fn targeted_disconnect_drains_and_retires_paused_lane() {
    let (registrar, mut rx) = channel(2);
    let mut tx = registrar.try_clone().unwrap();
    let lane = tx.lane();
    rx.pause(&lane).unwrap();
    tx.try_send(1).unwrap();
    drop(tx);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx.try_recv_from(&lane), Ok(1));
    assert_eq!(rx.try_recv_from(&lane), Err(TryRecvError::Disconnected));
    let replacement = registrar.try_register_bounded(2).unwrap();
    assert_ne!(replacement.lane(), lane);
}

#[test]
fn empty_paused_lanes_do_not_hide_final_disconnect() {
    let (mut tx, mut rx) = channel(2);
    let lane = tx.lane();
    tx.try_send(1).unwrap();
    assert_eq!(rx.try_recv(), Ok(1));
    rx.pause(&lane).unwrap();
    // Consume any remaining readiness bit while the sender is alive.
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    drop(tx);
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Disconnected));
}

#[test]
fn paused_lanes_retire_independently_before_final_disconnect() {
    let (mut tx0, mut rx) = channel(2);
    let mut tx1 = tx0.try_clone().unwrap();
    let lane0 = tx0.lane();
    let lane1 = tx1.lane();
    tx0.try_send(1).unwrap();
    tx1.try_send(2).unwrap();
    rx.pause(&lane0).unwrap();
    rx.pause(&lane1).unwrap();
    drop(tx0);
    drop(tx1);

    assert_eq!(rx.try_recv_from(&lane0), Ok(1));
    assert_eq!(rx.try_recv_from(&lane0), Err(TryRecvError::Disconnected));
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Empty));
    rx.resume(&lane1).unwrap();
    assert_eq!(rx.try_recv_fair(), Ok(2));
    assert_eq!(rx.try_recv_fair(), Err(TryRecvError::Disconnected));
}

#[test]
fn coordinated_close_reclaims_paused_values_with_sender_alive() {
    use fanring::teardown::Coordinated;
    use std::sync::Arc;
    let (mut tx, mut rx) = fanring::mpsc::channel_with_policy::<_, Coordinated>(2);
    let value = Arc::new(());
    let weak = Arc::downgrade(&value);
    tx.try_send(value).unwrap();
    let lane = tx.lane();
    rx.pause(&lane).unwrap();
    rx.close_lane(&lane).unwrap();
    assert!(weak.upgrade().is_none());
    assert!(tx.is_disconnected());
    assert!(matches!(
        tx.try_send(Arc::new(())),
        Err(TrySendError::Disconnected(_))
    ));
}

/// A targeted receive that empties the rotation right when a readiness poll
/// is due must not carry the spent poll budget into the next receive.
#[test]
fn ready_poll_budget_survives_a_targeted_empty_receive() {
    let (mut tx, mut rx) = channel::<u32>(256);
    let lane = tx.lane();
    for value in 0..64 {
        tx.try_send(value).unwrap();
    }
    for value in 0..64 {
        assert_eq!(rx.try_recv(), Ok(value));
    }
    assert_eq!(rx.try_recv_from(&lane), Err(TryRecvError::Empty));

    tx.try_send(64).unwrap();
    assert_eq!(rx.try_recv(), Ok(64));

    // A lane that becomes ready later is still found within one interval.
    let mut quiet = tx.try_clone().unwrap();
    quiet.try_send(7).unwrap();
    let found = (0..256).any(|_| {
        let _ = tx.try_send(1_000);
        rx.try_recv() == Ok(7)
    });
    assert!(found, "a newly ready lane starved behind a busy one");
}

/// Nothing told the receiver about unsignaled values. A signaled send that
/// waits for them to leave the lane has to, before it spins or parks.
#[test]
fn waiting_send_announces_unsignaled_values_that_fill_the_lane() {
    use fanring::WaitStrategy;
    use std::time::Duration;
    type Send = fn(&mut fanring::mpsc::Sender<u32>) -> bool;

    let sends: &[Send] = &[
        |tx| tx.send(2).is_ok(),
        |tx| tx.send_timeout(2, Duration::from_secs(10)).is_ok(),
        #[cfg(feature = "async")]
        |tx| futures_lite::future::block_on(tx.send_async(2)).is_ok(),
    ];
    for strategy in [WaitStrategy::Park, WaitStrategy::SpinFor(Duration::MAX)] {
        for send in sends {
            let (mut tx, mut rx) = channel(2);
            tx.set_wait_strategy(strategy);
            tx.try_send_unsignaled(0).unwrap();
            tx.try_send_unsignaled(1).unwrap();
            // A timeout drops the receiver, which ends the send.
            let receiver = std::thread::spawn(move || {
                (0..3)
                    .map(|_| rx.recv_timeout(Duration::from_secs(5)))
                    .collect::<Result<Vec<_>, _>>()
            });
            assert!(send(&mut tx), "{strategy:?}: values never found");
            assert_eq!(receiver.join().unwrap(), Ok(vec![0, 1, 2]));
        }
    }
}

/// Slots consumed from a lane in the rotation and from a paused one come back
/// at once, whatever other lanes there are.
#[test]
fn release_consumed_frees_slots_of_queued_and_paused_lanes() {
    let (mut queued, mut rx) = channel(8);
    let mut paused = queued.try_clone().unwrap();
    let mut idle = queued.try_clone().unwrap();
    for value in 0..8 {
        queued.try_send(value).unwrap();
        paused.try_send(value).unwrap();
    }
    idle.try_send(0).unwrap();
    rx.pause(&paused.lane()).unwrap();
    // The idle lane leaves the rotation, the queued one stays in it.
    let received: i32 = (0..3).map(|_| rx.try_recv_fair().unwrap()).sum();
    assert_eq!(received, 1, "0 and 1 of one lane, 0 of the other");
    assert_eq!(rx.try_recv_from(&paused.lane()), Ok(0));
    assert!(queued.is_full() && paused.is_full());
    rx.release_consumed();
    queued.try_send(8).unwrap();
    queued.try_send(9).unwrap();
    paused.try_send(8).unwrap();
    assert!(queued.is_full() && paused.is_full());
}
