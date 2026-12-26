use super::{ActivePipe, ActivePipes, RoundRobinSend};
use crate::engine::ActorPeerDriverHandle;
use crate::engine::send_pipe::send_pipe;
use omq_proto::message::Message;
use omq_proto::options::Options;
use std::collections::VecDeque;
use tokio_util::sync::CancellationToken;

fn connect_pipe(send: &mut RoundRobinSend, route_id: u64) -> crate::engine::SendPipeConsumer {
    send.make_connect_pipe(
        route_id,
        false,
        #[cfg(feature = "dart")]
        None,
    )
    .rx
}

#[test]
fn batches_preserve_round_robin_order_and_scalar_cursor() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(16));
    let mut receivers: Vec<_> = (0..3).map(|id| connect_pipe(&mut send, id)).collect();
    let order: Vec<_> = send
        .submitter
        .active
        .lock()
        .active
        .iter()
        .map(|pipe| pipe.peer_id as usize)
        .collect();
    let submitter = send.submitter();
    let mut messages = (0..7_u8).map(|seq| Message::from_slice(&[seq])).collect();
    assert_eq!(submitter.try_send_many(&mut messages, 7).unwrap(), 7);
    submitter.try_send(Message::from_slice(&[7])).unwrap();

    for (position, &peer) in order.iter().enumerate() {
        let mut received = Vec::new();
        receivers[peer].drain_into(&mut received, 16, usize::MAX);
        let expected: Vec<_> = (position..8)
            .step_by(3)
            .map(|seq| Message::from_slice(&[u8::try_from(seq).unwrap()]))
            .collect();
        assert_eq!(received, expected);
    }
}

#[test]
fn partial_full_batches_publish_and_reactivate_without_losing_messages() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(2));
    let mut receivers: Vec<_> = (0..2).map(|id| connect_pipe(&mut send, id)).collect();
    let submitter = send.submitter();
    let mut messages: VecDeque<_> = (0..7_u8).map(|seq| Message::from_slice(&[seq])).collect();
    assert_eq!(submitter.try_send_many(&mut messages, 7).unwrap(), 4);
    assert_eq!(messages.front().unwrap(), &Message::from_slice(&[4]));
    let mut received = Vec::new();

    for receiver in &mut receivers {
        assert_eq!(receiver.drain_into(&mut received, 2, usize::MAX), 2);
    }

    assert_eq!(submitter.try_send_many(&mut messages, 7).unwrap(), 3);
    assert!(messages.is_empty());

    for receiver in &mut receivers {
        receiver.drain_into(&mut received, 2, usize::MAX);
    }

    let mut sequences: Vec<_> = received
        .iter()
        .map(|message| message.part_slice(0).unwrap()[0])
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (0..7).collect::<Vec<_>>());
}

#[test]
fn batch_skips_closed_peer_and_delivers_to_the_remaining_peer() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(16));
    let closed = connect_pipe(&mut send, 0);
    let mut receiver = connect_pipe(&mut send, 1);
    drop(closed);
    let submitter = send.submitter();

    let expected: Vec<_> = (0..7_u8).map(|seq| Message::from_slice(&[seq])).collect();
    let mut messages = expected.clone().into();
    assert_eq!(submitter.try_send_many(&mut messages, 7).unwrap(), 7);

    let mut batch = Vec::new();
    receiver.drain_into(&mut batch, 16, usize::MAX);
    assert_eq!(batch, expected);
}

/// A close that lands inside a batch must not hide the messages the
/// batch queued before it.
#[test]
fn batch_cut_short_by_close_reports_what_it_accepted() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    for _ in 0..300 {
        let mut send = RoundRobinSend::new(&Options::default().send_hwm(4096));
        let _receivers: Vec<_> = (0..2).map(|id| connect_pipe(&mut send, id)).collect();
        let submitter = send.submitter();
        let closed = send.submitter.closed.clone();
        let start = Arc::new(AtomicBool::new(false));
        let closing = std::thread::spawn({
            let start = start.clone();
            move || {
                while !start.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                closed.store(true, Ordering::Release);
            }
        });
        let mut messages: VecDeque<_> = (0..256).map(|_| Message::from("x")).collect();
        let before = messages.len();
        start.store(true, Ordering::Release);
        match submitter.try_send_many(&mut messages, before) {
            Ok(queued) => assert_eq!(before - messages.len(), queued),
            Err(omq_proto::TrySendError::Closed) => assert_eq!(
                messages.len(),
                before,
                "Closed after the batch queued messages"
            ),
            Err(error) => panic!("unexpected {error:?}"),
        }
        closing.join().unwrap();
    }
}

#[test]
fn deactivation_preserves_active_peer_order() {
    let mut pipes = ActivePipes::default();
    for peer_id in 0..4 {
        pipes.active.push(ActivePipe {
            peer_id,
            tx: send_pipe(4).0,
        });
    }

    pipes.cursor = 2;

    pipes.deactivate(1);

    assert_eq!(
        pipes
            .active
            .iter()
            .map(|pipe| pipe.peer_id)
            .collect::<Vec<_>>(),
        vec![0, 2, 3]
    );

    assert_eq!(pipes.cursor, 1);
}

#[test]
fn inactive_pipe_reactivates_without_timer() {
    let (tx0, mut rx0) = send_pipe(2);
    let (tx1, _rx1) = send_pipe(2);
    let mut pipes = ActivePipes::default();
    pipes.active.push(ActivePipe {
        peer_id: 0,
        tx: tx0,
    });
    pipes.active.push(ActivePipe {
        peer_id: 1,
        tx: tx1,
    });

    pipes.active[0].tx.try_send(Message::single("a")).unwrap();
    pipes.active[0].tx.try_send(Message::single("b")).unwrap();
    assert!(matches!(
        pipes.active[0].tx.try_send(Message::single("c")),
        Err(crate::engine::SendPipeError::Full(_))
    ));
    pipes.deactivate(0);
    assert_eq!(pipes.inactive.len(), 1);

    let mut batch = Vec::new();
    assert_eq!(rx0.drain_into(&mut batch, 1, usize::MAX), 1);
    pipes.try_reactivate_one();

    assert_eq!(pipes.inactive.len(), 0);
    assert!(pipes.active.iter().any(|pipe| pipe.peer_id == 0));
}

#[test]
fn inactive_pipe_rechecks_occupancy_when_lwm_flag_is_stale() {
    let (mut tx, mut rx) = send_pipe(2);
    tx.try_send(Message::single("a")).unwrap();
    tx.try_send(Message::single("b")).unwrap();

    let mut batch = Vec::new();
    assert_eq!(rx.drain_into(&mut batch, 2, usize::MAX), 2);

    // Models producer observing Full and setting above_lwm after the
    // consumer already drained below LWM, so no space wake fires.
    tx.above_lwm
        .store(true, std::sync::atomic::Ordering::Release);

    let mut pipes = ActivePipes::default();
    pipes.inactive.push(ActivePipe { peer_id: 0, tx });
    pipes.try_reactivate_when_empty();

    assert_eq!(pipes.inactive.len(), 0);
    assert_eq!(pipes.active.len(), 1);
    assert_eq!(pipes.active[0].peer_id, 0);
}

#[test]
fn no_pipe_try_send_is_full() {
    let send = RoundRobinSend::new(&Options::default().send_hwm(1));
    let submitter = send.submitter();

    let err = submitter.try_send(Message::single("mute")).unwrap_err();
    match err {
        omq_proto::error::TrySendError::Full(msg) => {
            assert_eq!(msg.part_bytes(0).unwrap(), &b"mute"[..]);
        }
        other => panic!("expected Full, got {other:?}"),
    }
}

#[test]
fn connect_pipe_buffers_before_peer_ready() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(1));
    let submitter = send.submitter();
    let mut rx = connect_pipe(&mut send, 7);

    submitter.try_send(Message::single("pre")).unwrap();
    let err = submitter.try_send(Message::single("full")).unwrap_err();
    assert!(matches!(err, omq_proto::error::TrySendError::Full(_)));

    let mut batch = Vec::new();
    assert_eq!(rx.drain_into(&mut batch, 1, usize::MAX), 1);
    assert_eq!(batch[0].part_bytes(0).unwrap(), &b"pre"[..]);
}

#[test]
fn connection_added_reuses_connect_pipe() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(2));
    let submitter = send.submitter();
    let mut rx = connect_pipe(&mut send, 7);

    submitter.try_send(Message::single("pre")).unwrap();

    let (send_pipe, mut send_pipe_rx) = send_pipe(1);
    let (inbox, _inbox_rx) = tokio::sync::mpsc::channel(1);
    let (data_inbox, _data_inbox_rx) = tokio::sync::mpsc::channel(1);

    let handle = ActorPeerDriverHandle {
        inbox: inbox.into(),
        data_inbox: data_inbox.into(),
        cancel: CancellationToken::new(),
        routes: crate::engine::driver::DirectRoutes {
            send_pipe: Some(std::sync::Arc::new(std::sync::Mutex::new(Some(send_pipe)))),
            ..Default::default()
        },
    };

    send.connection_added(7, &handle);

    submitter.try_send(Message::single("post")).unwrap();

    let mut batch = Vec::new();
    assert_eq!(rx.drain_into(&mut batch, 2, usize::MAX), 2);
    assert_eq!(batch[0].part_bytes(0).unwrap(), &b"pre"[..]);
    assert_eq!(batch[1].part_bytes(0).unwrap(), &b"post"[..]);
    assert_eq!(send_pipe_rx.drain_into(&mut batch, 1, usize::MAX), 0);
}

#[test]
fn taken_connect_pipe_keeps_its_queue_and_routes_again_under_a_new_route() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(4));
    let mut rx = connect_pipe(&mut send, 1);
    let submitter = send.submitter();
    submitter.try_send(Message::from_slice(b"queued")).unwrap();

    let tx = send.take_connect_pipe(1).expect("route 1 has a pipe");
    assert!(
        submitter
            .try_send(Message::from_slice(b"no route"))
            .is_err()
    );
    assert!(send.take_connect_pipe(1).is_none());

    send.insert_connect_pipe(2, tx);
    submitter.try_send(Message::from_slice(b"after")).unwrap();
    let mut received = Vec::new();
    rx.drain_into(&mut received, 4, usize::MAX);
    assert_eq!(
        received,
        [
            Message::from_slice(b"queued"),
            Message::from_slice(b"after")
        ]
    );
}

/// The drain that frees a full pipe wakes parked senders only while the pipe
/// is armed. A send of another handle that puts the pipe back into rotation
/// between the drain's release and its wake must pass that wake on.
#[test]
fn reactivating_send_never_swallows_the_wake_of_another_sender() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ROUNDS: usize = 200_000;
    const SWEEP: usize = 256;
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(1));
    let mut rx = connect_pipe(&mut send, 7);
    let submitter = send.submitter();
    // Both threads spin on these, so they meet within nanoseconds.
    let started = std::sync::Arc::new(AtomicUsize::new(0));
    let finished = std::sync::Arc::new(AtomicUsize::new(0));
    let drainer = std::thread::spawn({
        let (started, finished) = (started.clone(), finished.clone());
        move || {
            let mut messages = Vec::new();
            for round in 1..=ROUNDS {
                while started.load(Ordering::Acquire) != round {
                    std::hint::spin_loop();
                }
                assert_eq!(rx.drain_into(&mut messages, 1, usize::MAX), 1);
                finished.store(round, Ordering::Release);
                // Empty the pipe for the next round.
                while started.load(Ordering::Acquire) != 0 {
                    std::hint::spin_loop();
                }
                rx.drain_into(&mut messages, 1, usize::MAX);
                messages.clear();
                finished.store(0, Ordering::Release);
            }
        }
    });
    let space = {
        let pipes = submitter.active.lock();
        pipes.active[0].tx.space_available()
    };
    for round in 1..=ROUNDS {
        submitter.try_send(Message::single("a")).unwrap();
        // The handle that waits for space finds the pipe full and parks.
        assert!(submitter.try_send(Message::single("parked")).is_err());
        assert!(!submitter.send_ready());
        let seen = space.generation();
        started.store(round, Ordering::Release);
        // Sweep the send across the drain.
        for _ in 0..round % SWEEP {
            std::hint::spin_loop();
        }
        let _ = submitter.try_send(Message::single("b"));
        while finished.load(Ordering::Acquire) != round {
            std::hint::spin_loop();
        }
        started.store(0, Ordering::Release);
        while finished.load(Ordering::Acquire) != 0 {
            std::hint::spin_loop();
        }
        assert_ne!(
            space.generation(),
            seen,
            "round {round}: the pipe is empty, and the parked sender got no wake"
        );
    }
    drainer.join().unwrap();
}

/// `try_send` finds the pipe with space that `send_ready` saw, whichever
/// inactive pipe the reactivation cursor points at.
#[test]
fn try_send_reaches_the_drained_pipe_that_send_ready_found() {
    let mut send = RoundRobinSend::new(&Options::default().send_hwm(1));
    let mut receivers: Vec<_> = (0..3).map(|id| connect_pipe(&mut send, id)).collect();
    let submitter = send.submitter();
    let mut drain = |peer: u64| {
        let receiver = &mut receivers[usize::try_from(peer).unwrap()];
        assert_eq!(receiver.drain_into(&mut Vec::new(), 1, usize::MAX), 1);
    };

    while submitter.try_send(Message::single("fill")).is_ok() {}
    assert!(submitter.active.lock().active.is_empty());
    // One active pipe that nobody found full yet, and two inactive ones.
    drain(0);
    submitter.try_send(Message::single("active")).unwrap();
    let drained = {
        let pipes = submitter.active.lock();
        assert_eq!(pipes.active[0].peer_id, 0);
        pipes.inactive[(pipes.inactive_cursor + 1) % 2].peer_id
    };
    drain(drained);

    assert!(submitter.send_ready());
    assert_eq!(
        submitter
            .try_send_routed(Message::single("space"))
            .expect("send_ready saw a pipe with space"),
        drained
    );
}
