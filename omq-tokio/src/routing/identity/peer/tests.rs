use std::time::Duration;

use super::*;
use crate::engine::send_pipe;

static MANDATORY: AtomicBool = AtomicBool::new(true);

#[test]
fn direct_identity_send_returns_body_unchanged_when_full() {
    let routes = PeerRoutes::new();
    let (producer, _receiver) = crate::engine::peer_send_pipe(1, &omq_proto::Options::default());
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(producer));
    let lanes = SenderLanes::default();
    let body = Message::single("body");
    assert!(matches!(
        routes.try_send_to(b"id", body.clone(), &MANDATORY, &lanes),
        Ok(Ok(()))
    ));
    let result = routes.try_send_to(b"id", body.clone(), &MANDATORY, &lanes);

    match result {
        Ok(Err(SendRetry::Full(returned, _))) => assert_eq!(returned, body),
        _ => panic!("expected full peer route"),
    }
}

#[tokio::test]
async fn ring_progress_returns_when_another_sender_claims_shared_capacity() {
    use futures::FutureExt;

    let routes = PeerRoutes::new();
    let (producer, mut receiver) = crate::engine::peer_send_pipe(1, &omq_proto::Options::default());
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(producer));
    let first = SenderLanes::default();
    let second = first.clone();
    let message = Message::multipart(["id", "body"]);

    routes
        .try_send(message.clone(), &MANDATORY, &first)
        .unwrap();
    assert!(matches!(
        routes.try_send(message.clone(), &MANDATORY, &first),
        Err(TrySendError::Full(_))
    ));

    let wait = routes.wait_send_progress(&message, &first);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());

    receiver.drain_into(&mut Vec::new(), 1, usize::MAX);
    routes
        .try_send(message.clone(), &MANDATORY, &second)
        .unwrap();
    assert!(wait.as_mut().now_or_never().is_some());

    // The retry now waits for the shared budget, not the empty first ring.
    assert!(matches!(
        routes.try_send(message.clone(), &MANDATORY, &first),
        Err(TrySendError::Full(_))
    ));

    let wait = routes.wait_send_progress(&message, &first);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());
    receiver.drain_into(&mut Vec::new(), 1, usize::MAX);
    assert!(wait.as_mut().now_or_never().is_some());
}

#[tokio::test]
async fn registration_limit_waits_until_retired_sender_is_reclaimed() {
    use futures::FutureExt;

    let routes = PeerRoutes::new();
    let options = omq_proto::Options::default().peer_max_senders(3);
    let (producer, mut receiver) = crate::engine::peer_send_pipe(128, &options);
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(producer));
    let mut senders: Vec<_> = (0..3).map(|_| SenderLanes::default()).collect();
    let message = Message::multipart(["id", "body"]);

    for sender in &senders {
        routes
            .try_send(message.clone(), &MANDATORY, sender)
            .unwrap();
    }

    let waiting_sender = SenderLanes::default();
    assert!(matches!(
        routes.try_send(message.clone(), &MANDATORY, &waiting_sender),
        Err(TrySendError::Full(_))
    ));

    let wait = routes.wait_send_progress(&message, &waiting_sender);
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());

    senders.pop();
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "retired rings count"
    );

    receiver.drain_into(&mut Vec::new(), 128, usize::MAX);
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("retirement must wake the registration waiter");

    routes
        .try_send(message.clone(), &MANDATORY, &waiting_sender)
        .unwrap();
}

#[test]
fn handover_retires_every_clone_lane_and_ignores_old_disconnect() {
    let routes = PeerRoutes::new();
    let first = SenderLanes::default();
    let second = first.clone();
    let (old, old_rx) = crate::engine::peer_send_pipe(4, &omq_proto::Options::default());
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(old));

    for sender in [&first, &second] {
        routes
            .try_send(Message::multipart(["id", "old"]), &MANDATORY, sender)
            .unwrap();
    }

    let old_table = routes.table.load_full().unwrap();
    let old_first = first.table.load_full();
    let old_second = second.table.load_full();
    let (new, mut new_rx) = crate::engine::peer_send_pipe(4, &omq_proto::Options::default());
    routes.insert(2, Bytes::from_static(b"id"), PeerTarget::Pipe(new));

    for cache in [&old_first, &old_second] {
        assert!(
            cache[b"id".as_slice()]
                .lane
                .as_ref()
                .unwrap()
                .producer
                .lock()
                .unwrap()
                .is_none()
        );
    }

    assert!(old_table[b"id".as_slice()].target.lock().unwrap().is_none());
    drop(old_rx);
    routes.remove(1);

    routes
        .try_send(Message::multipart(["id", "new"]), &MANDATORY, &first)
        .unwrap();
    assert_eq!(first.table.load().len(), 1, "retired cache entry reclaimed");

    let mut received = Vec::new();
    assert_eq!(new_rx.drain_into(&mut received, 4, 1024), 1);
    assert_eq!(received[0], Message::single("new"));

    routes.shutdown();
    assert!(
        first.table.load()[b"id".as_slice()]
            .lane
            .as_ref()
            .unwrap()
            .producer
            .lock()
            .unwrap()
            .is_none()
    );
    assert!(new_rx.is_disconnected());
}

#[test]
fn cached_lane_send_follows_a_replaced_or_removed_identity() {
    let routes = PeerRoutes::new();
    let lanes = SenderLanes::default();
    let (old, mut old_rx) = crate::engine::peer_send_pipe(4, &omq_proto::Options::default());
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(old));
    routes
        .try_send(Message::multipart(["id", "old"]), &MANDATORY, &lanes)
        .unwrap();

    // The cached lane of a replaced route holds no producer, so the next
    // send reaches the replacement through the route table.
    let (new, mut new_rx) = crate::engine::peer_send_pipe(4, &omq_proto::Options::default());
    routes.insert(2, Bytes::from_static(b"id"), PeerTarget::Pipe(new));
    routes
        .try_send(Message::multipart(["id", "new"]), &MANDATORY, &lanes)
        .unwrap();

    let mut received = Vec::new();
    assert_eq!(old_rx.drain_into(&mut received, 4, usize::MAX), 1);
    assert_eq!(new_rx.drain_into(&mut received, 4, usize::MAX), 1);
    assert_eq!(received, [Message::single("old"), Message::single("new")]);

    // A removed identity is unroutable even though this clone cached it.
    routes.remove(2);
    assert!(matches!(
        routes.try_send(Message::multipart(["id", "gone"]), &MANDATORY, &lanes),
        Err(TrySendError::Error(Error::Unroutable))
    ));
}

#[test]
fn unrelated_peer_send_ignores_update_and_other_peer_locks() {
    let routes = Arc::new(PeerRoutes::new());
    let (first_tx, _first_rx) = send_pipe(1);
    let (second_tx, mut second_rx) = send_pipe(1);
    routes.insert(1, Bytes::from_static(b"first"), PeerTarget::Pipe(first_tx));
    routes.insert(
        2,
        Bytes::from_static(b"second"),
        PeerTarget::Pipe(second_tx),
    );

    let first = routes.table.load().as_ref().unwrap()[b"first".as_slice()].clone();
    let update = routes.update.lock().unwrap();
    let first_guard = first.target.lock().unwrap();
    let sender = routes.clone();
    let (done, finished) = std::sync::mpsc::channel();

    let worker = std::thread::spawn(move || {
        let result = sender.try_send(
            Message::multipart(["second", "body"]),
            &MANDATORY,
            &SenderLanes::default(),
        );
        done.send(result).unwrap();
    });

    let result = finished.recv_timeout(Duration::from_secs(1));

    // Always release both locks and join, including when the assertion
    // fails. A regression must not leave a blocked background thread.
    drop(first_guard);
    drop(update);
    worker.join().unwrap();

    result
        .expect("unrelated sends must not acquire either held lock")
        .unwrap();

    let mut received = Vec::new();
    assert_eq!(second_rx.drain_into(&mut received, 2, usize::MAX), 1);
    assert_eq!(received.pop().unwrap(), Message::single("body"));
}

#[test]
fn retired_table_views_cannot_keep_old_peer_producers_alive() {
    let routes = PeerRoutes::new();
    let (old_tx, old_rx) = send_pipe(1);
    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(old_tx));
    let old_table = routes.table.load_full().unwrap();
    let (new_tx, new_rx) = send_pipe(1);
    routes.insert(2, Bytes::from_static(b"id"), PeerTarget::Pipe(new_tx));

    assert!(old_rx.is_disconnected());
    assert!(old_table[b"id".as_slice()].target.lock().unwrap().is_none());
    assert_eq!(routes.peer_for_identity(b"id"), Some(2));
    routes.remove(1);
    assert_eq!(routes.peer_for_identity(b"id"), Some(2));

    let new_table = routes.table.load_full().unwrap();
    routes.shutdown();
    assert!(new_rx.is_disconnected());
    assert!(new_table[b"id".as_slice()].target.lock().unwrap().is_none());

    assert!(matches!(
        routes.try_send(
            Message::multipart(["id", "body"]),
            &MANDATORY,
            &SenderLanes::default()
        ),
        Err(TrySendError::Closed)
    ));
}

/// A close lets its peers go once admission stopped and the lanes are empty.
/// A send that found the socket open just before must not add a message after
/// that: it would report success and be dropped.
#[test]
fn no_send_succeeds_after_a_close_found_the_lanes_drained() {
    use std::sync::atomic::AtomicUsize;

    const ROUNDS: usize = 20_000;
    for cached in [true, false] {
        let mut receivers = Vec::new();
        let sockets: Arc<Vec<_>> = Arc::new(
            (0..ROUNDS)
                .map(|_| {
                    let routes = PeerRoutes::new();
                    let (producer, mut receiver) =
                        crate::engine::peer_send_pipe(4, &omq_proto::Options::default());
                    routes.insert(1, Bytes::from_static(b"id"), PeerTarget::Pipe(producer));
                    let lanes = SenderLanes::default();
                    if cached {
                        let first = Message::single("first");
                        assert!(matches!(
                            routes.try_send_to(b"id", first, &MANDATORY, &lanes),
                            Ok(Ok(()))
                        ));
                        receiver.drain_into(&mut Vec::new(), 1, usize::MAX);
                    }
                    receivers.push(receiver);
                    (routes, lanes)
                })
                .collect(),
        );
        // Both threads spin on these, so they meet within nanoseconds.
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let sender = std::thread::spawn({
            let (sockets, started, finished) = (sockets.clone(), started.clone(), finished.clone());
            move || {
                for (round, (routes, lanes)) in sockets.iter().enumerate() {
                    while started.load(Ordering::Acquire) <= round {
                        std::hint::spin_loop();
                    }
                    let _ = routes.try_send_to(b"id", Message::single("late"), &MANDATORY, lanes);
                    finished.store(round + 1, Ordering::Release);
                }
            }
        });
        for (round, (routes, _)) in sockets.iter().enumerate() {
            started.store(round + 1, Ordering::Release);
            // Sweep the close across the send.
            for _ in 0..round % 256 {
                std::hint::spin_loop();
            }
            routes.stop_admission();
            let drained = routes.is_drained();
            while finished.load(Ordering::Acquire) <= round {
                std::hint::spin_loop();
            }
            let late = receivers[round].drain_into(&mut Vec::new(), 4, usize::MAX);
            assert!(
                !drained || late == 0,
                "cached={cached} round {round}: a send succeeded after the close saw empty lanes"
            );
        }
        sender.join().unwrap();
    }
}
