use super::*;
use omq_proto::WorkloadProfile;
use std::sync::Arc;

#[test]
fn dealer_uses_latency_route_only_when_explicitly_requested() {
    let io_pool = crate::context::IoPoolHandle::none();
    let latency = Options::default().workload_profile(WorkloadProfile::Latency);
    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Dealer, &latency, &io_pool),
        SendStrategy::Latency(_)
    ));

    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Dealer, &Options::default(), &io_pool),
        SendStrategy::RoundRobin(_)
    ));
}

#[test]
fn latency_profile_extends_client_pair_and_channel() {
    let io_pool = crate::context::IoPoolHandle::none();
    let latency = Options::default().workload_profile(WorkloadProfile::Latency);

    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Client, &latency, &io_pool),
        SendStrategy::Latency(_)
    ));
    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Client, &Options::default(), &io_pool),
        SendStrategy::RoundRobin(_)
    ));
    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Pair, &latency, &io_pool),
        SendStrategy::Latency(_)
    ));
    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Channel, &latency, &io_pool),
        SendStrategy::Latency(_)
    ));
    assert!(matches!(
        SendStrategy::for_socket_type(SocketType::Pair, &Options::default(), &io_pool),
        SendStrategy::Exclusive(_)
    ));
}

#[test]
fn rep_reply_wraps_and_returns_body() {
    let envelopes = [
        RepEnvelope::new(),
        RepEnvelope::from_iter([Bytes::from_static(b"id")]),
        RepEnvelope::from_iter([Bytes::from_static(b"hop"), Bytes::from_static(b"id")]),
    ];
    let bodies = [
        Message::single(vec![7u8; 256]),
        Message::single("small"),
        Message::multipart(["a", "b"]),
    ];

    for envelope in &envelopes {
        for body in &bodies {
            let reply = rep_reply_with_envelope(envelope, body.clone());
            let expected: Vec<Bytes> = envelope
                .iter()
                .cloned()
                .chain([Bytes::new()])
                .chain(body.iter())
                .collect();
            assert_eq!(reply.iter().collect::<Vec<_>>(), expected);
            assert_eq!(&rep_reply_body(envelope, reply), body);
        }
    }
}

#[test]
fn identity_types_use_transmit_slots_for_latency_profile() {
    let io_pool = crate::context::IoPoolHandle::none();
    let latency = Options::default().workload_profile(WorkloadProfile::Latency);

    for socket_type in [SocketType::Router, SocketType::Server] {
        let latency_strategy = SendStrategy::for_socket_type(socket_type, &latency, &io_pool);
        assert!(matches!(latency_strategy, SendStrategy::Identity(_)));
        assert!(latency_strategy.needs_transmit_slot());

        let throughput_strategy =
            SendStrategy::for_socket_type(socket_type, &Options::default(), &io_pool);
        assert!(matches!(throughput_strategy, SendStrategy::Identity(_)));
        assert!(!throughput_strategy.needs_transmit_slot());
    }
}

fn connected_route(
    kind: SocketType,
    options: &Options,
) -> (SendStrategy, crate::engine::SendPipeConsumer) {
    let io_pool = crate::context::IoPoolHandle::none();
    let mut send = SendStrategy::for_socket_type(kind, options, &io_pool);
    if let SendStrategy::Exclusive(exclusive) = &mut send {
        let (tx, rx) = crate::engine::send_pipe(4);
        let handle = ActorPeerDriverHandle {
            inbox: tokio::sync::mpsc::channel(1).0.into(),
            data_inbox: tokio::sync::mpsc::channel(1).0.into(),
            cancel: tokio_util::sync::CancellationToken::new(),
            routes: crate::engine::driver::DirectRoutes {
                send_pipe: Some(Arc::new(std::sync::Mutex::new(Some(tx)))),
                ..Default::default()
            },
        };
        exclusive.connection_added(1, &handle);
        return (send, rx);
    }

    let rx = send
        .make_connect_pipe(
            1,
            #[cfg(feature = "dart")]
            None,
        )
        .expect("connect-side pipe");
    (send, rx)
}

/// A close lets its peers go once admission stopped and the pipes are empty.
/// A send that found the socket open just before must not add a message after
/// that: it would report success and be dropped.
#[test]
fn no_send_succeeds_after_a_close_found_the_route_drained() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ROUNDS: usize = 20_000;
    let latency = Options::default().workload_profile(WorkloadProfile::Latency);
    for (kind, options) in [
        (SocketType::Push, Options::default().send_hwm(4)),
        (SocketType::Pair, Options::default().send_hwm(4)),
        (SocketType::Dealer, latency.send_hwm(4)),
    ] {
        let routes: Vec<_> = (0..ROUNDS)
            .map(|_| connected_route(kind, &options))
            .collect();
        let submitters: Vec<_> = routes.iter().map(|(send, _)| send.submitter()).collect();
        // Both threads spin on these, so they meet within nanoseconds.
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let sender = std::thread::spawn({
            let (started, finished) = (started.clone(), finished.clone());
            move || {
                for (round, submitter) in submitters.iter().enumerate() {
                    while started.load(Ordering::Acquire) <= round {
                        std::hint::spin_loop();
                    }
                    let _ = submitter.try_send(Message::single("late"));
                    finished.store(round + 1, Ordering::Release);
                }
            }
        });
        for (round, (send, rx)) in routes.iter().enumerate() {
            started.store(round + 1, Ordering::Release);
            // Sweep the close across the send.
            for _ in 0..round % 128 {
                std::hint::spin_loop();
            }
            send.stop_admission();
            let drained = send.is_drained();
            while finished.load(Ordering::Acquire) <= round {
                std::hint::spin_loop();
            }
            assert!(
                !drained || rx.is_empty(),
                "{kind:?} round {round}: a send succeeded after the close saw an empty route"
            );
        }
        sender.join().unwrap();
    }
}
