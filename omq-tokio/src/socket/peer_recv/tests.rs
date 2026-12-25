use super::*;
use crate::socket::recv::{
    BlockingRecvWaker, RecvPipeEnds, RecvTuning, SpscAwareRecv, SpscHandles, recv_pipe,
};
use crate::test_util::{counting_waker, poll_once};
use std::time::{Duration, Instant};

impl Default for RecvLimits {
    fn default() -> Self {
        Self::from(&omq_proto::Options::default())
    }
}

impl PeerRecvRoutes {
    #[expect(clippy::needless_pass_by_value)]
    pub(crate) fn register(
        &mut self,
        bytes: Bytes,
        cancel: CancellationToken,
    ) -> Result<PeerRecvSink> {
        let properties = Arc::new(omq_proto::proto::PeerProperties::default());
        let identity = omq_proto::Identity::new(
            &bytes,
            omq_proto::PeerInfo {
                connection_id: 0,
                peer_address: None,
                peer_identity: None,
                authentication: properties.authentication.clone(),
                peer_properties: properties,
                diagnostics: omq_proto::PeerDiagnostics {
                    endpoint: "inproc://test".into(),
                    local_address: None,
                    remote_address: None,
                },
                zmtp_version: (0, 0),
            },
        );

        self.register_peer(identity, cancel, false)
    }
}

fn receive_pair(limits: RecvLimits, hwm: usize) -> (PeerRecvRoutes, PeerReceiver) {
    let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    PeerRecvRoutes::with_limits(hwm, &handles, limits)
}

/// The newest connection of a peer.
fn state(routes: &PeerRecvRoutes, identity: &str) -> Arc<QueueState> {
    let registration = routes.shared.registration();
    let of_peer = |state: &&Arc<QueueState>| state.identity.as_ref() == identity.as_bytes();

    registration
        .connections()
        .filter(of_peer)
        .last()
        .unwrap()
        .clone()
}

#[test]
fn receive_byte_options_honor_defaults_and_explicit_limits() {
    const MIB: usize = 1024 * 1024;
    for (options, expected) in [
        (omq_proto::Options::default(), 16 * MIB),
        (
            omq_proto::Options::default().max_message_size(128 * MIB),
            128 * MIB,
        ),
        (
            omq_proto::Options::default()
                .max_message_size(128 * MIB)
                .peer_recv_max_bytes(16 * MIB),
            16 * MIB,
        ),
    ] {
        let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
        let (routes, _receiver) = PeerRecvRoutes::new(16, &handles, &options);
        assert_eq!(routes.limits.bytes, expected);
    }
}

#[test]
fn configured_receive_budgets_survive_claims_and_wake_on_release() {
    for options in [
        omq_proto::Options::default().peer_recv_max_bytes(128),
        omq_proto::Options::default().peer_recv_max_messages(2),
    ] {
        receive_budget_survives_claims(&options);
    }
}

fn receive_budget_survives_claims(options: &omq_proto::Options) {
    let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    let (mut routes, mut receiver) = PeerRecvRoutes::new(16, &handles, options);
    let mut a = register(&mut routes, "a");
    let mut b = register(&mut routes, "b");

    put(&mut a, "first");
    put(&mut a, "second");
    put(&mut a, "pending");
    assert!(a.blocked());

    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let lane = receipt.lane().unwrap().clone();
    receiver.unshift(receipt, message).unwrap();
    assert!(a.retry_pending());
    assert!(a.blocked(), "a held message keeps its budget charge");

    let (receipt, _) = receiver.try_recv_with_receipt(Some(&lane)).unwrap();
    assert!(a.retry_pending());
    assert!(a.blocked(), "a claimed message keeps its budget charge");

    put(&mut b, "independent");
    assert!(!b.blocked());
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(0),
        Some(b"b".as_slice())
    );

    let state = state(&routes, "a");
    let signal = &state.budget.space;
    let seen = signal.generation();
    drop(receipt);
    assert_ne!(signal.generation(), seen);
    assert!(a.retry_pending());
    assert!(!a.blocked());

    for expected in ["second", "pending"] {
        assert_eq!(
            receiver.try_recv().unwrap().part_slice(1),
            Some(expected.as_bytes())
        );
    }

    if options.peer_recv_max_bytes == Some(128) {
        assert!(!a.push(Message::single(vec![0; 256])));
    }
}

#[test]
fn receive_message_budget_can_exceed_old_limit() {
    let options = omq_proto::Options::default().peer_recv_max_messages(8200);
    let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    let (mut routes, mut receiver) = PeerRecvRoutes::new(16384, &handles, &options);
    let mut sink = register(&mut routes, "a");

    for _ in 0..8200 {
        put(&mut sink, "queued");
        assert!(!sink.blocked());
    }

    put(&mut sink, "pending");
    assert!(sink.blocked());
    assert!(poll_once(sink.ready()).is_pending());

    // Delivered charges return in batches of at most 64 messages.
    for _ in 0..63 {
        receiver.try_recv().unwrap();
        assert!(poll_once(sink.ready()).is_pending());
    }

    receiver.try_recv().unwrap();
    assert!(poll_once(sink.ready()).is_ready());
    assert!(sink.retry_pending());
    assert!(!sink.blocked());
}

#[test]
fn an_empty_queue_returns_every_deferred_charge() {
    let options = omq_proto::Options::default().peer_recv_max_messages(8);
    let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    let (mut routes, mut receiver) = PeerRecvRoutes::new(16, &handles, &options);
    let mut sink = register(&mut routes, "a");

    for _ in 0..8 {
        put(&mut sink, "queued");
    }

    put(&mut sink, "pending");
    assert!(sink.blocked());

    // A limit of 8 returns charges after every 2 messages.
    receiver.try_recv().unwrap();
    assert!(poll_once(sink.ready()).is_pending());
    receiver.try_recv().unwrap();
    assert!(poll_once(sink.ready()).is_ready());

    for _ in 0..6 {
        receiver.try_recv().unwrap();
    }

    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    let state = state(&routes, "a");
    assert!(
        state
            .budget
            .room(Budget::charge(&Message::single("queued")) * 8)
    );
    assert!(receiver.is_empty());
}

#[test]
fn configured_receive_peer_limit_counts_retired_queues() {
    for limit in [1, 129] {
        let options = omq_proto::Options::default().peer_max_peers(limit);
        let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
        let (mut routes, mut receiver) = PeerRecvRoutes::new(16, &handles, &options);
        let mut peers: Vec<_> = (0..limit)
            .map(|id| {
                routes
                    .register(Bytes::from(id.to_string()), CancellationToken::new())
                    .unwrap()
            })
            .collect();
        assert!(
            routes
                .register(Bytes::from_static(b"new"), CancellationToken::new())
                .is_err()
        );

        for peer in &mut peers {
            put(peer, "retained");
        }

        drop(peers);
        assert!(
            routes
                .register(Bytes::from_static(b"new"), CancellationToken::new())
                .is_err()
        );

        for _ in 0..limit {
            receiver.try_recv().unwrap();
        }

        assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
        let _replacement = register(&mut routes, "new");
    }
}

/// A PEER receive side with the wiring of a real socket, for `limit` peers.
fn socket_receive(limit: usize) -> (PeerRecvRoutes, Arc<ReceiveCell<PeerReceiver>>) {
    let options = omq_proto::Options::default().peer_max_peers(limit);
    let mut handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    let routes = handles.init_peer_recv(16, &options);
    let receiver = handles.peer_recv.clone().unwrap();

    (routes, receiver)
}

fn has_room(routes: &mut PeerRecvRoutes, identity: &'static str) -> bool {
    routes
        .register(
            Bytes::from_static(identity.as_bytes()),
            CancellationToken::new(),
        )
        .is_ok()
}

#[test]
fn departed_peers_keep_their_places_only_while_they_have_messages() {
    let (mut routes, receiver) = socket_receive(3);

    // Nothing sent, nothing received.
    for _ in 0..8 {
        drop(register(&mut routes, "silent"));
    }

    for identity in ["a", "b", "c"] {
        put(&mut register(&mut routes, identity), "last");
    }
    assert!(!has_room(&mut routes, "late"));

    // One receive empties one queue, and no receive has seen it empty yet.
    receiver.lock().try_recv().unwrap();
    assert!(has_room(&mut routes, "late"));
    let mut live = register(&mut routes, "live");
    assert!(!has_room(&mut routes, "late"));

    put(&mut live, "last");
    let mut receiver = receiver.lock();
    let mut senders: Vec<_> = (0..3)
        .map(|_| receiver.try_recv().unwrap().part_bytes(0).unwrap())
        .collect();
    senders.sort();
    assert_eq!(senders, ["b", "c", "live"]);
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
}

/// The application has the message, so nothing waits in the peer's queue.
#[test]
fn a_claimed_message_does_not_keep_the_place_of_its_departed_peer() {
    for claim_first in [true, false] {
        let (mut routes, receiver) = socket_receive(1);
        let mut sink = Some(register(&mut routes, "a"));
        put(sink.as_mut().unwrap(), "claimed");
        if !claim_first {
            drop(sink.take());
            assert!(!has_room(&mut routes, "late"));
        }

        let (receipt, _) = receiver.lock().try_recv_with_receipt(None).unwrap();
        drop(sink);
        assert!(has_room(&mut routes, "late"));
        drop(receipt);
        assert!(has_room(&mut routes, "late"));
    }
}

/// Peers leave right after their last message, while others register and the
/// application receives. Freeing a place must never drop that message.
#[test]
fn a_place_freed_beside_departing_peers_loses_no_message() {
    const PEERS: usize = 600;
    let (mut routes, receiver) = socket_receive(4);
    let (departing, sinks) = std::sync::mpsc::channel::<(usize, PeerRecvSink)>();

    let sender = std::thread::spawn(move || {
        for (peer, mut sink) in sinks {
            for _ in 0..peer % 3 {
                put(&mut sink, "message");
            }
        }
    });
    let reader = std::thread::spawn(move || {
        let mut left: usize = (0..PEERS).map(|peer| peer % 3).sum();
        while left > 0 {
            // Yield only after the lock is free, for a registration waits for it.
            let message = receiver.lock().try_recv();
            match message {
                Ok(_) => left -= 1,
                Err(_) => std::thread::yield_now(),
            }
        }
    });

    // A lost message would keep the reader waiting.
    let deadline = Instant::now() + Duration::from_secs(60);
    for peer in 0..PEERS {
        let sink = loop {
            let identity = Bytes::from(peer.to_string());
            if let Ok(sink) = routes.register(identity, CancellationToken::new()) {
                break sink;
            }
            assert!(Instant::now() < deadline, "no place for peer {peer}");
            std::thread::yield_now();
        };
        departing.send((peer, sink)).unwrap();
    }

    drop(departing);
    sender.join().unwrap();
    while !reader.is_finished() {
        assert!(Instant::now() < deadline, "lost a message");
        std::thread::yield_now();
    }
    reader.join().unwrap();
}

fn ordinary_receive(
    hwm: usize,
) -> (
    PeerRecvRoutes,
    SpscAwareRecv,
    Arc<crate::socket::recv::SharedRecvPipe>,
) {
    let blocking = BlockingRecvWaker::new();
    let mut handles = SpscHandles::new(blocking.clone(), false);
    let routes = handles.init_peer_recv(hwm, &omq_proto::Options::default());
    let (pipe, consumer, notify, space) = recv_pipe(hwm, blocking);
    let ends = RecvPipeEnds {
        consumer,
        notify,
        space,
        notes: pipe.notes(),
    };
    let receiver = SpscAwareRecv::new(ends, handles, RecvTuning::default());

    (routes, receiver, pipe)
}

fn register(routes: &mut PeerRecvRoutes, identity: &'static str) -> PeerRecvSink {
    routes
        .register(
            Bytes::from_static(identity.as_bytes()),
            CancellationToken::new(),
        )
        .unwrap()
}

fn put(sink: &mut PeerRecvSink, value: &'static str) {
    assert!(sink.push(Message::single(value)));
    sink.flush();
}

#[test]
fn pushed_messages_reach_the_receiver_at_flush() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut sink = register(&mut routes, "a");
    assert!(sink.push(Message::single("first")));
    assert!(sink.push(Message::single("second")));
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));

    sink.flush();
    for expected in ["first", "second"] {
        assert_eq!(
            receiver.try_recv().unwrap().part_slice(1),
            Some(expected.as_bytes())
        );
    }
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
}

#[test]
fn held_message_and_live_receipt_exclude_source_from_ordinary_receives() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut a = register(&mut routes, "a");
    let mut b = register(&mut routes, "b");
    put(&mut a, "first");
    put(&mut a, "second");

    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    assert_eq!(receipt.identity(), Some(b"a".as_slice()));
    let source = receipt.lane().unwrap().clone();
    receiver.unshift(receipt, message).unwrap();

    put(&mut b, "healthy");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"healthy".as_slice())
    );
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));

    for _ in 0..3 {
        let (receipt, message) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
        assert_eq!(message.part_slice(0), Some(b"first".as_slice()));
        assert!(matches!(
            receiver.try_recv_with_receipt(Some(&source)),
            Err(Error::WouldBlock)
        ));
        assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
        receiver.unshift(receipt, message).unwrap();
    }

    let (receipt, _) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
    drop(receipt);
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"second".as_slice())
    );
}

#[test]
fn unshift_transfers_charge_without_readmitting_or_overtaking() {
    let (mut routes, mut receiver) = receive_pair(
        RecvLimits {
            messages: 1,
            bytes: 256,
            ..RecvLimits::default()
        },
        16,
    );

    let mut sink = register(&mut routes, "a");
    put(&mut sink, "one");

    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    assert!(sink.push(Message::single("two")));
    assert!(sink.blocked());

    receiver.unshift(receipt, message).unwrap();
    assert!(sink.retry_pending());
    assert!(sink.blocked());

    let (receipt, message) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
    assert_eq!(message.part_slice(0), Some(b"one".as_slice()));
    assert!(sink.retry_pending());
    assert!(sink.blocked());

    drop(receipt);
    assert!(sink.retry_pending());
    assert!(!sink.blocked());
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"two".as_slice())
    );
}

#[test]
fn ordinary_drain_preserves_batched_producer_space_wakes() {
    use std::future::Future;

    for capacity in [16, 256] {
        let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), capacity);
        let mut sink = register(&mut routes, "a");

        for _ in 0..=capacity {
            put(&mut sink, "queued");
        }

        assert!(sink.blocked());
        let (counter, waker) = counting_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut ready = Box::pin(sink.ready());
        assert!(ready.as_mut().poll(&mut cx).is_pending());

        let mut consumed = 0;
        while counter.count() == 0 {
            assert!(ready.as_mut().poll(&mut cx).is_pending());
            let message = receiver.try_recv().unwrap();
            assert_eq!(message.part_slice(1), Some(b"queued".as_slice()));
            consumed += 1;
        }

        assert_eq!(consumed, capacity / 2);
        assert_eq!(counter.count(), 1);
        assert!(ready.as_mut().poll(&mut cx).is_ready());
        drop(ready);
        assert!(sink.retry_pending());
        assert!(!sink.blocked());
    }
}

#[test]
fn receipt_claim_publishes_consumed_slot_to_blocked_producer() {
    use std::future::Future;

    for capacity in [16, 256] {
        let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), capacity);
        let mut sink = register(&mut routes, "a");

        for _ in 0..=capacity {
            put(&mut sink, "queued");
        }

        assert!(sink.blocked());
        let (counter, waker) = counting_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut ready = Box::pin(sink.ready());
        assert!(ready.as_mut().poll(&mut cx).is_pending());

        // The claim pauses the source lane, which publishes its consumed slot.
        let (receipt, body) = receiver.try_recv_with_receipt(None).unwrap();
        assert_eq!(body.part_slice(0), Some(b"queued".as_slice()));
        assert_eq!(counter.count(), 1);
        assert!(ready.as_mut().poll(&mut cx).is_ready());

        drop(ready);
        assert!(sink.retry_pending());
        assert!(!sink.blocked());
        drop((receipt, body));
    }
}

#[test]
fn paused_source_retains_one_large_frame_without_blocking_other_sources() {
    use std::future::Future;

    let mut message = Message::from_slice(&vec![7; 8 * 1024 * 1024]);
    message.bound_storage();
    let charge = message.retained_size().unwrap();

    let (mut routes, mut receiver) = receive_pair(
        RecvLimits {
            bytes: 2 * charge,
            ..RecvLimits::default()
        },
        16,
    );
    let mut a = register(&mut routes, "a");
    let mut b = register(&mut routes, "b");
    let budget = state(&routes, "a").budget.clone();

    assert!(a.push(message.clone()));
    a.flush();
    let (receipt, held) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    receiver.unshift(receipt, held).unwrap();

    assert!(a.push(message.clone()));
    a.flush();
    assert!(!a.blocked());
    assert!(a.push(message.clone()));
    assert!(a.blocked());

    let (counter, waker) = counting_waker();
    let mut ready = Box::pin(a.ready());
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(ready.as_mut().poll(&mut cx).is_pending());

    for _ in 0..3 {
        let (receipt, held) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
        receiver.unshift(receipt, held).unwrap();

        assert!(b.push(message.clone()));
        b.flush();
        assert!(!b.blocked());

        let (receipt, body) = receiver.try_recv_with_receipt(None).unwrap();
        assert_eq!(receipt.identity(), Some(b"b".as_slice()));
        assert_eq!(body.part_slice(0).unwrap().len(), 8 * 1024 * 1024);
        drop((receipt, body));
        assert_eq!(counter.count(), 0);
    }

    let (receipt, held) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
    drop((receipt, held));
    assert!(counter.count() > 0);
    assert!(ready.as_mut().poll(&mut cx).is_ready());

    drop(ready);
    assert!(a.retry_pending());
    assert!(!a.blocked());

    while receiver.try_recv().is_ok() {}
    assert!(receiver.is_empty());
    assert!(budget.room(2 * charge));
}

#[test]
fn stale_unshift_returns_body_and_does_not_pause_replacement() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut old = register(&mut routes, "a");
    put(&mut old, "old");

    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    let mut new = register(&mut routes, "a");
    drop(old);

    let error = receiver.unshift(receipt, message).unwrap_err();
    assert!(matches!(error.error, Error::Closed));
    assert_eq!(error.message.part_slice(0), Some(b"old".as_slice()));
    assert!(matches!(
        receiver.try_recv_with_receipt(Some(&source)),
        Err(Error::Closed)
    ));

    put(&mut new, "new");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"new".as_slice())
    );
}

/// Receive "one", give it back, and end its connection, by a disconnect or by
/// a new connection. "two" is unread behind it.
fn give_back_and_end(
    routes: &mut PeerRecvRoutes,
    receiver: &mut PeerReceiver,
    replace: bool,
) -> (ReceiveLane, Option<PeerRecvSink>) {
    let mut sink = register(routes, "a");
    put(&mut sink, "one");
    put(&mut sink, "two");
    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    receiver.unshift(receipt, message).unwrap();
    let next = replace.then(|| register(routes, "a"));
    drop(sink);

    (source, next)
}

#[test]
fn a_message_given_back_comes_first_once_its_connection_ended() {
    for replace in [false, true] {
        for receive in RECEIVES {
            let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
            let mut other = register(&mut routes, "b");
            let (source, next) = give_back_and_end(&mut routes, &mut receiver, replace);
            put(&mut other, "other");

            assert_eq!(receive(&mut receiver).unwrap().1, "one");
            let rest = std::iter::from_fn(|| receive(&mut receiver).ok());
            let mut rest: Vec<_> = rest.map(|(_, body)| body).collect();
            rest.sort();
            assert_eq!(rest, ["other", "two"]);

            assert!(receiver.is_empty());
            assert!(receiver.paused.is_empty());
            assert!(matches!(
                receiver.try_recv_with_receipt(Some(&source)),
                Err(Error::Closed)
            ));
            drop(next);
        }
    }
}

#[test]
fn a_bulk_receive_starts_with_the_messages_given_back() {
    for replace in [false, true] {
        for (limit, expected) in [(0, &[][..]), (1, &["one"]), (8, &["one", "two"])] {
            let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
            let _ended = give_back_and_end(&mut routes, &mut receiver, replace);

            let mut messages = Vec::new();
            receiver.try_recv_many_into(limit, &mut messages).unwrap();
            let bodies = messages
                .iter()
                .map(|message| message.part_bytes(1).unwrap());
            assert_eq!(bodies.collect::<Vec<_>>(), expected);
        }
    }
}

/// Its connection is gone, so a receipt for such a message cannot give it back
/// once more, and holds back nothing.
#[test]
fn a_message_given_back_is_received_with_a_receipt_only_once() {
    let (mut routes, receiver) = socket_receive(1);
    give_back_and_end(&mut routes, &mut receiver.lock(), false);
    assert!(!has_room(&mut routes, "late"));

    let (receipt, message) = receiver.lock().try_recv_with_receipt(None).unwrap();
    assert_eq!(message, Message::single("one"));
    assert_eq!(
        receiver.lock().try_recv().unwrap().part_slice(1),
        Some(b"two".as_slice())
    );
    assert!(has_room(&mut routes, "late"));

    let error = receiver.lock().unshift(receipt, message).unwrap_err();
    assert!(matches!(error.error, Error::Closed));
    assert_eq!(error.message, Message::single("one"));
}

/// The receipt is still there when the connection ends, so its owner keeps the
/// message.
#[test]
fn a_live_receipt_keeps_its_message_when_the_connection_ends() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut sink = register(&mut routes, "a");
    put(&mut sink, "one");
    put(&mut sink, "two");
    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    drop(sink);

    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"two".as_slice())
    );
    let error = receiver.unshift(receipt, message).unwrap_err();
    assert!(matches!(error.error, Error::Closed));
    assert_eq!(error.message, Message::single("one"));
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
}

/// While it is held, no ordinary receive sees the message. The disconnect has
/// to wake one for each.
#[tokio::test]
async fn messages_given_back_wake_receives_when_their_connections_end() {
    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut sinks = ["a", "b"].map(|peer| register(&mut routes, peer));
    for sink in &mut sinks {
        put(sink, "held");
        let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
        receiver.unshift(receipt, message).unwrap();
    }

    let (first, second) = (receiver.recv(), receiver.recv());
    let mut both = std::pin::pin!(futures::future::join(first, second));
    assert!(poll_once(both.as_mut()).is_pending());
    drop(sinks);
    let deadline = Duration::from_secs(5);
    let (first, second) = tokio::time::timeout(deadline, both).await.unwrap();
    let mut senders = [first, second].map(|message| message.unwrap().part_bytes(0).unwrap());
    senders.sort();
    assert_eq!(senders, ["a", "b"]);
}

#[test]
fn foreign_and_oversized_returns_preserve_ownership_and_release_claim() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let (_foreign_routes, mut foreign) = receive_pair(RecvLimits::default(), 16);
    let mut sink = register(&mut routes, "a");
    put(&mut sink, "one");
    put(&mut sink, "two");

    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    assert!(matches!(
        foreign.try_recv_with_receipt(Some(&source)),
        Err(Error::Protocol(_))
    ));

    let error = foreign.unshift(receipt, message).unwrap_err();
    assert_eq!(error.message.part_slice(0), Some(b"one".as_slice()));

    let (receipt, _) = receiver.try_recv_with_receipt(None).unwrap();
    let large = Message::from_slice(&[7; 1024]);
    let error = receiver.unshift(receipt, large).unwrap_err();
    assert!(matches!(error.error, Error::Protocol(_)));
    assert_eq!(error.message.part_slice(0), Some([7; 1024].as_slice()));

    put(&mut sink, "three");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"three".as_slice())
    );
}

#[test]
fn targeted_wait_ignores_other_sources_and_wakes_on_its_source() {
    use std::future::Future;
    use std::task::{Context, Poll};

    let (mut routes, receiver) = receive_pair(RecvLimits::default(), 16);
    let receiver = ReceiveCell::new(receiver, Weak::new());
    let mut a = register(&mut routes, "a");
    let mut b = register(&mut routes, "b");

    put(&mut a, "first");
    let (receipt, _) = receiver.lock().try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    drop(receipt);

    let (counter, waker) = counting_waker();
    let mut waiting = std::pin::pin!(PeerReceiver::recv_with_receipt(&receiver, Some(&source)));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    for _ in 0..4 {
        put(&mut b, "unrelated");
    }

    assert_eq!(counter.count(), 0);
    put(&mut a, "second");
    assert!(counter.count() > 0);

    let Poll::Ready(Ok((receipt, body))) = waiting.as_mut().poll(&mut Context::from_waker(&waker))
    else {
        panic!("target not ready")
    };

    assert_eq!(body.part_slice(0), Some(b"second".as_slice()));
    drop(receipt);
}

#[test]
fn targeted_wait_ends_on_disconnect_or_socket_close() {
    use std::future::Future;
    use std::task::{Context, Poll};

    for close_socket in [false, true] {
        let (mut routes, receiver) = receive_pair(RecvLimits::default(), 16);
        let receiver = ReceiveCell::new(receiver, Weak::new());
        let mut a = register(&mut routes, "a");

        put(&mut a, "first");
        let (receipt, _) = receiver.lock().try_recv_with_receipt(None).unwrap();
        let source = receipt.lane().unwrap().clone();
        drop(receipt);

        let (counter, waker) = counting_waker();
        let mut waiting = std::pin::pin!(PeerReceiver::recv_with_receipt(&receiver, Some(&source)));
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        if close_socket {
            routes.close_receive();
        } else {
            drop(a);
        }

        assert!(counter.count() > 0);
        assert!(matches!(
            waiting.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(Err(Error::Closed))
        ));
    }
}

#[test]
fn held_only_queue_does_not_reschedule_fair_waiters_in_a_loop() {
    use std::future::Future;
    use std::task::Context;

    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut a = register(&mut routes, "a");

    put(&mut a, "held");
    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    receiver.unshift(receipt, message).unwrap();

    let (counter, waker) = counting_waker();
    let mut waiting = std::pin::pin!(receiver.recv());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let seen = counter.count();
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(counter.count(), seen);

    let (receipt, _) = receiver.try_recv_with_receipt(Some(&source)).unwrap();
    drop(receipt);
    put(&mut a, "resumed");
    assert!(counter.count() > seen);
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
}

/// Each of several waiting receives checks for messages when it is woken, and a
/// held receipt leaves it nothing. It must not pass the wake on for ever.
#[tokio::test]
async fn waiting_receipt_receives_sleep_while_a_receipt_is_held() {
    use std::sync::atomic::AtomicUsize;

    let (mut routes, receiver) = socket_receive(4);
    let mut a = register(&mut routes, "a");
    put(&mut a, "held");
    let (receipt, _) = receiver.lock().try_recv_with_receipt(None).unwrap();

    let polls = Arc::new(AtomicUsize::new(0));
    let waiting: Vec<_> = (0..2)
        .map(|_| {
            let (receiver, polls) = (receiver.clone(), polls.clone());
            tokio::spawn(async move {
                let mut receive = std::pin::pin!(PeerReceiver::recv_with_receipt(&receiver, None));
                std::future::poll_fn(|context| {
                    // Without a limit, the loop would never give the test a turn.
                    let polls = polls.fetch_add(1, Ordering::Relaxed);
                    assert!(polls < 1000, "the receives wake each other for ever");
                    receive.as_mut().poll(context)
                })
                .await
                .map(|(_receipt, message)| message)
            })
        })
        .collect();
    tokio::task::yield_now().await;

    // A cancelled wait hands its wake on.
    let mut cancelled = Box::pin(PeerReceiver::recv_with_receipt(&receiver, None));
    assert!(poll_once(cancelled.as_mut()).is_pending());
    drop(cancelled);

    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let polls = polls.load(Ordering::Relaxed);
    assert!(polls <= 6, "{polls} polls of two waiting receives");

    drop(receipt);
    put(&mut a, "1");
    put(&mut a, "2");
    for receive in waiting {
        let message = tokio::time::timeout(Duration::from_secs(10), receive);
        message.await.unwrap().unwrap().unwrap();
    }
}

#[test]
fn canceled_waiter_hands_off_batch_without_consuming() {
    use std::future::Future;
    use std::task::{Context, Poll};

    for cancel_first in [true, false] {
        let (mut routes, receiver, _pipe) = ordinary_receive(16);
        let mut sink = register(&mut routes, "a");
        let (counts, wakers): (Vec<_>, Vec<_>) = (0..3).map(|_| counting_waker()).unzip();
        let mut waiting = std::array::from_fn::<_, 3, _>(|_| Some(Box::pin(receiver.recv())));

        for (future, waker) in waiting.iter_mut().zip(&wakers) {
            assert!(
                future
                    .as_mut()
                    .unwrap()
                    .as_mut()
                    .poll(&mut Context::from_waker(waker))
                    .is_pending()
            );
        }

        for value in ["first", "second", "third"] {
            assert!(sink.push(Message::single(value)));
        }

        sink.flush();
        let mut messages = Vec::new();

        if cancel_first {
            drop(waiting[0].take());
        } else {
            let Poll::Ready(Ok(message)) = waiting[0]
                .as_mut()
                .unwrap()
                .as_mut()
                .poll(&mut Context::from_waker(&wakers[0]))
            else {
                panic!("first receive not ready");
            };

            messages.push(message);
            drop(waiting[1].take());
        }

        for index in if cancel_first { 1..3 } else { 2..3 } {
            assert!(
                counts[index].count() > 0,
                "receiver {index} stranded after cancellation"
            );

            let Poll::Ready(Ok(message)) = waiting[index]
                .as_mut()
                .unwrap()
                .as_mut()
                .poll(&mut Context::from_waker(&wakers[index]))
            else {
                panic!("receive not ready");
            };

            messages.push(message);
        }

        messages.push(receiver.try_recv().unwrap());
        for (message, expected) in messages.iter().zip(["first", "second", "third"]) {
            assert_eq!(message.part_slice(1), Some(expected.as_bytes()));
        }

        assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    }
}

#[test]
fn repeated_receives_coalesce_handoffs_to_a_parked_waiter() {
    use std::future::Future;
    use std::task::Context;

    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut sink = register(&mut routes, "a");
    let (counter, waker) = counting_waker();
    let mut waiting = std::pin::pin!(receiver.recv());
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    for _ in 0..16 {
        assert!(sink.push(Message::single("value")));
    }

    sink.flush();
    receiver.try_recv().unwrap();
    let counts = counter.count();

    for _ in 0..14 {
        receiver.try_recv().unwrap();
    }

    assert_eq!(counter.count(), counts);
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
}

#[test]
fn one_batch_wakes_two_parked_socket_receivers() {
    use std::future::Future;
    use std::task::Context;

    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut sink = register(&mut routes, "a");
    let (counts, wakers): (Vec<_>, Vec<_>) = (0..2).map(|_| counting_waker()).unzip();

    let mut first = std::pin::pin!(receiver.recv());
    let mut second = std::pin::pin!(receiver.recv());
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&wakers[0]))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&wakers[1]))
            .is_pending()
    );

    assert!(sink.push(Message::single("first")));
    assert!(sink.push(Message::single("second")));
    sink.flush();

    assert!(counts[0].count() > 0);
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&wakers[0]))
            .is_ready()
    );

    assert!(counts[1].count() > 0, "second parked receiver needs a wake");
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&wakers[1]))
            .is_ready()
    );
}

#[test]
#[ignore = "local sparse-peer receive profiling"]
fn profile_sparse_peer_receive() {
    let idle: usize =
        std::env::var("OMQ_PEER_PROFILE_IDLE").map_or(1024, |value| value.parse().unwrap());
    let messages: usize =
        std::env::var("OMQ_PEER_PROFILE_MESSAGES").map_or(200_000, |value| value.parse().unwrap());
    let config = RecvLimits {
        peers: idle + 1,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 16);
    let quiet: Vec<_> = (0..idle)
        .map(|id| {
            routes
                .register(Bytes::from(id.to_string()), CancellationToken::new())
                .unwrap()
        })
        .collect();
    let mut active = register(&mut routes, "active");
    let start = std::time::Instant::now();

    for _ in 0..messages {
        put(&mut active, "payload");
        let message = receiver.try_recv().unwrap();
        assert_eq!(message.part_slice(1), Some(b"payload".as_slice()));
        std::hint::black_box(message);
    }

    println!(
        "idle={idle} messages={messages} msg_s={:.0}",
        messages as f64 / start.elapsed().as_secs_f64()
    );
    drop(quiet);
}

#[test]
fn removing_peer_at_wraparound_does_not_skip_ready_peer() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let a = register(&mut routes, "a");
    let mut b = register(&mut routes, "b");
    let mut c = register(&mut routes, "c");
    put(&mut c, "first");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(0),
        Some(b"c".as_slice())
    );
    drop(a);
    put(&mut b, "ready");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(0),
        Some(b"b".as_slice())
    );
}

#[test]
fn handover_keeps_unread_messages_and_their_place() {
    let config = RecvLimits {
        peers: 1,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 16);

    let mut old = register(&mut routes, "a");
    put(&mut old, "old");
    // The peer has its place already.
    let mut next = register(&mut routes, "a");
    drop(old);
    put(&mut next, "next");
    drop(next);
    assert!(!has_room(&mut routes, "b"));

    for body in ["old", "next"] {
        let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
        assert_eq!(receipt.identity(), Some(b"a".as_slice()));
        assert_eq!(message.part_slice(0), Some(body.as_bytes()));
    }
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    assert!(has_room(&mut routes, "b"));
}

#[tokio::test]
async fn drains_full_queue_and_wakes_without_a_timer() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut sink = register(&mut routes, "a");

    for _ in 0..17 {
        put(&mut sink, "value");
    }

    assert!(sink.blocked());
    assert!(poll_once(sink.ready()).is_pending());

    let mut consumed = 0;
    while poll_once(sink.ready()).is_pending() {
        receiver.try_recv().unwrap();
        consumed += 1;
    }

    assert_eq!(consumed, 8);
    assert!(sink.retry_pending());
    let mut out = Vec::with_capacity(16);
    assert_eq!(
        receiver.try_recv_many_into(1024, &mut out).unwrap(),
        17 - consumed
    );
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    put(&mut sink, "after idle");
    assert!(receiver.try_recv().is_ok());
}

#[test]
fn full_producer_waits_for_half_ring_credits() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 256);
    let mut sink = register(&mut routes, "a");

    for _ in 0..257 {
        put(&mut sink, "value");
    }

    assert!(sink.blocked());
    for _ in 0..128 {
        assert!(poll_once(sink.ready()).is_pending());
        receiver.try_recv().unwrap();
    }

    assert!(poll_once(sink.ready()).is_ready());
    assert!(sink.retry_pending());
    assert!(!sink.blocked());
}

#[test]
fn idle_peers_do_not_interfere_with_hot_quiet_fairness_or_fifo() {
    let config = RecvLimits {
        peers: 1026,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 256);
    let _idle: Vec<_> = (0..1024)
        .map(|id| {
            routes
                .register(Bytes::from(id.to_string()), CancellationToken::new())
                .unwrap()
        })
        .collect();
    let mut hot = register(&mut routes, "hot");
    let mut quiet = register(&mut routes, "quiet");

    for sequence in 0u32..256 {
        assert!(hot.push(Message::single(Bytes::copy_from_slice(
            &sequence.to_le_bytes()
        ))));
    }

    hot.flush();
    for sequence in 0u32..256 {
        put(&mut quiet, "quiet");
        let pair = [receiver.try_recv().unwrap(), receiver.try_recv().unwrap()];
        assert_eq!(
            pair.iter()
                .filter(|message| message.part_slice(0) == Some(b"quiet".as_slice()))
                .count(),
            1
        );
        let message = pair
            .iter()
            .find(|message| message.part_slice(0) == Some(b"hot".as_slice()))
            .unwrap();
        assert_eq!(
            message.part_slice(1),
            Some(sequence.to_le_bytes().as_slice())
        );
    }

    assert!(receiver.is_empty());
}

#[test]
fn a_refused_peer_preserves_the_current_connection() {
    let config = RecvLimits {
        peers: 1,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 16);
    let mut current = register(&mut routes, "a");
    let state = state(&routes, "a");
    assert!(!has_room(&mut routes, "b"));
    assert!(state.live());
    assert!(!state.cancel.is_cancelled());
    put(&mut current, "still current");
    assert_eq!(
        receiver.try_recv().unwrap().part_slice(1),
        Some(b"still current".as_slice())
    );
}

#[test]
fn idle_disconnect_wakes_receiver_and_releases_registration_slot() {
    let config = RecvLimits {
        peers: 1,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 16);
    let idle = register(&mut routes, "a");
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));

    let data = receiver.shared.data.clone();
    let mut notified = std::pin::pin!(data.ready());
    assert!(poll_once(notified.as_mut()).is_pending());

    drop(idle);
    assert!(poll_once(notified.as_mut()).is_ready());
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    let _replacement = register(&mut routes, "a");
}

#[test]
fn a_connection_that_races_the_drop_of_the_receiver_may_only_send() {
    for _ in 0..128 {
        let (mut routes, receiver) = receive_pair(RecvLimits::default(), 16);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let other = barrier.clone();
        let cancel = CancellationToken::new();
        let observer = cancel.clone();
        let register = std::thread::spawn(move || {
            other.wait();
            let sink = routes.register(Bytes::from_static(b"a"), cancel);
            // Keep both alive until after the assertion; route drop itself cancels.
            (routes, sink)
        });
        barrier.wait();
        drop(receiver);
        let (_routes, sink) = register.join().unwrap();

        if let Ok(mut sink) = sink {
            assert!(!observer.is_cancelled(), "it may still send");
            assert!(!sink.push(Message::single("closed")));
        }
    }
}

#[test]
fn ordinary_bulk_after_first_preserves_budget_and_releases_partial_credits() {
    use crate::socket::recv::{
        BlockingRecvWaker, RecvPipeEnds, RecvTuning, SpscAwareRecv, SpscHandles, recv_pipe,
    };

    for (max, size, expected) in [(1, 8, 1), (1024, 8, 256), (1024, 70_000, 2)] {
        let blocking = BlockingRecvWaker::new();
        let mut handles = SpscHandles::new(blocking.clone(), false);
        // Exercise ring credits without reaching the separate byte budget.
        let options = omq_proto::Options::default().peer_recv_max_bytes(64 * 1024 * 1024);
        let mut routes = handles.init_peer_recv(512, &options);
        let (pipe, consumer, notify, space) = recv_pipe(512, blocking);
        let ends = RecvPipeEnds {
            consumer,
            notify,
            space,
            notes: pipe.notes(),
        };
        let receiver = SpscAwareRecv::new(ends, handles, RecvTuning::default());
        let mut sink = register(&mut routes, "a");
        let payload = Bytes::from(vec![0x55; size]);

        for _ in 0..513 {
            assert!(sink.push(Message::single(payload.clone())));
        }

        sink.flush();
        assert!(poll_once(sink.ready()).is_pending());
        let mut out = vec![receiver.try_recv().unwrap()];
        receiver.try_recv_many_after_first(max, &mut out).unwrap();
        assert_eq!(out.len(), expected);
        assert!(poll_once(sink.ready()).is_ready());
        assert!(sink.retry_pending());
        assert!(!sink.blocked());
    }
}

#[test]
fn a_replaced_backlog_arrives_whole_and_before_new_messages() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 512);
    let mut old = register(&mut routes, "a");
    for _ in 0..512 {
        assert!(old.push(Message::single("old")));
    }
    old.flush();
    let mut next = register(&mut routes, "a");
    drop(old);
    put(&mut next, "next");

    let mut messages = Vec::new();
    while receiver.try_recv_many_into(1024, &mut messages).is_ok() {
        assert!(next.retry_pending());
    }

    let new = |message: &Message| message.part_slice(1) == Some(b"next".as_slice());
    assert_eq!(messages.len(), 513);
    assert_eq!(messages.iter().position(new), Some(512));
}

#[test]
fn credit_boundary_and_partial_bulk_return_wake_the_registered_producer() {
    use std::future::Future;
    use std::task::Context;

    for bulk in [false, true] {
        let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 256);
        let mut sink = register(&mut routes, "a");

        for _ in 0..257 {
            put(&mut sink, "value");
        }

        let (counter, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);

        {
            let mut ready = std::pin::pin!(sink.ready());
            assert!(ready.as_mut().poll(&mut cx).is_pending());

            if bulk {
                let mut out = Vec::new();
                assert_eq!(receiver.try_recv_many_into(1, &mut out).unwrap(), 1);
            } else {
                for _ in 0..128 {
                    assert_eq!(counter.count(), 0);
                    receiver.try_recv().unwrap();
                }
            }

            assert!(counter.count() > 0);
            assert!(ready.as_mut().poll(&mut cx).is_ready());
        }

        assert!(sink.retry_pending());
        assert!(!sink.blocked());
    }
}

#[test]
fn per_source_count_and_byte_bounds_leave_other_sources_usable() {
    for (messages, bytes) in [
        (2, 1024),
        (
            100,
            8 + 2 * std::mem::size_of::<omq_proto::message::Payload>(),
        ),
    ] {
        let config = RecvLimits {
            messages,
            bytes,
            ..RecvLimits::default()
        };
        let (mut routes, mut receiver) = receive_pair(config, 16);
        let mut a = register(&mut routes, "a");
        let mut b = register(&mut routes, "b");

        put(&mut a, "1234");
        put(&mut a, "5678");
        put(&mut a, "next");
        assert!(a.blocked());

        let (held, _) = receiver.try_recv_with_receipt(None).unwrap();
        put(&mut b, "healthy");
        assert!(!b.blocked());

        let (receipt, body) = receiver.try_recv_with_receipt(None).unwrap();
        assert_eq!(receipt.identity(), Some(b"b".as_slice()));
        assert_eq!(body.part_slice(0), Some(b"healthy".as_slice()));
        drop(receipt);

        assert!(a.retry_pending());
        assert!(a.blocked());

        drop(held);
        assert!(a.retry_pending());
        assert!(!a.blocked());
    }
}

#[test]
fn empty_frames_cannot_bypass_receive_byte_budget() {
    let config = RecvLimits {
        bytes: 256,
        ..RecvLimits::default()
    };
    let (mut routes, mut receiver) = receive_pair(config, 16);
    let mut sink = register(&mut routes, "a");

    assert!(sink.push(Message::multipart(["", "", ""])));
    sink.flush();
    assert!(sink.push(Message::multipart(["", ""])));
    assert!(sink.blocked());

    receiver.try_recv().unwrap();
    assert!(sink.retry_pending());
    assert!(!sink.blocked());

    assert!(!sink.push(Message::multipart(["", "", "", "", ""])));
}

#[test]
fn dropping_receiver_ends_input_but_not_output_and_releases_budgets() {
    let (mut routes, receiver) = receive_pair(RecvLimits::default(), 16);
    let mut busy = register(&mut routes, "busy");
    let mut idle = register(&mut routes, "idle");
    let busy_state = state(&routes, "busy");
    let idle_state = state(&routes, "idle");

    for _ in 0..17 {
        put(&mut busy, "busy");
    }

    let budget = busy_state.budget.clone();
    drop(receiver);
    assert!(budget.room(omq_proto::options::DEFAULT_PEER_MAX_BYTES));
    assert!(!busy.retry_pending());
    assert!(!idle.push(Message::single("idle")));
    assert!(!busy_state.cancel.is_cancelled());
    assert!(!idle_state.cancel.is_cancelled());
    drop((busy, idle));
    assert!(budget.room(omq_proto::options::DEFAULT_PEER_MAX_BYTES));
}

#[tokio::test]
async fn socket_shutdown_wakes_idle_receiver_and_disconnect_keeps_queued_messages() {
    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut sink = register(&mut routes, "a");
    put(&mut sink, "last");
    drop(sink);
    assert_eq!(
        receiver.recv().await.unwrap().part_slice(1),
        Some(b"last".as_slice())
    );
    assert!(poll_once(receiver.recv()).is_pending());
    drop(routes);
    assert!(matches!(receiver.recv().await, Err(Error::Closed)));
}

#[tokio::test]
async fn closing_receive_wakes_receiver_without_canceling_outbound_linger() {
    let (mut routes, receiver, _pipe) = ordinary_receive(16);
    let mut sink = register(&mut routes, "a");
    let state = state(&routes, "a");

    assert!(poll_once(receiver.recv()).is_pending());
    routes.close_receive();
    assert!(matches!(receiver.recv().await, Err(Error::Closed)));

    assert!(!state.cancel.is_cancelled());
    assert!(sink.retry_pending());
    put(&mut sink, "closed admission");
    assert!(matches!(receiver.try_recv(), Err(Error::Closed)));
}

type Receive = fn(&mut PeerReceiver) -> Result<(Bytes, Bytes)>;

/// The sender and the body of the next message, by a plain receive and by one
/// with a receipt.
const RECEIVES: [Receive; 2] = [
    |receiver| {
        let message = receiver.try_recv()?;
        let part = |index| message.part_bytes(index).unwrap();
        Ok((part(0), part(1)))
    },
    |receiver| {
        let (receipt, message) = receiver.try_recv_with_receipt(None)?;
        let identity = receipt.identity_bytes().unwrap();
        Ok((identity, message.part_bytes(0).unwrap()))
    },
];

#[test]
fn connections_of_one_peer_arrive_in_order_and_share_one_turn() {
    for receive in RECEIVES {
        let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
        let mut other = register(&mut routes, "b");
        for body in ["b0", "b1", "b2"] {
            put(&mut other, body);
        }
        for bodies in [["a0", "a1"], ["a2", "a3"], ["a4", "a5"]] {
            let mut sink = register(&mut routes, "a");
            for body in bodies {
                put(&mut sink, body);
            }
        }

        let messages: Vec<_> = std::iter::from_fn(|| receive(&mut receiver).ok()).collect();
        let from = |peer: &str| -> Vec<_> {
            let sent = messages.iter().filter(|(sender, _)| sender == peer);
            sent.map(|(_, body)| body.clone()).collect()
        };
        assert_eq!(from("a"), ["a0", "a1", "a2", "a3", "a4", "a5"]);
        assert_eq!(from("b"), ["b0", "b1", "b2"]);
        let mut turns = messages.chunks(2).take(3);
        assert!(turns.all(|turn| turn[0].0 != turn[1].0), "{messages:?}");
    }
}

#[test]
fn a_peer_that_connects_again_and_again_takes_one_place() {
    let (mut routes, receiver) = socket_receive(2);
    for _ in 0..5 {
        put(&mut register(&mut routes, "a"), "unread");
    }

    let _b = register(&mut routes, "b");
    assert!(!has_room(&mut routes, "c"));
    for _ in 0..5 {
        receiver.lock().try_recv().unwrap();
    }
    assert!(has_room(&mut routes, "c"));
}

#[test]
fn connections_of_one_peer_share_its_limits() {
    let by_count = RecvLimits {
        messages: 4,
        ..RecvLimits::default()
    };
    for (limits, hwm) in [(RecvLimits::default(), 4), (by_count, 16)] {
        let (mut routes, mut receiver) = receive_pair(limits, hwm);
        let mut first = register(&mut routes, "a");
        for body in ["0", "1", "2", "3"] {
            put(&mut first, body);
        }
        drop(first);

        // A connection that ends while it waits leaves the queue usable.
        let mut second = register(&mut routes, "a");
        put(&mut second, "lost");
        assert!(second.blocked());
        drop(second);

        let mut third = register(&mut routes, "a");
        put(&mut third, "4");
        assert!(third.blocked());
        let (counter, waker) = counting_waker();
        let mut context = std::task::Context::from_waker(&waker);
        let mut ready = Box::pin(third.ready());
        assert!(ready.as_mut().poll(&mut context).is_pending());

        let mut bodies = Vec::new();
        while counter.count() == 0 {
            bodies.push(RECEIVES[0](&mut receiver).unwrap().1);
        }
        assert!(ready.as_mut().poll(&mut context).is_ready());
        drop(ready);
        assert!(third.retry_pending());
        assert!(!third.blocked());
        bodies.extend(std::iter::from_fn(|| {
            RECEIVES[0](&mut receiver).ok().map(|(_, body)| body)
        }));
        assert_eq!(bodies, ["0", "1", "2", "3", "4"]);
    }
}

/// A targeted receive checks its connection before it takes a message. Here, the
/// next connection takes over the queue in between and has sent "1" and "2".
fn take_over_during_a_targeted_receive() -> (PeerRecvRoutes, PeerReceiver, PeerRecvSink) {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut first = register(&mut routes, "a");
    put(&mut first, "0");
    let (receipt, _) = receiver.try_recv_with_receipt(None).unwrap();
    let lane = receipt.lane().unwrap().clone();
    drop(receipt);

    let ended = state(&routes, "a");
    drop(first);
    let mut second = register(&mut routes, "a");
    put(&mut second, "1");
    put(&mut second, "2");
    let status = ended.status.swap(QueueState::LIVE, Ordering::AcqRel);
    assert!(matches!(
        receiver.try_recv_with_receipt(Some(&lane)),
        Err(Error::Closed)
    ));
    ended.status.store(status, Ordering::Release);

    (routes, receiver, second)
}

#[test]
fn a_targeted_receive_leaves_the_messages_of_the_next_connection() {
    for receive in RECEIVES {
        let (_routes, mut receiver, _second) = take_over_during_a_targeted_receive();
        for expected in ["1", "2"] {
            assert_eq!(receive(&mut receiver).unwrap().1, expected);
        }
        assert!(receive(&mut receiver).is_err());
        assert!(receiver.is_empty());
    }
}

#[test]
fn a_receipt_for_the_first_message_of_the_next_connection_claims_its_lane() {
    let (_routes, mut receiver, _second) = take_over_during_a_targeted_receive();
    let (receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
    let lane = receipt.lane().unwrap().clone();
    assert_eq!(message, Message::single("1"));
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));

    receiver.unshift(receipt, message).unwrap();
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    let (receipt, message) = receiver.try_recv_with_receipt(Some(&lane)).unwrap();
    assert_eq!(message, Message::single("1"));
    drop(receipt);
    assert_eq!(RECEIVES[0](&mut receiver).unwrap().1, "2");
    assert!(receiver.try_recv().is_err());
    assert!(receiver.is_empty());
}

/// The application has the message, and nothing else waits for it.
#[test]
fn a_claim_on_an_ended_connection_leaves_the_next_one_all_its_room() {
    let limits = RecvLimits::default();
    for limits in [
        RecvLimits {
            messages: 1,
            ..limits
        },
        RecvLimits {
            bytes: Budget::charge(&Message::single("claimed")),
            ..limits
        },
    ] {
        for (replace, give_back) in [(false, false), (false, true), (true, false), (true, true)] {
            let (mut routes, mut receiver) = receive_pair(limits, 16);
            let mut first = register(&mut routes, "a");
            put(&mut first, "claimed");
            let (mut receipt, message) = receiver.try_recv_with_receipt(None).unwrap();
            if give_back {
                receiver.unshift(receipt, message).unwrap();
                receipt = ReceiveReceipt::inert(None);
            }

            let mut second = if replace {
                let second = register(&mut routes, "a");
                drop(first);
                second
            } else {
                drop(first);
                register(&mut routes, "a")
            };
            put(&mut second, "next");
            assert!(second.blocked());
            if give_back {
                receipt = receiver.try_recv_with_receipt(None).unwrap().0;
            }

            assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
            assert!(second.retry_pending());
            assert!(!second.blocked());
            assert_eq!(RECEIVES[0](&mut receiver).unwrap().1, "next");
            assert!(receiver.try_recv().is_err());

            // The receipt returns nothing a second time.
            drop(receipt);
            assert!(receiver.is_empty());
            assert!(state(&routes, "a").budget.is_empty());
        }
    }
}

#[test]
fn a_new_connection_waits_for_the_end_of_the_older_ones() {
    let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
    let mut first = register(&mut routes, "a");
    put(&mut first, "0");
    let second = register(&mut routes, "a");
    let mut third = register(&mut routes, "a");
    put(&mut third, "2");
    assert!(third.blocked());

    let (counter, waker) = counting_waker();
    let mut context = std::task::Context::from_waker(&waker);
    let mut ready = Box::pin(third.ready());
    assert!(ready.as_mut().poll(&mut context).is_pending());

    // The first connection had this message already.
    put(&mut first, "1");
    drop(second);
    assert!(ready.as_mut().poll(&mut context).is_pending());
    drop(first);
    assert_ne!(counter.count(), 0);
    assert!(ready.as_mut().poll(&mut context).is_ready());
    drop(ready);
    assert!(third.retry_pending());
    assert!(!third.blocked());

    let bodies = std::iter::from_fn(|| receiver.try_recv().ok());
    let bodies: Vec<_> = bodies.map(|body| body.part_bytes(1).unwrap()).collect();
    assert_eq!(bodies, ["0", "1", "2"]);
}

/// Many replaced connections can still deliver. Beyond the limit, each identity
/// has only one, so that no peer keeps others from starting again.
#[test]
fn replaced_connections_are_limited_in_all_and_by_identity() {
    let limits = RecvLimits {
        peers: 3,
        ..RecvLimits::default()
    };
    let (mut routes, _receiver) = receive_pair(limits, 4);
    let mut connect = |identity: &'static str| {
        let identity = Bytes::from(identity);
        let free = routes.may_replace(&identity);
        let cancel = CancellationToken::new();
        (free, routes.register(identity, cancel).unwrap())
    };

    let (first, _other) = connect("other");
    assert!(first);
    let mut connections: Vec<_> = (0..4).map(|_| connect("a")).collect();
    assert!(connections.iter().all(|(free, _)| *free));

    let (one_more, connection) = connect("a");
    assert!(!one_more, "three replaced ones deliver");
    drop(connection);
    let (restart, _other) = connect("other");
    assert!(restart, "another peer may start again");

    connections.truncate(1);
    let (free, _connection) = connect("a");
    assert!(free);
}

/// The ring of a departed peer goes with its last message, not with the next
/// connection.
#[test]
fn the_queue_of_a_departed_peer_closes_once_it_is_read() {
    for receive in RECEIVES {
        let (mut routes, mut receiver) = receive_pair(RecvLimits::default(), 16);
        let queues = |receiver: &PeerReceiver| {
            // The registrar has a lane of its own.
            receiver.shared.registration().registrar.registered_lanes() - 1
        };

        let mut unread = register(&mut routes, "a");
        put(&mut unread, "0");
        drop(unread);
        drop(register(&mut routes, "silent"));
        receive(&mut receiver).unwrap();
        assert_eq!(queues(&receiver), 1);
        assert!(receive(&mut receiver).is_err());
        assert_eq!(queues(&receiver), 0);

        drop(register(&mut routes, "silent"));
        assert!(receive(&mut receiver).is_err());
        assert_eq!(queues(&receiver), 0);
    }
}

/// Every connection ends on one of two threads, while the next one registers
/// and starts to deliver.
#[test]
fn connections_that_overlap_lose_and_reorder_nothing() {
    const CONNECTIONS: u32 = 400;
    let handles = SpscHandles::new(BlockingRecvWaker::new(), false);
    let (mut routes, mut receiver) =
        PeerRecvRoutes::with_limits(2, &handles, RecvLimits::default());
    let deliver = |sinks: std::sync::mpsc::Receiver<(u32, PeerRecvSink)>| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for (connection, mut sink) in sinks {
            for message in 0..3 {
                let body = (connection * 3 + message).to_be_bytes();
                assert!(sink.push(Message::from_slice(&body)));
                while sink.blocked() {
                    runtime.block_on(sink.ready());
                    assert!(sink.retry_pending());
                }
            }
        }
    };
    let threads = [0, 1].map(|_| {
        let (sender, sinks) = std::sync::mpsc::channel();
        (sender, std::thread::spawn(move || deliver(sinks)))
    });

    for connection in 0..CONNECTIONS {
        let sink = register(&mut routes, "a");
        let (sender, _) = &threads[connection as usize % 2];
        sender.send((connection, sink)).unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut expected = 0;
    while expected < CONNECTIONS * 3 {
        assert!(Instant::now() < deadline, "waits for message {expected}");
        match receiver.try_recv() {
            Ok(message) => {
                assert_eq!(message.part_slice(1), Some(&expected.to_be_bytes()[..]));
                expected += 1;
            }
            Err(_) => std::thread::yield_now(),
        }
    }
    for (sender, thread) in threads {
        drop(sender);
        thread.join().unwrap();
    }
}
