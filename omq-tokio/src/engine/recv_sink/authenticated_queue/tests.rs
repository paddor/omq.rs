use super::*;
use crate::engine::{RecvSinkConfig, Refused, StateSignal};
use crate::socket::recv::latest::Lane;
use omq_proto::Message;
use std::sync::atomic::{AtomicUsize, Ordering};

fn configured(capacity: usize) -> (RecvSinkConfig, AuthenticatedRecvReceiver) {
    let (sink, receiver) = channel(capacity, Arc::new(|| {}));
    (
        RecvSinkConfig::new(
            sink,
            Arc::new(|| {}),
            Arc::new(StateSignal::new()),
            capacity,
        ),
        receiver,
    )
}

fn peer(config: &RecvSinkConfig, id: u64, user: &'static [u8]) -> RecvSink {
    let mut sink = config.take_sink_for_peer(id, config.cap).unwrap();
    authenticate(&mut sink, user);
    sink
}

/// A connection to the one endpoint that the socket dialed.
fn dialed_peer(config: &RecvSinkConfig, id: u64) -> RecvSink {
    let lane = Lane::Dialed(7);
    let mut sink = config.take_sink_in_lane(id, lane, config.cap).unwrap();
    authenticate(&mut sink, b"dialed");
    sink
}

fn authenticate(sink: &mut RecvSink, user: &'static [u8]) {
    let mut properties = omq_proto::proto::PeerProperties::default();
    properties.add("User-Id", bytes::Bytes::from_static(user));
    sink.set_peer_properties(Arc::new(properties));
}

#[test]
fn peers_have_independent_capacity_and_receive_fairly_with_their_metadata() {
    let (config, mut receiver) = configured(2);
    let mut busy = peer(&config, 1, b"busy");
    let mut quiet = peer(&config, 2, b"quiet");
    for body in ["first", "second"] {
        busy.try_deliver(Message::single(body)).unwrap();
    }
    assert!(matches!(
        busy.try_deliver(Message::single("full")),
        Err(Refused::Full(_))
    ));
    quiet.try_deliver(Message::single("quiet")).unwrap();
    for (body, user) in [
        ("first", b"busy".as_slice()),
        ("quiet", b"quiet".as_slice()),
        ("second", b"busy".as_slice()),
    ] {
        let (message, properties) = receiver.try_recv().unwrap().into_parts();
        assert_eq!(message, Message::single(body));
        assert_eq!(
            properties.other,
            vec![("User-Id".into(), bytes::Bytes::copy_from_slice(user))]
        );
    }
    assert!(receiver.is_empty());
    drop(receiver);
    assert!(matches!(
        busy.try_deliver(Message::single("closed")),
        Err(Refused::Closed(_))
    ));
    let mut late = peer(&config, 3, b"late");
    assert!(matches!(
        late.try_deliver(Message::single("closed")),
        Err(Refused::Closed(_))
    ));
}

#[test]
fn churn_retires_empty_lanes_but_preserves_queued_messages_after_sender_drop() {
    let (config, mut receiver) = configured(1);
    let mut retained = peer(&config, 1, b"retained");
    retained.try_deliver(Message::single("retained")).unwrap();
    assert_eq!(config.departed_queues(), 0);
    drop(retained);
    assert_eq!(config.departed_queues(), 1);
    for id in 2..1002 {
        drop(peer(&config, id, b"empty"));
    }
    // Root registration, retained message, and the most recent departed lane.
    assert_eq!(receiver.lanes.lock().lanes.len(), 3);
    assert_eq!(
        receiver.try_recv().unwrap().into_parts().0,
        Message::single("retained")
    );
    assert_eq!(config.departed_queues(), 0);
    drop(config);
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    assert!(receiver.is_empty());
}

/// PAIR and CHANNEL have one peer at a time. What earlier ones left comes first,
/// whatever order their handshakes began in.
#[test]
fn a_one_peer_socket_empties_the_lanes_of_earlier_peers_first() {
    let (config, mut receiver) = configured(2);
    config.serve_one_peer();
    let mut sinks = [0, 1, 2].map(|id| Some(peer(&config, id, b"peer")));

    for (id, bodies) in [(1, ["a", "b"]), (0, ["c", "d"]), (2, ["e", "f"])] {
        config.peer_ready(id);
        let mut sink = sinks[usize::try_from(id).unwrap()].take().unwrap();
        for body in bodies {
            sink.try_deliver(Message::single(body)).unwrap();
        }
    }
    assert_eq!(config.departed_queues(), 3);

    for body in ["a", "b", "c", "d", "e", "f"] {
        let (message, _) = receiver.try_recv().unwrap().into_parts();
        assert_eq!(message, Message::single(body));
    }
    assert!(receiver.is_empty());
}

/// The connections to an endpoint that the socket dialed are read one after the
/// other. They take turns with other peers as one.
#[test]
fn a_reconnect_does_not_overtake_the_connection_before() {
    let (config, mut receiver) = configured(4);
    let deliver = |sink: &mut RecvSink, bodies: [&'static str; 2]| {
        for body in bodies {
            sink.try_deliver(Message::single(body)).unwrap();
        }
    };
    let mut first = dialed_peer(&config, 1);
    let mut accepted = peer(&config, 2, b"accepted");
    let mut second = dialed_peer(&config, 3);
    deliver(&mut second, ["c", "d"]);
    assert!(receiver.is_empty(), "the connection before can send more");
    deliver(&mut first, ["a", "b"]);
    deliver(&mut accepted, ["x", "y"]);
    assert_eq!(config.departed_queues(), 0);
    drop((first, second));
    assert_eq!(config.departed_queues(), 2);

    for body in ["a", "x", "b", "y", "c", "d"] {
        assert!(config.is_unread(7));
        let (message, _) = receiver.try_recv().unwrap().into_parts();
        assert_eq!(message, Message::single(body));
    }
    assert!(receiver.is_empty());
    assert!(!config.is_unread(7));
    assert_eq!(config.departed_queues(), 0);
}

/// The end of a connection makes the messages of the next one receivable. The
/// application sleeps then, unless it is told.
#[test]
fn the_end_of_a_connection_tells_of_the_messages_behind_it() {
    let signals = Arc::new(AtomicUsize::new(0));
    let count = signals.clone();
    let signal: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (sink, mut receiver) = channel(4, signal.clone());
    let config = RecvSinkConfig::new(sink, signal, Arc::new(StateSignal::new()), 4);
    let [first, mut second] = [1, 2].map(|id| dialed_peer(&config, id));
    second.try_deliver(Message::single("waits")).unwrap();
    assert!(receiver.try_recv().is_err());

    let before = signals.load(Ordering::Relaxed);
    drop(first);
    assert!(signals.load(Ordering::Relaxed) > before);
    assert!(receiver.try_recv().is_ok());
}

#[test]
fn a_ready_peer_after_many_idle_peers_never_reports_false_empty() {
    let (config, mut receiver) = configured(1);
    let idle: Vec<_> = (0..300).map(|id| peer(&config, id, b"idle")).collect();
    let mut active = peer(&config, 301, b"active");
    active.try_deliver(Message::single("ready")).unwrap();
    assert!(!receiver.is_empty());
    assert_eq!(
        receiver.try_recv().unwrap().into_parts().0,
        Message::single("ready")
    );
    assert!(receiver.is_empty());
    drop(idle);
}

#[tokio::test]
async fn full_lane_returns_capacity_in_batches_instead_of_on_every_receive() {
    use futures::FutureExt;
    let (config, mut receiver) = configured(4);
    let mut sink = peer(&config, 1, b"sender");
    for _ in 0..4 {
        sink.try_deliver(Message::single("queued")).unwrap();
    }
    let sender = sink.authenticated_sender().unwrap();
    let reserve = sender.reserve();
    tokio::pin!(reserve);
    assert!(reserve.as_mut().now_or_never().is_none());
    receiver.try_recv().unwrap();
    assert!(reserve.as_mut().now_or_never().is_none());
    receiver.try_recv().unwrap();
    assert!(reserve.as_mut().now_or_never().unwrap().is_ok());
}

#[tokio::test]
async fn cancelled_reservation_and_receiver_drop_do_not_strand_capacity() {
    use futures::FutureExt;
    let (config, mut receiver) = configured(1);
    let mut sink = peer(&config, 1, b"sender");
    let sender = sink.authenticated_sender().unwrap();
    let reserved = sender.reserve().await.unwrap();
    assert_eq!(sender.capacity(), 0);
    let space = sender.space();
    let seen = space.generation();
    drop(reserved);
    assert_ne!(seen, space.generation());
    assert_eq!(sender.capacity(), 1);
    sink.try_deliver(Message::single("queued")).unwrap();
    {
        let blocked = sender.reserve();
        tokio::pin!(blocked);
        assert!(blocked.as_mut().now_or_never().is_none());
    }
    receiver.try_recv().unwrap();
    sink.try_deliver(Message::single("queued again")).unwrap();
    let blocked = sender.reserve();
    tokio::pin!(blocked);
    assert!(blocked.as_mut().now_or_never().is_none());
    drop(receiver);
    assert!(blocked.as_mut().now_or_never().unwrap().is_err());
}

#[test]
fn metadata_receives_do_not_signal_producers_that_are_not_waiting() {
    let (config, mut receiver) = configured(4);
    let mut sink = peer(&config, 1, b"sender");
    let space = sink.direct_space().unwrap();
    let seen = space.generation();
    for _ in 0..8 {
        sink.try_deliver(Message::single("ready")).unwrap();
        receiver.try_recv().unwrap();
    }
    assert_eq!(space.generation(), seen);
    for _ in 0..4 {
        sink.try_deliver(Message::single("full")).unwrap();
    }
    assert!(!sink.direct_has_space());
    receiver.try_recv().unwrap();
    assert_eq!(space.generation(), seen);
    receiver.try_recv().unwrap();
    assert_ne!(space.generation(), seen);
    assert!(sink.direct_has_space());
}

#[test]
fn logical_capacity_releases_credit_before_a_rounded_ring_drains() {
    let (config, mut receiver) = configured(5000);
    let mut sink = peer(&config, 1, b"sender");
    for _ in 0..5000 {
        sink.try_deliver(Message::single("queued")).unwrap();
    }
    assert!(!sink.direct_has_space());
    for _ in 0..3975 {
        receiver.try_recv().unwrap();
    }
    assert!(!sink.direct_has_space());
    receiver.try_recv().unwrap();
    assert!(sink.direct_has_space());
    assert!(!receiver.is_empty());
}

/// Call `ready` until it returns true, and leave the core to the other thread
/// if that takes long.
fn spin_until(mut ready: impl FnMut() -> bool) {
    let mut spins = 0_u32;
    while !ready() {
        spins += 1;
        if spins.is_multiple_of(1000) {
            std::thread::yield_now();
        } else {
            std::hint::spin_loop();
        }
    }
}

/// The sender delivers and leaves while the receiver looks at the lane, at
/// every point of that look sooner or later.
#[test]
fn the_last_message_of_a_leaving_peer_is_received() {
    const ROUNDS: usize = 20_000;
    let signal: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
    let turn = Arc::new(AtomicUsize::new(0));
    let (senders, next_sender) = std::sync::mpsc::channel();
    let sending = std::thread::spawn({
        let turn = turn.clone();
        move || {
            for round in 1..=ROUNDS {
                let sender: Sender = next_sender.recv().unwrap();
                spin_until(|| turn.load(Ordering::Acquire) == round);
                let item = AuthenticatedRecvItem {
                    message: Message::single("last"),
                    peer_properties: Arc::default(),
                };
                assert!(sender.try_send(item).is_ok());
            }
        }
    });

    let mut lost = 0;
    for round in 1..=ROUNDS {
        let (sender, mut lane) = lane::channel(None, None, 1, signal.clone());
        senders.send(sender).unwrap();
        turn.store(round, Ordering::Release);
        spin_until(|| match lane.try_recv() {
            Err(mpsc::error::TryRecvError::Empty) => false,
            received => {
                lost += usize::from(received.is_err());
                true
            }
        });
    }

    sending.join().unwrap();
    assert_eq!(lost, 0, "messages lost in {ROUNDS} rounds");
}
