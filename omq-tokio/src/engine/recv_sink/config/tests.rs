use super::*;

fn fill(sink: &mut RecvSink) -> usize {
    std::iter::from_fn(|| sink.try_deliver(Message::single("fill")).ok()).count()
}

/// A config over a ring of one message, and that ring's consumer.
fn ring_config() -> (RecvSinkConfig, yring::Consumer<Message>) {
    let (producer, consumer) = yring::spsc(1);
    let config = RecvSinkConfig::new(
        RecvSink::Yring(YringSink {
            producer,
            signal: Box::new(|| {}),
            space: Arc::new(StateSignal::new()),
        }),
        Arc::new(|| {}),
        Arc::new(StateSignal::new()),
        1,
    );

    (config, consumer)
}

/// The receiver looks for the pending ring once per wake. A driver that holds
/// the lock at that moment must not hide the ring from it.
#[test]
fn pending_consumer_is_found_while_a_driver_holds_its_lock() {
    let (config, first) = ring_config();
    drop(config.take_sink_for_peer(0, 1).unwrap());
    config.peer_disconnected(0);
    assert!(first.is_disconnected());

    let driver = config.pending.lock().unwrap();
    std::thread::scope(|scope| {
        let receiver = scope.spawn(|| config.try_take_pending_consumer().is_some());
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(50);
        while !receiver.is_finished() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }

        drop(driver);
        assert!(receiver.join().unwrap());
    });
}

#[test]
fn inproc_ring_holds_both_hwms_and_reaches_the_consumer() {
    let (config, mut first) = ring_config();

    // The initial ring, then the replacement a departed peer leaves.
    for peer_id in 0..2 {
        let mut sink = config
            .take_sink_in_lane(peer_id, Lane::Accepted(peer_id), 8)
            .unwrap();
        assert!(first.is_disconnected());
        assert_eq!(fill(&mut sink), 8);
        first = config.try_take_pending_consumer().unwrap();
        assert_eq!(first.prefetch(), 8);
        while first.pop().is_some() {}
        drop(sink);
        config.peer_disconnected(peer_id);
    }

    // A wire peer has its own send queue, so its ring keeps the receive HWM.
    let mut wire = config.take_sink_for_peer(2, 1).unwrap();
    assert_eq!(fill(&mut wire), 1);
}

fn deliver(sink: &mut RecvSink, text: &'static str) {
    sink.try_deliver(Message::single(text)).unwrap();
}

/// What an application reads that adopts a ring once the one before is empty
/// and lost its producer.
fn read_all(config: &RecvSinkConfig, current: &mut yring::Consumer<Message>) -> Vec<String> {
    let mut texts = Vec::new();
    loop {
        while let Some(message) = current.prefetch_and_pop() {
            texts.push(String::from_utf8(message.part_slice(0).unwrap().to_vec()).unwrap());
        }
        if !current.is_disconnected() {
            return texts;
        }
        match config.try_take_pending_consumer() {
            Some(next) => *current = next,
            None => return texts,
        }
    }
}

#[test]
fn a_one_peer_socket_gets_the_rings_in_the_order_in_which_peers_were_ready() {
    let (config, mut current) = ring_config();
    config.serve_one_peer();

    // All of them are in their handshake, and peer 4 never completes it.
    let take = |peer_id| config.take_sink_for_peer(peer_id, 1).unwrap();
    let mut sinks: Vec<_> = (0..5).map(|peer_id| Some(take(peer_id))).collect();
    for (peer_id, text) in [(2, Some("first")), (0, None), (3, Some("second"))] {
        config.peer_ready(peer_id);
        let mut sink = sinks[usize::try_from(peer_id).unwrap()].take().unwrap();
        if let Some(text) = text {
            deliver(&mut sink, text);
        }
        drop(sink);
        config.peer_disconnected(peer_id);
    }
    assert_eq!(config.departed_queues(), 2);

    // The peer that is connected now has its ring behind those.
    config.peer_ready(1);
    let mut connected = sinks[1].take().unwrap();
    deliver(&mut connected, "third");
    assert_eq!(
        read_all(&config, &mut current),
        ["first", "second", "third"]
    );
    assert_eq!(config.departed_queues(), 0);
    deliver(&mut connected, "fourth");
    assert_eq!(read_all(&config, &mut current), ["fourth"]);

    drop(sinks);
    config.peer_disconnected(4);
    assert!(config.try_take_pending_consumer().is_none());
}

/// Nobody adopts the rings of a closed socket. A driver that waits for space in
/// one must see that, and so must the driver of a later peer.
#[tokio::test]
async fn closing_the_socket_releases_drivers_of_rings_that_nobody_adopted() {
    for one_peer in [false, true] {
        let (config, first) = ring_config();
        if one_peer {
            config.serve_one_peer();
        }

        drop(config.take_sink_for_peer(0, 1).unwrap());
        config.peer_disconnected(0);
        assert!(first.is_disconnected());
        let mut sink = config.take_sink_for_peer(1, 1).unwrap();
        if one_peer {
            config.peer_ready(1);
        }
        assert_eq!(fill(&mut sink), 1);

        let waiting = tokio::spawn(async move { sink.send(Message::single("blocked")).await });
        tokio::task::yield_now().await;
        config.close_receive();
        let sent = tokio::time::timeout(std::time::Duration::from_secs(10), waiting).await;
        assert!(!sent.expect("the driver still waits").unwrap());

        config.peer_disconnected(1);
        // Two of them, as only one can own the direct sink.
        for peer_id in [2, 3] {
            let mut late = config.take_sink_for_peer(peer_id, 1).unwrap();
            assert!(late.direct_is_closed());
        }
        assert!(config.try_take_pending_consumer().is_none());
    }
}
