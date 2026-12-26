use std::time::Duration;

use super::*;
use crate::engine::{RecvSink, RecvSinkConfig};
use crate::socket::recv::latest::Lane;

fn text(message: &Message) -> String {
    String::from_utf8(message.part_slice(0).unwrap().to_vec()).unwrap()
}

fn deliver(ring: &mut YringSink, texts: &[&'static str]) {
    for text in texts {
        ring.producer.push(Message::single(*text)).unwrap();
        ring.flush_and_signal();
    }
}

fn read_all(rings: &mut PeerRings) -> Vec<String> {
    std::iter::from_fn(|| rings.try_pop().0)
        .map(|message| text(&message))
        .collect()
}

fn counting(signals: &Arc<AtomicUsize>) -> Signal {
    let signals = signals.clone();
    Arc::new(move || {
        signals.fetch_add(1, Ordering::Relaxed);
    })
}

/// Rings with a direct one that belongs to no peer.
fn counted() -> (PeerRings, Arc<AtomicUsize>) {
    let signals = Arc::new(AtomicUsize::new(0));
    let (_, direct) = yring::spsc(1);
    (PeerRings::new(direct, counting(&signals)), signals)
}

/// Rings with a direct one for the first peer that asks `RecvSinkConfig`.
fn configured(capacity: usize) -> (PeerRings, Arc<RecvSinkConfig>) {
    let (producer, direct) = crate::engine::queue_ring(capacity);
    let rings = PeerRings::new(direct, Arc::new(|| {}));
    let space = Arc::new(StateSignal::new());
    let sink = RecvSink::Yring(YringSink {
        producer,
        signal: Box::new(|| {}),
        space: space.clone(),
    });
    let config = RecvSinkConfig::new(sink, Arc::new(|| {}), space, capacity);
    let config = Arc::new(config.with_peer_rings(&rings));
    (rings, config)
}

fn take(config: &RecvSinkConfig, peer_id: u64) -> YringSink {
    match config.take_sink_for_peer(peer_id) {
        Some(RecvSink::Yring(ring)) => ring,
        _ => panic!("peer {peer_id} has a ring of its own"),
    }
}

/// The ring of a connection to an endpoint that the socket dialed.
fn dial(config: &RecvSinkConfig, peer_id: u64, route_id: u64) -> YringSink {
    match config.take_sink_in_lane(peer_id, Lane::Dialed(route_id)) {
        Some(RecvSink::Yring(ring)) => ring,
        _ => panic!("peer {peer_id} has a ring of its own"),
    }
}

fn disconnect(config: &RecvSinkConfig, peer_id: u64, ring: YringSink) {
    drop(ring);
    config.peer_disconnected(peer_id);
}

#[test]
fn each_ring_with_messages_gets_one_receive_per_round() {
    let (mut rings, config) = configured(8);
    let mut peers: Vec<_> = (0..4).map(|peer_id| take(&config, peer_id)).collect();
    deliver(&mut peers[0], &["a1", "a2", "a3"]);
    deliver(&mut peers[1], &["b1"]);
    // The peer at 2 stays silent and does not count.
    deliver(&mut peers[3], &["d1", "d2"]);

    assert_eq!(read_all(&mut rings), ["a1", "b1", "d1", "a2", "d2", "a3"]);
    assert!(rings.turns.is_empty());
}

/// The new peer gets the direct ring, and its messages must not wait until the
/// application has read what the last owner left.
#[test]
fn a_peer_that_follows_the_owner_of_the_direct_ring_gets_equal_turns() {
    let (mut rings, config) = configured(8);
    let mut owner = take(&config, 0);
    let mut other = take(&config, 1);
    deliver(&mut owner, &["a1", "a2", "a3"]);
    deliver(&mut other, &["b1", "b2", "b3"]);
    drop(owner);
    config.peer_disconnected(0);
    let mut next = take(&config, 2);
    deliver(&mut next, &["c1", "c2", "c3"]);
    assert_eq!(config.departed_queues(), 1);

    let mut received = read_all(&mut rings);
    for round in received.chunks_mut(3) {
        round.sort();
    }
    let expected = ["a1", "b1", "c1", "a2", "b2", "c2", "a3", "b3", "c3"];
    assert_eq!(received, expected);
    assert_eq!(config.departed_queues(), 0);
}

/// Each endpoint loses its connection while messages wait. The next one gets no
/// turn of its own before these are read.
#[test]
fn reconnects_to_an_endpoint_keep_the_order_of_messages() {
    let (mut rings, config) = configured(8);
    let mut first = dial(&config, 0, 0);
    let mut second = dial(&config, 1, 1);
    deliver(&mut first, &["a1", "a2"]);
    deliver(&mut second, &["b1", "b2"]);
    for peer_id in [2, 4] {
        disconnect(&config, peer_id - 2, first);
        disconnect(&config, peer_id - 1, second);
        first = dial(&config, peer_id, 0);
        second = dial(&config, peer_id + 1, 1);
        deliver(&mut first, &[["a3"], ["a4"]][peer_id as usize / 2 - 1]);
        deliver(&mut second, &[["b3"], ["b4"]][peer_id as usize / 2 - 1]);
    }
    assert_eq!(config.departed_queues(), 3);

    let expected = ["a1", "b1", "a2", "b2", "a3", "b3", "a4", "b4"];
    assert!(!rings.is_empty());
    rings.refresh(Some(&config));
    let mut received = Vec::new();
    while let Some(message) = rings.try_pop().0 {
        received.push(text(&message));
        rings.refresh(Some(&config));
    }
    assert_eq!(received, expected);
    assert!(rings.is_empty());
    assert_eq!(config.departed_queues(), 0);
}

/// The unread rings of an endpoint make room for another peer, and its next
/// connection still comes after them.
#[test]
fn an_endpoint_keeps_its_order_when_another_peer_gets_the_direct_ring() {
    let (mut rings, config) = configured(8);
    for (peer_id, text) in [(0, "a1"), (1, "a2"), (2, "a3")] {
        let mut ring = dial(&config, peer_id, 0);
        deliver(&mut ring, &[text]);
        disconnect(&config, peer_id, ring);
    }
    let mut other = take(&config, 3);
    deliver(&mut other, &["b1", "b2"]);
    let mut last = dial(&config, 4, 0);
    deliver(&mut last, &["a4"]);
    assert_eq!(config.departed_queues(), 3);

    let received = read_all(&mut rings);
    let of = |peer| received.iter().filter(move |text| text.starts_with(peer));
    assert_eq!(received[..2].iter().filter(|text| *text == "b1").count(), 1);
    assert!(of('a').eq(["a1", "a2", "a3", "a4"]));
    assert!(of('b').eq(["b1", "b2"]));
    assert!(rings.is_empty());
    assert_eq!(config.departed_queues(), 0);
}

/// Peers that sent nothing leave nothing behind, however many there were before
/// the application receives.
#[test]
fn owners_that_left_nothing_do_not_count_as_departed() {
    let (mut rings, config) = configured(8);
    for peer_id in 0..10 {
        drop(take(&config, peer_id));
        config.peer_disconnected(peer_id);
    }
    assert!(config.departed_queues() <= 1);

    let mut last = take(&config, 10);
    deliver(&mut last, &["last"]);
    assert_eq!(read_all(&mut rings), ["last"]);
    assert_eq!(config.departed_queues(), 0);
}

/// The socket removes a peer that it disconnects before the driver has ended.
#[test]
fn a_removed_owner_can_still_deliver() {
    let (mut rings, config) = configured(8);
    let mut owner = take(&config, 0);
    config.peer_disconnected(0);
    let mut next = take(&config, 1);
    deliver(&mut next, &["next"]);
    assert_eq!(read_all(&mut rings), ["next"]);

    deliver(&mut owner, &["late"]);
    assert!(!rings.is_empty());
    assert_eq!(read_all(&mut rings), ["late"]);
    drop(owner);
    assert_eq!(read_all(&mut rings), [""; 0]);
    assert!(rings.turns.is_empty());
}

#[test]
fn a_ring_that_was_empty_comes_back_with_its_next_message() {
    let (mut rings, signals) = counted();
    let mut first = rings.open_ring(8);
    let mut second = rings.open_ring(8);
    assert!(rings.is_empty());

    for round in 1..=3 {
        deliver(&mut first, &["first"]);
        deliver(&mut second, &["second"]);
        assert!(!rings.is_empty());
        assert_eq!(read_all(&mut rings), ["first", "second"]);
        assert!(rings.is_empty());
        assert_eq!(signals.load(Ordering::Relaxed), 2 * round);
    }
}

#[test]
fn messages_of_departed_peers_stay_until_they_are_read() {
    let (mut rings, signals) = counted();
    let arrivals = rings.arrivals().clone();
    let mut silent = rings.open_ring(8);
    let mut reader = rings.open_ring(8);
    let mut unflushed = rings.open_ring(8);
    deliver(&mut reader, &["one", "two"]);
    assert_eq!(text(&rings.try_pop().0.unwrap()), "one");
    deliver(&mut silent, &["read"]);
    assert_eq!(read_all(&mut rings), ["two", "read"]);

    // Of these, only the ring without messages goes at once.
    drop(silent);
    deliver(&mut reader, &["three"]);
    drop(reader);
    let before = signals.load(Ordering::Relaxed);
    unflushed.producer.push(Message::single("four")).unwrap();
    drop(unflushed);
    assert_eq!(signals.load(Ordering::Relaxed), before + 1);
    assert_eq!(arrivals.departed(), 2);

    assert_eq!(read_all(&mut rings), ["three", "four"]);
    assert_eq!(arrivals.departed(), 0);
    assert!(rings.turns.is_empty());
}

/// A driver that waits for space must go on once the application reads, and
/// also once nobody will read any more.
#[tokio::test]
async fn a_driver_that_waits_for_space_goes_on() {
    for close in [false, true] {
        let (mut rings, _) = counted();
        let mut sink = RecvSink::Yring(rings.open_ring(1));
        assert!(sink.send(Message::single("accepted")).await);
        let blocked = tokio::spawn(async move { sink.send(Message::single("blocked")).await });
        tokio::task::yield_now().await;

        if close {
            rings.arrivals().close();
        } else {
            assert_eq!(text(&rings.try_pop().0.unwrap()), "accepted");
        }
        let sent = tokio::time::timeout(Duration::from_secs(5), blocked);
        assert_eq!(sent.await.unwrap().unwrap(), !close);
        assert_eq!(rings.try_pop().0.is_some(), !close);
    }
}

/// The ring of a second connection waits behind the first one, where the
/// receiver has not seen it yet.
#[tokio::test]
async fn a_driver_behind_an_unread_ring_goes_on_when_the_receiver_ends() {
    let (rings, _) = counted();
    let arrivals = rings.arrivals().clone();
    let (mut first, berth) = arrivals.open(None, 8, 8);
    deliver(&mut first, &["unread"]);
    drop(first);
    let mut second = RecvSink::Yring(arrivals.open(Some(berth), 1, 1).0);
    assert!(second.send(Message::single("accepted")).await);
    let blocked = tokio::spawn(async move { second.send(Message::single("blocked")).await });
    tokio::task::yield_now().await;

    drop(rings);
    let sent = tokio::time::timeout(Duration::from_secs(5), blocked);
    assert!(!sent.await.unwrap().unwrap());
}

#[test]
fn an_inproc_ring_has_room_for_the_send_hwm_beside_consumed_slots() {
    let (mut rings, config) = configured(4);
    let _first = config
        .take_sink_for_inproc_peer(1, Lane::Accepted(1), 12)
        .unwrap();
    let Some(RecvSink::Yring(mut second)) =
        config.take_sink_for_inproc_peer(2, Lane::Accepted(2), 12)
    else {
        panic!("the second peer has a ring of its own");
    };

    while second.producer.push(Message::single("fill")).is_ok() {}
    second.flush_and_signal();
    for _ in 0..4 {
        assert!(rings.try_pop().0.is_some());
    }
    assert!(!second.producer.is_full());
}

/// The receiver sleeps whenever it found nothing. No message may arrive
/// without waking it, and none may get lost with its connection.
#[test]
fn a_sleeping_receiver_gets_every_message_of_peers_that_come_and_go() {
    const PEERS: usize = 4;
    const CONNECTIONS: usize = 200;
    const MESSAGES: usize = 7;

    let sleeper = std::thread::current();
    let (_, direct) = yring::spsc(1);
    let mut rings = PeerRings::new(direct, Arc::new(move || sleeper.unpark()));
    let arrivals = rings.arrivals().clone();
    std::thread::scope(|scope| {
        for _ in 0..PEERS {
            let arrivals = arrivals.clone();
            scope.spawn(move || {
                for _ in 0..CONNECTIONS {
                    let mut ring = arrivals.open(None, 8, 8).0;
                    for _ in 0..MESSAGES {
                        deliver(&mut ring, &["message"]);
                    }
                }
            });
        }

        let mut received = 0;
        while received < PEERS * CONNECTIONS * MESSAGES {
            if rings.try_pop().0.is_some() {
                received += 1;
                continue;
            }
            let start = std::time::Instant::now();
            std::thread::park_timeout(Duration::from_secs(10));
            assert!(start.elapsed() < Duration::from_secs(10), "lost a wake");
        }
    });
    assert!(rings.try_pop().0.is_none());
    assert_eq!(arrivals.departed(), 0);
}

/// Three endpoints lose their connections all the time. Whatever ring each
/// connection gets, the messages of an endpoint stay in order and wake the
/// receiver.
#[test]
fn a_sleeping_receiver_gets_the_messages_of_each_endpoint_in_order() {
    const ENDPOINTS: u64 = 3;
    const CONNECTIONS: u64 = 300;
    const MESSAGES: u64 = 5;

    let sleeper = std::thread::current();
    let wake: Signal = Arc::new(move || sleeper.unpark());
    let (producer, direct) = crate::engine::queue_ring(8);
    let mut rings = PeerRings::new(direct, wake.clone());
    let space = Arc::new(StateSignal::new());
    let signal = wake.clone();
    let sink = RecvSink::Yring(YringSink {
        producer,
        signal: Box::new(move || signal()),
        space: space.clone(),
    });
    let config = Arc::new(RecvSinkConfig::new(sink, wake, space, 8).with_peer_rings(&rings));

    std::thread::scope(|scope| {
        for route_id in 0..ENDPOINTS {
            let config = config.clone();
            scope.spawn(move || {
                for connection in 0..CONNECTIONS {
                    let peer_id = route_id + connection * ENDPOINTS;
                    let mut ring = dial(&config, peer_id, route_id);
                    for number in 0..MESSAGES {
                        let number = (connection * MESSAGES + number).to_string();
                        let message = Message::single(format!("{route_id} {number}"));
                        ring.producer.push(message).unwrap();
                        ring.flush_and_signal();
                    }
                    disconnect(&config, peer_id, ring);
                }
            });
        }

        let mut next = [0; ENDPOINTS as usize];
        while next != [CONNECTIONS * MESSAGES; ENDPOINTS as usize] {
            rings.refresh(Some(&config));
            if let Some(message) = rings.try_pop().0 {
                let text = text(&message);
                let (route_id, number) = text.split_once(' ').unwrap();
                let next = &mut next[route_id.parse::<usize>().unwrap()];
                assert_eq!(number.parse(), Ok(*next), "endpoint {route_id}");
                *next += 1;
                continue;
            }
            let start = std::time::Instant::now();
            std::thread::park_timeout(Duration::from_secs(10));
            assert!(start.elapsed() < Duration::from_secs(10), "lost a wake");
        }
    });
    assert!(rings.is_empty());
    assert_eq!(config.departed_queues(), 0);
}
