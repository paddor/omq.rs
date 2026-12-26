//! The manual mode of an XPUB: the application subscribes its peers.

mod helpers;
mod sockets;

use std::time::{Duration, Instant};

use helpers::{get_int_opt, set_bytes_opt, set_int_opt};
use sockets::{Sockets, bind, connect, recv, send};

const ZMQ_PUB: i32 = 1;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_UNSUBSCRIBE: i32 = 7;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_CONFLATE: i32 = 54;
const ZMQ_XPUB_MANUAL: i32 = 71;
const ZMQ_XPUB_MANUAL_LAST_VALUE: i32 = 98;
const ZMQ_TOPICS_COUNT: i32 = 116;

const SUBSCRIBE_A: &str = "\u{1}a";
const CANCEL_A: &str = "\0a";
const TRANSPORTS: [&str; 3] = ["tcp://127.0.0.1:0", "ws://127.0.0.1:0", "inproc://manual"];

#[test]
fn an_application_subscribes_its_peers() {
    for transport in TRANSPORTS {
        let mut sockets = Sockets::new();
        let publisher = sockets.open(ZMQ_XPUB);
        let endpoint = bind(publisher, transport);
        let refused = set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"x");
        assert_eq!(refused, Err(libc::EINVAL));
        set_int_opt(publisher, ZMQ_XPUB_MANUAL, 1);
        // Nobody has subscribed yet.
        set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"x").unwrap();

        let [first, second] = [sockets.open(ZMQ_XSUB), sockets.open(ZMQ_XSUB)];
        connect(first, &endpoint);
        send(first, &[SUBSCRIBE_A]);
        assert_eq!(recv(publisher).unwrap(), [SUBSCRIBE_A], "{transport}");
        set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"x").unwrap();
        // Each request arrives, also for a topic that is known.
        connect(second, &endpoint);
        send(second, &[SUBSCRIBE_A]);
        assert_eq!(recv(publisher).unwrap(), [SUBSCRIBE_A], "{transport}");
        assert_eq!(get_int_opt(publisher, ZMQ_TOPICS_COUNT), Ok(1));
        set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"y").unwrap();

        for message in ["a", "x", "y"] {
            send(publisher, &[message]);
        }
        assert_eq!(recv(first).unwrap(), ["x"], "{transport}");
        assert_eq!(recv(second).unwrap(), ["y"], "{transport}");

        // A cancel changes nothing by itself either.
        send(first, &[CANCEL_A]);
        assert_eq!(recv(publisher).unwrap(), [CANCEL_A], "{transport}");
        send(publisher, &["x 1"]);
        set_bytes_opt(publisher, ZMQ_UNSUBSCRIBE, b"x").unwrap();
        send(publisher, &["x 2"]);
        set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"z").unwrap();
        send(publisher, &["z"]);
        assert_eq!(recv(first).unwrap(), ["x 1"], "{transport}");
        assert_eq!(recv(first).unwrap(), ["z"], "{transport}");
    }
}

/// A snapshot for one peer, with a topic of its own for a moment.
#[test]
fn a_change_counts_from_the_next_message_on() {
    for transport in TRANSPORTS {
        let mut sockets = Sockets::new();
        let publisher = sockets.open(ZMQ_XPUB);
        set_int_opt(publisher, ZMQ_XPUB_MANUAL, 1);
        let subscriber = sockets.open(ZMQ_XSUB);
        connect(subscriber, &bind(publisher, transport));
        send(subscriber, &[SUBSCRIBE_A]);
        recv(publisher).unwrap();

        for round in 0..50 {
            let round = round.to_string();
            send(publisher, &["only you", "too early"]);
            set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"only you").unwrap();
            send(publisher, &["only you", &round]);
            set_bytes_opt(publisher, ZMQ_UNSUBSCRIBE, b"only you").unwrap();
        }
        for round in 0..50 {
            let expected = ["only you", &round.to_string()];
            assert_eq!(recv(subscriber).unwrap(), expected, "{transport}");
        }
    }
}

/// Many of them behind messages that wait to be sent do not take much longer
/// than few.
#[test]
fn a_backlog_of_changes_goes_out_quickly() {
    const COUNT: usize = 50_000;

    let mut sockets = Sockets::new();
    let publisher = sockets.open(ZMQ_XPUB);
    set_int_opt(publisher, ZMQ_XPUB_MANUAL, 1);
    set_int_opt(publisher, ZMQ_SNDHWM, 0);
    let subscriber = sockets.open(ZMQ_XSUB);
    set_int_opt(subscriber, ZMQ_RCVHWM, 0);
    connect(subscriber, &bind(publisher, TRANSPORTS[0]));
    send(subscriber, &[SUBSCRIBE_A]);
    recv(publisher).unwrap();

    let start = Instant::now();
    for _ in 0..COUNT {
        set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"x").unwrap();
        send(publisher, &["x"]);
        set_bytes_opt(publisher, ZMQ_UNSUBSCRIBE, b"x").unwrap();
    }
    for _ in 0..COUNT {
        assert_eq!(recv(subscriber).unwrap(), ["x"]);
        assert!(start.elapsed() < Duration::from_secs(10));
    }
}

#[test]
fn the_topics_of_a_lost_peer_are_cancelled_for_nobody() {
    for transport in TRANSPORTS {
        let mut sockets = Sockets::new();
        let publisher = sockets.open(ZMQ_XPUB);
        set_int_opt(publisher, ZMQ_XPUB_MANUAL, 1);
        let endpoint = bind(publisher, transport);
        let [lost, stays] = [sockets.open(ZMQ_XSUB), sockets.open(ZMQ_XSUB)];
        for subscriber in [stays, lost] {
            connect(subscriber, &endpoint);
            send(subscriber, &[SUBSCRIBE_A]);
            assert_eq!(recv(publisher).unwrap(), [SUBSCRIBE_A], "{transport}");
            set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"x").unwrap();
        }

        sockets.close(lost);
        assert_eq!(recv(publisher).unwrap(), [CANCEL_A], "{transport}");
        // Not for the other peer.
        set_bytes_opt(publisher, ZMQ_UNSUBSCRIBE, b"x").unwrap();
        send(publisher, &["x"]);
        assert_eq!(recv(stays).unwrap(), ["x"], "{transport}");
    }
}

#[test]
fn a_last_value_goes_to_the_new_subscriber_only() {
    let conflated = [("tcp://127.0.0.1:0", 1)];
    for (transport, conflate) in TRANSPORTS.map(|t| (t, 0)).into_iter().chain(conflated) {
        let mut sockets = Sockets::new();
        let publisher = sockets.open(ZMQ_XPUB);
        set_int_opt(publisher, ZMQ_CONFLATE, conflate);
        let endpoint = bind(publisher, transport);
        set_int_opt(publisher, ZMQ_XPUB_MANUAL_LAST_VALUE, 1);
        let subscribers = [(); 3].map(|()| sockets.open(ZMQ_XSUB));
        for (index, subscriber) in subscribers.into_iter().enumerate() {
            connect(subscriber, &endpoint);
            send(subscriber, &[SUBSCRIBE_A]);
            assert_eq!(recv(publisher).unwrap(), [SUBSCRIBE_A], "{transport}");
            set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"a").unwrap();
            let cached = format!("a, cached for {index}");
            send(publisher, &[&cached]);
            assert_eq!(recv(subscriber).unwrap(), [cached], "{transport}");
        }

        // The next one is for all again, and nobody got what was for others.
        send(publisher, &["a, new"]);
        for subscriber in subscribers {
            assert_eq!(recv(subscriber).unwrap(), ["a, new"], "{transport}");
        }

        // Without the mode, a notification changes nothing for a send.
        send(subscribers[0], &["\u{1}b"]);
        assert_eq!(recv(publisher).unwrap(), ["\u{1}b"], "{transport}");
        set_int_opt(publisher, ZMQ_XPUB_MANUAL_LAST_VALUE, 0);
        send(publisher, &["a, newer"]);
        for subscriber in subscribers {
            assert_eq!(recv(subscriber).unwrap(), ["a, newer"], "{transport}");
        }
    }
}

#[test]
fn a_manual_pub_cannot_subscribe_its_peers() {
    let mut sockets = Sockets::new();
    let publisher = sockets.open(ZMQ_PUB);
    set_int_opt(publisher, ZMQ_XPUB_MANUAL, 1);
    let subscriber = sockets.open(ZMQ_XSUB);
    connect(subscriber, &bind(publisher, "inproc://manual-pub"));
    send(subscriber, &[SUBSCRIBE_A]);
    set_bytes_opt(publisher, ZMQ_SUBSCRIBE, b"a").unwrap();
    send(publisher, &["a"]);
    set_int_opt(subscriber, ZMQ_RCVTIMEO, 20);
    assert_eq!(recv(subscriber), Err(libc::EAGAIN));
}
