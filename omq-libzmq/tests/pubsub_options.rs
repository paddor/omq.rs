//! Options of the publish/subscribe sockets.

mod helpers;
mod sockets;

use std::ffi::c_void;

use helpers::{get_int_opt, set_bytes_opt};
use sockets::{Sockets, bind, connect, recv, send};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_UNSUBSCRIBE: i32 = 7;
const ZMQ_XPUB_WELCOME_MSG: i32 = 72;
const ZMQ_TOPICS_COUNT: i32 = 116;

/// A bound publisher and subscribers that are connected to it over inproc. A
/// subscribe on them returns once the publisher knows of it.
fn publisher<const N: usize>(
    sockets: &mut Sockets,
    publisher: i32,
    subscriber: i32,
) -> (*mut c_void, [*mut c_void; N]) {
    let publisher = sockets.open(publisher);
    bind(publisher, "inproc://publisher");
    let subscribers = std::array::from_fn(|_| {
        let sub = sockets.open(subscriber);
        connect(sub, "inproc://publisher");
        sub
    });
    (publisher, subscribers)
}

#[test]
fn a_publisher_counts_the_topics_of_all_subscribers() {
    for socket_type in [ZMQ_PUB, ZMQ_XPUB] {
        let mut sockets = Sockets::new();
        let (publisher, [one, two]) = publisher(&mut sockets, socket_type, ZMQ_SUB);
        assert_eq!(get_int_opt(publisher, ZMQ_TOPICS_COUNT), Ok(0));

        set_bytes_opt(one, ZMQ_SUBSCRIBE, b"A").unwrap();
        set_bytes_opt(two, ZMQ_SUBSCRIBE, b"A").unwrap();
        set_bytes_opt(two, ZMQ_SUBSCRIBE, b"AB").unwrap();
        assert_eq!(get_int_opt(publisher, ZMQ_TOPICS_COUNT), Ok(2));

        set_bytes_opt(one, ZMQ_UNSUBSCRIBE, b"A").unwrap();
        assert_eq!(get_int_opt(publisher, ZMQ_TOPICS_COUNT), Ok(2));
        set_bytes_opt(two, ZMQ_UNSUBSCRIBE, b"A").unwrap();
        assert_eq!(get_int_opt(publisher, ZMQ_TOPICS_COUNT), Ok(1));
    }
}

#[test]
fn a_subscriber_counts_its_topics() {
    let mut sockets = Sockets::new();
    let sub = sockets.open(ZMQ_SUB);
    for (option, topic, count) in [
        (ZMQ_SUBSCRIBE, "A", 1),
        (ZMQ_SUBSCRIBE, "A", 1),
        (ZMQ_SUBSCRIBE, "B", 2),
        (ZMQ_UNSUBSCRIBE, "A", 2),
        (ZMQ_UNSUBSCRIBE, "A", 1),
        (ZMQ_UNSUBSCRIBE, "unknown", 1),
    ] {
        set_bytes_opt(sub, option, topic.as_bytes()).unwrap();
        assert_eq!(get_int_opt(sub, ZMQ_TOPICS_COUNT), Ok(count), "{topic}");
    }

    // The same once there is an endpoint.
    bind(sub, "inproc://subscriber");
    assert_eq!(get_int_opt(sub, ZMQ_TOPICS_COUNT), Ok(1));
    set_bytes_opt(sub, ZMQ_SUBSCRIBE, b"C").unwrap();
    assert_eq!(get_int_opt(sub, ZMQ_TOPICS_COUNT), Ok(2));

    let xsub = sockets.open(ZMQ_XSUB);
    assert_eq!(get_int_opt(xsub, ZMQ_TOPICS_COUNT), Ok(0));
    let rc = omq_zmq::zmq_send(xsub, b"\x01A".as_ptr().cast(), 2, 0);
    assert_eq!(rc, 2);
    assert_eq!(get_int_opt(xsub, ZMQ_TOPICS_COUNT), Ok(1));

    let dealer = sockets.open(ZMQ_DEALER);
    assert_eq!(get_int_opt(dealer, ZMQ_TOPICS_COUNT), Err(libc::EINVAL));
}

/// Wait until `publisher` counts `count` topics.
fn wait_for_topics(publisher: *mut c_void, count: i32) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while get_int_opt(publisher, ZMQ_TOPICS_COUNT) != Ok(count) {
        assert!(std::time::Instant::now() < deadline, "no subscription");
        std::thread::yield_now();
    }
}

#[test]
fn a_publisher_welcomes_new_subscribers() {
    for (publisher, transport) in [
        (ZMQ_PUB, "tcp://127.0.0.1:0"),
        (ZMQ_XPUB, "tcp://127.0.0.1:0"),
        (ZMQ_XPUB, "ws://127.0.0.1:0"),
        (ZMQ_PUB, "inproc://welcome"),
    ] {
        let mut sockets = Sockets::new();
        let publisher = sockets.open(publisher);
        let endpoint = bind(publisher, transport);
        set_bytes_opt(publisher, ZMQ_XPUB_WELCOME_MSG, b"welcome").unwrap();

        let sub = sockets.open(ZMQ_SUB);
        set_bytes_opt(sub, ZMQ_SUBSCRIBE, b"news").unwrap();
        connect(sub, &endpoint);
        wait_for_topics(publisher, 1);
        // The filter of the SUB still applies.
        send(publisher, &["news 1"]);
        assert_eq!(recv(sub).unwrap(), ["news 1"], "{transport}");
        set_bytes_opt(sub, ZMQ_SUBSCRIBE, b"wel").unwrap();
        assert_eq!(recv(sub).unwrap(), ["welcome"], "{transport}");
        // Only the first time.
        set_bytes_opt(sub, ZMQ_SUBSCRIBE, b"").unwrap();
        wait_for_topics(publisher, 3);
        send(publisher, &["news 2"]);
        assert_eq!(recv(sub).unwrap(), ["news 2"], "{transport}");

        // An XSUB has no filter.
        let xsub = sockets.open(ZMQ_XSUB);
        connect(xsub, &endpoint);
        assert_eq!(recv(xsub).unwrap(), ["welcome"], "{transport}");

        set_bytes_opt(publisher, ZMQ_XPUB_WELCOME_MSG, b"").unwrap();
        let late = sockets.open(ZMQ_SUB);
        set_bytes_opt(late, ZMQ_SUBSCRIBE, b"welcome to all").unwrap();
        connect(late, &endpoint);
        wait_for_topics(publisher, 4);
        send(publisher, &["welcome to all of you"]);
        assert_eq!(recv(late).unwrap(), ["welcome to all of you"]);
    }
}
