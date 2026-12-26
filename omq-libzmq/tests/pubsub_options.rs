//! Options of the publish/subscribe sockets.

mod helpers;

use std::ffi::{CString, c_void};

use helpers::{get_int_opt, set_bytes_opt, set_int_opt};
use omq_zmq::{zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_socket};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_UNSUBSCRIBE: i32 = 7;
const ZMQ_LINGER: i32 = 17;
const ZMQ_TOPICS_COUNT: i32 = 116;

/// A context and its sockets, closed in the right order.
struct Sockets {
    ctx: *mut c_void,
    open: Vec<*mut c_void>,
}

impl Sockets {
    fn new() -> Self {
        Self {
            ctx: zmq_ctx_new(),
            open: Vec::new(),
        }
    }

    fn open(&mut self, socket_type: i32) -> *mut c_void {
        let sock = zmq_socket(self.ctx, socket_type);
        assert!(!sock.is_null());
        set_int_opt(sock, ZMQ_LINGER, 0);
        helpers::set_timeouts(sock, 5000);
        self.open.push(sock);
        sock
    }

    /// A bound publisher and subscribers that are connected to it over inproc.
    /// A subscribe on them returns once the publisher knows of it.
    fn publisher<const N: usize>(
        &mut self,
        publisher: i32,
        subscriber: i32,
    ) -> (*mut c_void, [*mut c_void; N]) {
        let endpoint = CString::new("inproc://publisher").unwrap();
        let publisher = self.open(publisher);
        assert_eq!(zmq_bind(publisher, endpoint.as_ptr()), 0);
        let subscribers = std::array::from_fn(|_| {
            let sub = self.open(subscriber);
            assert_eq!(zmq_connect(sub, endpoint.as_ptr()), 0);
            sub
        });
        (publisher, subscribers)
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        for sock in self.open.drain(..) {
            zmq_close(sock);
        }
        zmq_ctx_term(self.ctx);
    }
}

#[test]
fn a_publisher_counts_the_topics_of_all_subscribers() {
    for publisher in [ZMQ_PUB, ZMQ_XPUB] {
        let mut sockets = Sockets::new();
        let (publisher, [one, two]) = sockets.publisher(publisher, ZMQ_SUB);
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
    let endpoint = CString::new("inproc://subscriber").unwrap();
    assert_eq!(zmq_bind(sub, endpoint.as_ptr()), 0);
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
