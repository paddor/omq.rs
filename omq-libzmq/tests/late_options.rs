//! Options set after the first bind or connect. Some apply at once, the others
//! to the endpoints that follow.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::net::TcpListener;
use std::time::{Duration, Instant};

use helpers::{set_int_opt, set_rcvtimeo};
use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_getsockopt,
    zmq_recv, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_XPUB: i32 = 9;
const ZMQ_PEER: i32 = 19;

const ZMQ_ROUTING_ID: i32 = 5;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_UNSUBSCRIBE: i32 = 7;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RECONNECT_IVL: i32 = 18;
const ZMQ_MAXMSGSIZE: i32 = 22;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_IMMEDIATE: i32 = 39;
const ZMQ_XPUB_VERBOSE: i32 = 40;
const ZMQ_PROBE_ROUTER: i32 = 51;
const ZMQ_CONFLATE: i32 = 54;
const ZMQ_ROUTER_HANDOVER: i32 = 56;
const ZMQ_XPUB_NODROP: i32 = 69;
const ZMQ_XPUB_VERBOSER: i32 = 78;
const OMQ_ON_MUTE: i32 = 1004;
const OMQ_WORKLOAD_PROFILE: i32 = 1008;

const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;

const TIMEOUT_MS: i32 = 5000;

/// A context with its sockets, which it closes in the end.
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

    fn socket(&mut self, kind: i32) -> *mut c_void {
        let socket = zmq_socket(self.ctx, kind);
        assert!(!socket.is_null());
        set_int_opt(socket, ZMQ_LINGER, 0);
        set_rcvtimeo(socket, TIMEOUT_MS);
        self.open.push(socket);
        socket
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        for socket in self.open.drain(..) {
            zmq_close(socket);
        }
        zmq_ctx_term(self.ctx);
    }
}

/// Bind to a free TCP port, or to `endpoint` as it is.
fn bind(socket: *mut c_void, endpoint: &CStr) -> CString {
    if endpoint == c"tcp" {
        return helpers::bind_random_tcp(socket);
    }

    assert_eq!(zmq_bind(socket, endpoint.as_ptr()), 0);
    endpoint.to_owned()
}

fn connect(socket: *mut c_void, endpoint: &CStr) {
    let connected = zmq_connect(socket, endpoint.as_ptr());
    assert_eq!(connected, 0, "errno {}", zmq_errno());
}

fn set_bytes(socket: *mut c_void, option: i32, value: &[u8]) {
    let set = zmq_setsockopt(socket, option, value.as_ptr().cast(), value.len());
    assert_eq!(set, 0, "errno {}", zmq_errno());
}

fn int_opt(socket: *mut c_void, option: i32) -> i32 {
    let (mut value, mut size) = (0_i32, 4);
    let value_ptr = (&raw mut value).cast();
    assert_eq!(zmq_getsockopt(socket, option, value_ptr, &raw mut size), 0);
    value
}

fn send(socket: *mut c_void, body: &[u8]) -> Result<(), i32> {
    let sent = zmq_send(socket, body.as_ptr().cast(), body.len(), ZMQ_DONTWAIT);
    if sent < 0 { Err(zmq_errno()) } else { Ok(()) }
}

/// The first bytes of the next message part.
fn receive(socket: *mut c_void) -> Result<Vec<u8>, i32> {
    let mut buffer = vec![0; 256];
    let size = zmq_recv(socket, buffer.as_mut_ptr().cast(), buffer.len(), 0);
    let size = usize::try_from(size).map_err(|_| zmq_errno())?;
    buffer.truncate(size);
    Ok(buffer)
}

/// A publisher with a subscriber that does not read yet.
fn slow_subscriber(sockets: &mut Sockets, endpoint: &CStr) -> (*mut c_void, *mut c_void) {
    let publisher = sockets.socket(ZMQ_XPUB);
    set_int_opt(publisher, ZMQ_SNDHWM, 8);
    let endpoint = bind(publisher, endpoint);

    let subscriber = sockets.socket(ZMQ_SUB);
    set_int_opt(subscriber, ZMQ_RCVHWM, 8);
    set_bytes(subscriber, ZMQ_SUBSCRIBE, b"");
    connect(subscriber, &endpoint);
    assert_eq!(receive(publisher).unwrap(), [1]);

    (publisher, subscriber)
}

/// Publish a numbered message that fills the queues soon.
fn publish(publisher: *mut c_void, number: u32) -> Result<(), i32> {
    let mut body = vec![0; 64 * 1024];
    body[..4].copy_from_slice(&number.to_le_bytes());
    send(publisher, &body)
}

/// Publish until a subscriber without space holds back the publisher.
fn fill(publisher: *mut c_void) {
    let full = (0..5000).any(|_| {
        std::thread::sleep(Duration::from_millis(1));
        publish(publisher, 0).is_err()
    });
    assert!(full);
}

fn receive_number(subscriber: *mut c_void) -> u32 {
    let body = receive(subscriber).unwrap();
    u32::from_le_bytes(body[..4].try_into().unwrap())
}

/// The subscriber is full, and lost messages, when the option comes. The
/// publisher waits for it from then on, and loses nothing more.
#[test]
fn nodrop_after_the_bind_holds_back_the_publisher() {
    const LOSSY: u32 = 400;
    const END: u32 = LOSSY + 200;

    for endpoint in [c"tcp", c"inproc://late-nodrop"] {
        let mut sockets = Sockets::new();
        let (publisher, subscriber) = slow_subscriber(&mut sockets, endpoint);
        for number in 0..LOSSY {
            assert_eq!(publish(publisher, number), Ok(()), "{endpoint:?}");
            // For the IO thread, to fill the queues behind the first one, too.
            if number % 8 == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        set_int_opt(publisher, ZMQ_XPUB_NODROP, 1);
        let mut next = LOSSY;
        let mut expected = LOSSY;
        while expected < END {
            if next < END && publish(publisher, next).is_ok() {
                next += 1;
                continue;
            }

            let got = receive_number(subscriber);
            assert!(got < LOSSY || got == expected, "{endpoint:?}: {got}");
            expected += u32::from(got == expected);
        }

        // Messages for a full subscriber are lost again without the option.
        set_int_opt(publisher, ZMQ_XPUB_NODROP, 0);
        for number in 0..LOSSY {
            assert_eq!(publish(publisher, number), Ok(()), "{endpoint:?}");
        }
    }
}

/// One subscriber never reads and holds back the publisher, until the option
/// is off again. The other one gets messages from then on.
#[test]
fn without_nodrop_a_full_subscriber_holds_back_nobody() {
    for endpoint in [c"tcp", c"inproc://late-lossy"] {
        let mut sockets = Sockets::new();
        let (publisher, _full) = slow_subscriber(&mut sockets, endpoint);
        set_int_opt(publisher, ZMQ_XPUB_NODROP, 1);
        fill(publisher);

        let reader = sockets.socket(ZMQ_SUB);
        set_bytes(reader, ZMQ_SUBSCRIBE, b"news");
        connect(reader, &helpers::last_endpoint(publisher));
        assert_eq!(receive(publisher).unwrap(), b"\x01news");
        fill(publisher);

        set_int_opt(publisher, ZMQ_XPUB_NODROP, 0);
        set_rcvtimeo(reader, 20);
        let got = (0..250).find_map(|_| {
            assert_eq!(send(publisher, b"news"), Ok(()));
            receive(reader).ok()
        });
        assert_eq!(got.as_deref(), Some(&b"news"[..]), "{endpoint:?}");
    }
}

/// Send `body` to `peer` without waiting.
fn route(router: *mut c_void, peer: &[u8], body: &[u8]) -> Result<(), i32> {
    let flags = ZMQ_DONTWAIT | ZMQ_SNDMORE;
    let sent = zmq_send(router, peer.as_ptr().cast(), peer.len(), flags);
    if sent < 0 {
        return Err(zmq_errno());
    }
    send(router, body)
}

/// A ROUTER that is not mandatory loses what it cannot send.
#[test]
fn router_mandatory_after_the_bind_reports_lost_messages() {
    for endpoint in [c"tcp", c"inproc://late-mandatory"] {
        let mut sockets = Sockets::new();
        let router = sockets.socket(ZMQ_ROUTER);
        set_int_opt(router, ZMQ_SNDHWM, 8);
        let endpoint = bind(router, endpoint);
        let full = sockets.socket(ZMQ_DEALER);
        set_bytes(full, ZMQ_ROUTING_ID, b"full");
        set_int_opt(full, ZMQ_RCVHWM, 8);
        connect(full, &endpoint);
        send(full, b"hello").unwrap();
        assert_eq!(receive(router).unwrap(), b"full");
        assert_eq!(receive(router).unwrap(), b"hello");

        let body = vec![0; 64 * 1024];
        let flood = || (0..400).find_map(|_| route(router, b"full", &body).err());
        assert_eq!(route(router, b"none", b"lost"), Ok(()), "{endpoint:?}");
        assert_eq!(flood(), None, "{endpoint:?}");

        set_int_opt(router, ZMQ_ROUTER_MANDATORY, 1);
        let unknown = route(router, b"none", b"lost");
        assert_eq!(unknown, Err(libc::EHOSTUNREACH), "{endpoint:?}");
        assert_eq!(flood(), Some(libc::EAGAIN), "{endpoint:?}");

        set_int_opt(router, ZMQ_ROUTER_MANDATORY, 0);
        assert_eq!(route(router, b"none", b"lost"), Ok(()), "{endpoint:?}");
        assert_eq!(flood(), None, "{endpoint:?}");
    }
}

/// Without the option, only the first subscriber of a topic is reported.
#[test]
fn xpub_verbose_after_the_bind_reports_each_subscriber() {
    for endpoint in [c"tcp", c"inproc://late-verbose"] {
        let mut sockets = Sockets::new();
        let publisher = sockets.socket(ZMQ_XPUB);
        let endpoint = bind(publisher, endpoint);
        let mut subscribe = |topic: &[u8]| {
            let subscriber = sockets.socket(ZMQ_SUB);
            set_bytes(subscriber, ZMQ_SUBSCRIBE, topic);
            connect(subscriber, &endpoint);
            subscriber
        };

        subscribe(b"a");
        assert_eq!(receive(publisher).unwrap(), b"\x01a", "{endpoint:?}");

        set_int_opt(publisher, ZMQ_XPUB_VERBOSE, 1);
        subscribe(b"a");
        assert_eq!(receive(publisher).unwrap(), b"\x01a", "{endpoint:?}");

        set_int_opt(publisher, ZMQ_XPUB_VERBOSER, 1);
        let subscriber = subscribe(b"a");
        assert_eq!(receive(publisher).unwrap(), b"\x01a", "{endpoint:?}");
        set_bytes(subscriber, ZMQ_UNSUBSCRIBE, b"a");
        assert_eq!(receive(publisher).unwrap(), b"\x00a", "{endpoint:?}");

        set_int_opt(publisher, ZMQ_XPUB_VERBOSE, 0);
        let subscriber = subscribe(b"a");
        set_bytes(subscriber, ZMQ_SUBSCRIBE, b"b");
        assert_eq!(receive(publisher).unwrap(), b"\x01b", "{endpoint:?}");
    }
}

/// A peer learns of the connection by an empty message.
#[test]
fn probe_router_after_the_bind_greets_accepted_peers() {
    for endpoint in [c"tcp", c"inproc://late-probe"] {
        let mut sockets = Sockets::new();
        let router = sockets.socket(ZMQ_ROUTER);
        let endpoint = bind(router, endpoint);
        set_int_opt(router, ZMQ_PROBE_ROUTER, 1);

        let dealer = sockets.socket(ZMQ_DEALER);
        connect(dealer, &endpoint);
        assert_eq!(receive(dealer).unwrap(), b"", "{endpoint:?}");
    }
}

#[test]
fn router_handover_after_the_bind_decides_about_a_taken_identity() {
    for endpoint in [c"tcp", c"inproc://late-handover"] {
        let mut sockets = Sockets::new();
        let router = sockets.socket(ZMQ_ROUTER);
        let endpoint = bind(router, endpoint);
        let mut client = |body: &[u8]| {
            let dealer = sockets.socket(ZMQ_DEALER);
            set_bytes(dealer, ZMQ_ROUTING_ID, b"same");
            connect(dealer, &endpoint);
            // The refused client may be without a route already.
            let _ = send(dealer, body);
        };

        client(b"first");
        assert_eq!(receive(router).unwrap(), b"same", "{endpoint:?}");
        assert_eq!(receive(router).unwrap(), b"first", "{endpoint:?}");

        set_int_opt(router, ZMQ_ROUTER_HANDOVER, 0);
        set_rcvtimeo(router, 100);
        client(b"refused");
        assert_eq!(receive(router), Err(libc::EAGAIN), "{endpoint:?}");
    }
}

/// How many messages the socket takes until it is full.
fn accepted(socket: *mut c_void) -> usize {
    let taken = (0..5000).take_while(|_| send(socket, b"x").is_ok()).count();
    assert_eq!(zmq_errno(), libc::EAGAIN);
    taken
}

/// A TCP port that nobody listens on, as an endpoint.
fn refused_endpoint() -> CString {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
    CString::new(format!("tcp://{}", port.unwrap())).unwrap()
}

/// The first endpoint keeps the limit that it began with.
#[test]
fn message_limit_between_two_binds_holds_for_the_second() {
    let mut sockets = Sockets::new();
    let pull = sockets.socket(ZMQ_PULL);
    let first = bind(pull, c"tcp");
    set_bytes(pull, ZMQ_MAXMSGSIZE, &10_i64.to_ne_bytes());
    let second = bind(pull, c"tcp");

    let mut send_large = |endpoint: &CStr| {
        let push = sockets.socket(ZMQ_PUSH);
        connect(push, endpoint);
        send(push, &[b'x'; 100]).unwrap();
    };
    set_rcvtimeo(pull, 100);
    send_large(&second);
    assert_eq!(receive(pull), Err(libc::EAGAIN));

    set_rcvtimeo(pull, TIMEOUT_MS);
    send_large(&first);
    assert_eq!(receive(pull).unwrap().len(), 100);
}

/// A PEER that sets no limit has one of 16 MiB at each endpoint.
#[test]
fn a_peer_socket_keeps_its_default_message_limit() {
    const MIB: usize = 1 << 20;

    let mut sockets = Sockets::new();
    let receiver = sockets.socket(ZMQ_PEER);
    set_bytes(receiver, ZMQ_ROUTING_ID, b"receiver");
    let endpoint = bind(receiver, c"tcp");
    let sender = sockets.socket(ZMQ_PEER);
    let limit = i64::try_from(32 * MIB).unwrap();
    set_bytes(sender, ZMQ_MAXMSGSIZE, &limit.to_ne_bytes());
    connect(sender, &endpoint);

    // Until it is connected, a message may get lost.
    set_rcvtimeo(receiver, 20);
    let deadline = Instant::now() + Duration::from_secs(5);
    let deliver = |body: &[u8]| {
        while receive(receiver).is_err() {
            assert!(Instant::now() < deadline);
            let _ = route(sender, b"receiver", body);
        }
        receive(receiver).unwrap()
    };
    assert_eq!(deliver(b"first"), b"first");
    route(sender, b"receiver", &vec![0; 17 * MIB]).unwrap();

    // The receiver ends the connection, and the sender comes back.
    let next = std::iter::repeat_with(|| deliver(b"small")).find(|body| body != b"first");
    assert_eq!(next.unwrap(), b"small");
}

#[test]
fn send_hwm_after_the_bind_sizes_the_queue_of_each_later_connect() {
    for kind in [ZMQ_PUSH, ZMQ_DEALER, ZMQ_PAIR] {
        let mut sockets = Sockets::new();
        let sender = sockets.socket(kind);
        bind(sender, c"inproc://late-send-hwm");
        set_int_opt(sender, ZMQ_SNDHWM, 4);
        connect(sender, &refused_endpoint());
        assert_eq!(accepted(sender), 4, "type {kind}");

        // A PAIR takes no second peer.
        if kind != ZMQ_PAIR {
            set_int_opt(sender, ZMQ_SNDHWM, 16);
            connect(sender, &refused_endpoint());
            assert_eq!(accepted(sender), 16, "type {kind}");
        }
    }
}

/// Large messages leave no room for more than a few outside of the queues.
#[test]
fn receive_hwm_between_two_binds_sizes_the_queues_of_the_second() {
    for (receiver, sender) in [(ZMQ_PULL, ZMQ_PUSH), (ZMQ_PAIR, ZMQ_PAIR)] {
        let mut sockets = Sockets::new();
        let socket = sockets.socket(receiver);
        bind(socket, c"inproc://late-receive-hwm");
        set_int_opt(socket, ZMQ_RCVHWM, 4);

        bind(socket, c"inproc://late-receive-hwm-2");
        let peer = sockets.socket(sender);
        set_int_opt(peer, ZMQ_SNDHWM, 4);
        connect(peer, c"inproc://late-receive-hwm-2");
        assert_eq!(accepted(peer), 8, "type {receiver}");
    }
}

#[test]
fn routing_id_after_the_bind_names_the_next_connections() {
    for endpoint in [c"tcp", c"inproc://late-routing-id"] {
        let mut sockets = Sockets::new();
        let router = sockets.socket(ZMQ_ROUTER);
        let endpoint = bind(router, endpoint);
        let dealer = sockets.socket(ZMQ_DEALER);
        bind(dealer, c"inproc://late-routing-id-dealer");

        set_bytes(dealer, ZMQ_ROUTING_ID, b"late");
        connect(dealer, &endpoint);
        send(dealer, b"hello").unwrap();
        assert_eq!(receive(router).unwrap(), b"late", "{endpoint:?}");
    }
}

/// Each connect goes by the value that it found.
#[test]
fn immediate_after_the_bind_holds_for_later_connects() {
    let mut sockets = Sockets::new();
    let push = sockets.socket(ZMQ_PUSH);
    bind(push, c"inproc://late-immediate");
    set_int_opt(push, ZMQ_SNDHWM, 4);

    set_int_opt(push, ZMQ_IMMEDIATE, 1);
    connect(push, &refused_endpoint());
    assert_eq!(accepted(push), 0);

    set_int_opt(push, ZMQ_IMMEDIATE, 0);
    connect(push, &refused_endpoint());
    assert_eq!(accepted(push), 4);

    set_int_opt(push, ZMQ_IMMEDIATE, 1);
    connect(push, &refused_endpoint());
    assert_eq!(accepted(push), 0);
}

/// Hang up on each connection, until `listener` had `count` of them.
fn hang_up(listener: &TcpListener, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut accepted = 0;
    while accepted < count {
        assert!(Instant::now() < deadline, "{accepted} of {count}");
        match listener.accept() {
            Ok(_) => accepted += 1,
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

/// The first connect goes on with its own interval.
#[test]
fn reconnect_interval_between_two_connects_holds_for_the_second() {
    let listen = || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
        (listener, CString::new(endpoint).unwrap())
    };
    let (first, first_endpoint) = listen();
    let (second, second_endpoint) = listen();

    let mut sockets = Sockets::new();
    let push = sockets.socket(ZMQ_PUSH);
    set_int_opt(push, ZMQ_RECONNECT_IVL, 10);
    connect(push, &first_endpoint);
    set_int_opt(push, ZMQ_RECONNECT_IVL, -1);
    connect(push, &second_endpoint);

    hang_up(&second, 1);
    hang_up(&first, 6);
    assert!(second.accept().is_err());
}

/// The endpoints share the queues that these options shape. A change that could
/// not apply is an error, and the old value reads back.
#[test]
fn options_of_shared_queues_cannot_change_after_the_bind() {
    for (kind, option, value) in [
        (ZMQ_PULL, ZMQ_CONFLATE, 1),
        (ZMQ_PULL, OMQ_WORKLOAD_PROFILE, 1),
        (ZMQ_PUSH, OMQ_ON_MUTE, 1),
    ] {
        let mut sockets = Sockets::new();
        let socket = sockets.socket(kind);
        let before = int_opt(socket, option);
        bind(socket, c"tcp");

        let set = |value: i32| zmq_setsockopt(socket, option, (&raw const value).cast(), 4);
        assert_eq!(set(value), -1, "option {option}");
        assert_eq!(zmq_errno(), libc::EBUSY, "option {option}");
        assert_eq!(int_opt(socket, option), before, "option {option}");
        assert_eq!(set(before), 0, "option {option}");
    }

    // No effect on a ROUTER at any time, as in libzmq.
    let mut sockets = Sockets::new();
    let router = sockets.socket(ZMQ_ROUTER);
    bind(router, c"tcp");
    set_int_opt(router, ZMQ_CONFLATE, 1);
}
