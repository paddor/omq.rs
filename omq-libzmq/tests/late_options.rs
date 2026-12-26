//! Options set after the first bind or connect. Some apply at once, the others
//! to the endpoints that follow.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::time::Duration;

use helpers::{set_int_opt, set_rcvtimeo};
use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_recv, zmq_send,
    zmq_setsockopt, zmq_socket,
};

const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_XPUB: i32 = 9;

const ZMQ_ROUTING_ID: i32 = 5;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_XPUB_NODROP: i32 = 69;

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

fn subscribe_all(socket: *mut c_void) {
    let set = zmq_setsockopt(socket, ZMQ_SUBSCRIBE, std::ptr::null(), 0);
    assert_eq!(set, 0);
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
    subscribe_all(subscriber);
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
        let set = zmq_setsockopt(reader, ZMQ_SUBSCRIBE, c"news".as_ptr().cast(), 4);
        assert_eq!(set, 0);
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
        let set = zmq_setsockopt(full, ZMQ_ROUTING_ID, c"full".as_ptr().cast(), 4);
        assert_eq!(set, 0);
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
