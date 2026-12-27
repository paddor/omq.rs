//! Request/reply state belongs to application receive, not receive relays.

mod helpers;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_poll, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket,
};
use std::ffi::{CString, c_void};

const ZMQ_EFSM: i32 = 156_384_763;

#[cfg(unix)]
type PollFd = i32;

#[cfg(windows)]
type PollFd = usize;

#[repr(C)]
struct PollItem {
    socket: *mut c_void,
    fd: PollFd,
    events: i16,
    revents: i16,
}

struct Sockets {
    context: *mut c_void,
    sockets: Vec<*mut c_void>,
}

impl Sockets {
    fn new() -> Self {
        Self {
            context: zmq_ctx_new(),
            sockets: Vec::new(),
        }
    }

    fn socket(&mut self, kind: i32) -> *mut c_void {
        let socket = zmq_socket(self.context, kind);
        assert!(!socket.is_null());

        for (option, value) in [(17, 0_i32), (27, 1000), (28, 1000)] {
            assert_eq!(
                zmq_setsockopt(socket, option, (&raw const value).cast(), size_of::<i32>()),
                0
            );
        }

        self.sockets.push(socket);
        socket
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        for socket in self.sockets.drain(..) {
            zmq_close(socket);
        }

        zmq_ctx_term(self.context);
    }
}

fn send(socket: *mut c_void, data: &[u8]) {
    assert_eq!(
        zmq_send(socket, data.as_ptr().cast(), data.len(), 0),
        i32::try_from(data.len()).unwrap(),
        "send errno={}",
        zmq_errno()
    );
}

fn recv(socket: *mut c_void) -> Vec<u8> {
    let mut buffer = [0_u8; 64];
    let length = zmq_recv(socket, buffer.as_mut_ptr().cast(), buffer.len(), 0);
    assert!(length >= 0, "recv errno={}", zmq_errno());

    buffer[..usize::try_from(length).unwrap()].to_vec()
}

fn readable(socket: *mut c_void) {
    let mut item = PollItem {
        socket,
        fd: PollFd::MAX,
        events: 1,
        revents: 0,
    };
    assert_eq!(zmq_poll((&raw mut item).cast(), 1, 1000), 1);
    assert_ne!(item.revents & 1, 0);
}

fn bind(socket: *mut c_void, transport: &str) -> CString {
    if transport == "tcp" {
        return helpers::bind_random_tcp(socket);
    }

    let endpoint = if transport == "ipc" {
        format!("ipc:///tmp/omq-rep-admission-{}.sock", std::process::id())
    } else {
        "inproc://rep-admission".to_owned()
    };

    let endpoint = CString::new(endpoint).unwrap();
    assert_eq!(zmq_bind(socket, endpoint.as_ptr()), 0);
    endpoint
}

fn rep_route_is_admitted_at_application_receive(transport: &str, second_transport: &str) {
    let mut sockets = Sockets::new();
    let rep = sockets.socket(4);
    let first = sockets.socket(3);
    let second = sockets.socket(3);
    let endpoint = bind(rep, transport);
    assert_eq!(zmq_connect(first, endpoint.as_ptr()), 0);

    let second_endpoint = if second_transport == transport {
        endpoint
    } else {
        bind(rep, second_transport)
    };

    assert_eq!(zmq_connect(second, second_endpoint.as_ptr()), 0);
    send(first, b"first");
    assert_eq!(recv(rep), b"first");

    send(second, b"second");
    // The second request reaches the C receive queue before the reply. It is no
    // input until then.
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(!poll_in(rep, 0));

    send(rep, b"reply-first");
    assert_eq!(recv(first), b"reply-first");
    assert_eq!(recv(rep), b"second");
    send(rep, b"reply-second");
    assert_eq!(recv(second), b"reply-second");
}

#[test]
fn rep_admission_inproc() {
    rep_route_is_admitted_at_application_receive("inproc", "inproc");
}

#[test]
fn rep_admission_tcp() {
    rep_route_is_admitted_at_application_receive("tcp", "tcp");
}

#[cfg(unix)]
#[test]
fn rep_admission_ipc() {
    rep_route_is_admitted_at_application_receive("ipc", "ipc");
}

#[test]
fn req_reply_does_not_advance_fsm_before_application_receive() {
    let mut sockets = Sockets::new();
    let rep = sockets.socket(4);
    let req = sockets.socket(3);
    let endpoint = bind(rep, "inproc");
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);

    send(req, b"request");
    assert_eq!(recv(rep), b"request");
    send(rep, b"reply");
    readable(req);

    assert_eq!(zmq_send(req, b"early".as_ptr().cast(), 5, 1), -1);
    assert_eq!(zmq_errno(), ZMQ_EFSM);
    assert_eq!(recv(req), b"reply");

    send(req, b"next");
    assert_eq!(recv(rep), b"next");
}

#[test]
fn rep_admission_mixed_inproc_tcp() {
    rep_route_is_admitted_at_application_receive("inproc", "tcp");
    rep_route_is_admitted_at_application_receive("tcp", "inproc");
}

fn send_parts(socket: *mut c_void, parts: &[&[u8]]) {
    for (index, part) in parts.iter().enumerate() {
        assert_eq!(
            zmq_send(
                socket,
                part.as_ptr().cast(),
                part.len(),
                i32::from(index + 1 < parts.len()) * 2
            ),
            i32::try_from(part.len()).unwrap()
        );
    }
}

fn recv_parts(socket: *mut c_void) -> Vec<Vec<u8>> {
    let mut parts = Vec::new();
    loop {
        parts.push(recv(socket));
        let mut more = 0_i32;
        let mut size = size_of::<i32>();
        assert_eq!(
            omq_zmq::zmq_getsockopt(socket, 13, (&raw mut more).cast(), &raw mut size),
            0
        );

        if more == 0 {
            return parts;
        }
    }
}

fn rep_multipart_and_malformed(transport: &str) {
    let mut sockets = Sockets::new();
    let rep = sockets.socket(4);
    let dealer = sockets.socket(5);
    let endpoint = bind(rep, transport);
    assert_eq!(zmq_connect(dealer, endpoint.as_ptr()), 0);

    send(dealer, b"no-delimiter");
    send_parts(dealer, &[b"outer", b"inner", b"", b"", b"body"]);

    assert_eq!(recv(rep), b"");
    assert_eq!(zmq_send(rep, b"early".as_ptr().cast(), 5, 1), -1);
    assert_eq!(zmq_errno(), ZMQ_EFSM);
    assert_eq!(recv(rep), b"body");
    send_parts(rep, &[b"", b"reply"]);

    assert_eq!(
        recv_parts(dealer),
        [
            b"outer".to_vec(),
            b"inner".to_vec(),
            b"".to_vec(),
            b"".to_vec(),
            b"reply".to_vec()
        ]
    );
}

#[test]
fn rep_envelope_multipart_and_malformed_inproc() {
    rep_multipart_and_malformed("inproc");
}

#[test]
fn rep_envelope_multipart_and_malformed_tcp() {
    rep_multipart_and_malformed("tcp");
}

fn req_malformed_reply(transport: &str) {
    let mut sockets = Sockets::new();
    let router = sockets.socket(6);
    let req = sockets.socket(3);
    let endpoint = bind(router, transport);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);

    send(req, b"request");
    let request = recv_parts(router);
    assert_eq!(request.len(), 3);

    send_parts(router, &[&request[0], b"missing-delimiter"]);
    readable(req);
    let mut buffer = [0_u8; 64];
    assert_eq!(
        zmq_recv(req, buffer.as_mut_ptr().cast(), buffer.len(), 1),
        -1
    );
    assert_eq!(zmq_errno(), libc::EAGAIN);
    assert_eq!(zmq_send(req, b"early".as_ptr().cast(), 5, 1), -1);
    assert_eq!(zmq_errno(), ZMQ_EFSM);

    send_parts(router, &[&request[0], b"", b"", b"reply"]);
    assert_eq!(recv(req), b"");
    assert_eq!(zmq_send(req, b"early".as_ptr().cast(), 5, 1), -1);
    assert_eq!(zmq_errno(), ZMQ_EFSM);
    assert_eq!(recv(req), b"reply");

    send(req, b"next");
    assert_eq!(recv_parts(router)[2], b"next");
}

#[test]
fn req_delimiter_and_multipart_inproc() {
    req_malformed_reply("inproc");
}

#[test]
fn req_delimiter_and_multipart_tcp() {
    req_malformed_reply("tcp");
}

#[test]
fn fallback_disconnect_does_not_replace_a_live_direct_receive_ring() {
    let mut sockets = Sockets::new();
    let pull = sockets.socket(7);
    let first = sockets.socket(8);
    let second = sockets.socket(8);
    let endpoint = bind(pull, "inproc");

    assert_eq!(zmq_connect(first, endpoint.as_ptr()), 0);
    send(first, b"direct");
    assert_eq!(recv(pull), b"direct");

    assert_eq!(zmq_connect(second, endpoint.as_ptr()), 0);
    send(second, b"fallback");
    assert_eq!(recv(pull), b"fallback");

    assert_eq!(omq_zmq::zmq_disconnect(second, endpoint.as_ptr()), 0);
    std::thread::sleep(std::time::Duration::from_millis(30));
    let third = sockets.socket(8);
    assert_eq!(zmq_connect(third, endpoint.as_ptr()), 0);
    send(third, b"replacement");
    send(first, b"still-live");

    let messages = [recv(pull), recv(pull)];
    assert!(messages.iter().any(|message| message == b"still-live"));
    assert!(messages.iter().any(|message| message == b"replacement"));
}

#[test]
fn direct_receive_does_not_starve_queued_fallback_messages() {
    let mut sockets = Sockets::new();
    let pull = sockets.socket(7);
    let first = sockets.socket(8);
    let second = sockets.socket(8);
    let endpoint = bind(pull, "inproc");

    assert_eq!(zmq_connect(first, endpoint.as_ptr()), 0);
    send(first, b"warmup-direct");
    assert_eq!(recv(pull), b"warmup-direct");

    assert_eq!(zmq_connect(second, endpoint.as_ptr()), 0);
    send(second, b"warmup-fallback");
    assert_eq!(recv(pull), b"warmup-fallback");

    for _ in 0..100 {
        send(first, b"busy-direct");
    }

    send(second, b"queued-fallback");
    std::thread::sleep(std::time::Duration::from_millis(30));
    let messages = [recv(pull), recv(pull)];
    assert!(
        messages.iter().any(|message| message == b"queued-fallback"),
        "a continuously readable direct ring must not starve the relay ring"
    );
}

fn recv_errno(socket: *mut c_void, flags: i32) -> i32 {
    let mut buffer = [0_u8; 64];
    assert_eq!(
        zmq_recv(socket, buffer.as_mut_ptr().cast(), buffer.len(), flags),
        -1
    );
    zmq_errno()
}

fn poll_in(socket: *mut c_void, timeout_ms: libc::c_long) -> bool {
    let mut item = PollItem {
        socket,
        fd: PollFd::MAX,
        events: 1,
        revents: 0,
    };
    zmq_poll((&raw mut item).cast(), 1, timeout_ms) == 1
}

/// Nothing can end such a receive, so it fails at once, as in libzmq. The
/// sockets have a receive timeout, or the old behavior would hang the test.
#[test]
fn receive_without_an_open_request_fails_at_once() {
    const DONTWAIT: i32 = 1;
    let mut sockets = Sockets::new();
    let req = sockets.socket(3);
    let router = sockets.socket(6);
    assert_eq!(recv_errno(req, 0), ZMQ_EFSM, "before bind or connect");
    let endpoint = helpers::bind_random_tcp(router);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);
    assert_eq!(recv_errno(req, DONTWAIT), ZMQ_EFSM, "before the request");

    send(req, b"one");
    assert_eq!(recv_errno(req, DONTWAIT), libc::EAGAIN, "request open");
    let request = recv_parts(router);
    for reply in [&[b"a".as_slice(), b"b"][..], &[b"second"]] {
        let mut parts = vec![request[0].as_slice(), b""];
        parts.extend(reply);
        send_parts(router, &parts);
    }

    readable(req);
    assert_eq!(recv(req), b"a");
    assert!(poll_in(req, 0), "the rest of the reply");
    assert_eq!(recv(req), b"b");
    // The second reply belongs to no request.
    assert!(!poll_in(req, 200), "no request is open");
    assert_eq!(recv_errno(req, 0), ZMQ_EFSM);

    send(req, b"two");
    let request = recv_parts(router);
    assert_eq!(request[2], b"two");
    send_parts(router, &[&request[0], b"", b"reply to two"]);
    readable(req);
    assert_eq!(recv(req), b"reply to two");
}

/// A request that its peer took with it can still not be answered by an
/// error: a receive waits, as in libzmq.
#[test]
fn receive_waits_while_the_peer_of_an_open_request_is_gone() {
    let mut sockets = Sockets::new();
    let req = sockets.socket(3);
    let context = zmq_ctx_new();
    let rep = zmq_socket(context, 4);
    let linger = 0_i32;
    assert_eq!(
        zmq_setsockopt(rep, 17, (&raw const linger).cast(), size_of::<i32>()),
        0
    );
    let endpoint = helpers::bind_random_tcp(rep);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);
    send(req, b"lost");
    assert_eq!(recv(rep), b"lost");
    assert_eq!(zmq_close(rep), 0);
    assert_eq!(zmq_ctx_term(context), 0);

    assert_eq!(recv_errno(req, 0), libc::EAGAIN, "timed out");
}

#[test]
fn receive_on_a_socket_that_only_sends_fails_at_once() {
    let mut sockets = Sockets::new();
    for kind in [1, 8, 14, 17] {
        let socket = sockets.socket(kind);
        assert_eq!(recv_errno(socket, 0), libc::ENOTSUP, "type {kind}");
        assert_eq!(recv_errno(socket, 1), libc::ENOTSUP, "type {kind}");
    }
}

fn set_rules(req: *mut c_void, relaxed: i32, correlate: i32) {
    for (option, value) in [(53, relaxed), (52, correlate)] {
        assert_eq!(
            zmq_setsockopt(req, option, (&raw const value).cast(), size_of::<i32>()),
            0
        );
    }
}

/// A client that got no reply in time sends again. The late reply to its first
/// request is not the answer to the second one.
#[test]
fn relaxed_req_sends_again_and_correlate_drops_the_late_reply() {
    for transport in ["tcp", "inproc"] {
        let mut sockets = Sockets::new();
        let req = sockets.socket(3);
        let router = sockets.socket(6);
        set_rules(req, 1, 1);
        let endpoint = bind(router, transport);
        assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);

        send(req, b"one");
        send_parts(req, &[b"two", b"more"]);
        let first = recv_parts(router);
        let second = recv_parts(router);
        assert_eq!((first.len(), second.len()), (4, 5));
        assert_eq!(second[1].len(), 4, "the request ID");
        assert_ne!(first[1], second[1]);
        assert_eq!(second[2..], [&b""[..], b"two", b"more"]);

        send_parts(router, &[&first[0], b"", b"no ID"]);
        send_parts(router, &[&first[0], &first[1], b"", b"to one"]);
        send_parts(router, &[&second[0], &second[1], b"", b"to two"]);
        assert_eq!(recv(req), b"to two");

        set_rules(req, 0, 0);
        send(req, b"three");
        assert_eq!(recv_parts(router).len(), 3);
        assert_eq!(zmq_send(req, b"x".as_ptr().cast(), 1, 0), -1);
        assert_eq!(zmq_errno(), ZMQ_EFSM, "strict again");
    }
}

#[test]
fn correlating_req_talks_to_a_rep_without_a_peer_at_first() {
    let mut sockets = Sockets::new();
    let probe = sockets.socket(4);
    let endpoint = helpers::bind_random_tcp(probe);
    zmq_close(sockets.sockets.pop().unwrap());

    let req = sockets.socket(3);
    set_rules(req, 1, 1);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);
    send(req, b"one");
    send(req, b"two");
    let rep = sockets.socket(4);
    assert_eq!(zmq_bind(rep, endpoint.as_ptr()), 0);
    for request in [b"one", b"two"] {
        assert_eq!(recv(rep), request);
        send(rep, request);
    }
    assert_eq!(recv(req), b"two");
}
