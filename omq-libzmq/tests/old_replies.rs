//! What a REQ has received when it sends a request is not the reply to that one,
//! as in libzmq.

mod helpers;

use std::ffi::c_void;
use std::time::Duration;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_recv, zmq_send,
    zmq_socket,
};

const ZMQ_REQ: i32 = 3;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_LINGER: i32 = 17;
const ZMQ_REQ_RELAXED: i32 = 53;
const ZMQ_SNDMORE: i32 = 2;
const EFSM: i32 = 156_384_763;

fn socket(ctx: *mut c_void, socket_type: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, socket_type);
    assert!(!socket.is_null());
    helpers::set_timeouts(socket, 5000);
    helpers::set_int_opt(socket, ZMQ_LINGER, 0);
    socket
}

fn send(sock: *mut c_void, body: &[u8], flags: i32) -> Result<(), i32> {
    let sent = zmq_send(sock, body.as_ptr().cast(), body.len(), flags);
    if sent < 0 { Err(zmq_errno()) } else { Ok(()) }
}

fn receive(sock: *mut c_void) -> Vec<u8> {
    let mut buf = [0u8; 256];
    let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
    let size = usize::try_from(size).unwrap_or_else(|_| panic!("errno {}", zmq_errno()));
    buf[..size].to_vec()
}

fn receive_parts(sock: *mut c_void) -> Vec<Vec<u8>> {
    let mut parts = vec![receive(sock)];
    while helpers::get_int_opt(sock, ZMQ_RCVMORE) == Ok(1) {
        parts.push(receive(sock));
    }
    parts
}

/// Answers the next request with each of `replies`, a list of parts.
fn answer(router: *mut c_void, replies: &[&[&str]]) {
    let client = receive_parts(router).swap_remove(0);
    for reply in replies {
        send(router, &client, ZMQ_SNDMORE).unwrap();
        send(router, b"", ZMQ_SNDMORE).unwrap();
        let (last, first) = reply.split_last().unwrap();
        for part in first {
            send(router, part.as_bytes(), ZMQ_SNDMORE).unwrap();
        }
        send(router, last.as_bytes(), 0).unwrap();
    }
    // They arrive before the next request.
    std::thread::sleep(Duration::from_millis(50));
}

/// Runs `test` with a connected REQ and ROUTER.
fn with_req(test: impl Fn(*mut c_void, *mut c_void)) {
    for endpoint in [c"tcp://127.0.0.1:*", c"inproc://old-replies"] {
        let ctx = zmq_ctx_new();
        let router = socket(ctx, ZMQ_ROUTER);
        assert_eq!(zmq_bind(router, endpoint.as_ptr()), 0);
        let endpoint = helpers::last_endpoint(router);
        let req = socket(ctx, ZMQ_REQ);
        assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);

        test(req, router);

        zmq_close(req);
        zmq_close(router);
        zmq_ctx_term(ctx);
    }
}

#[test]
fn a_spare_reply_is_not_taken_for_the_next_one() {
    with_req(|req, router| {
        send(req, b"one", 0).unwrap();
        answer(router, &[&["to one"], &["spare", "parts"], &["spare"]]);
        assert_eq!(receive(req), b"to one");

        send(req, b"two", ZMQ_SNDMORE).unwrap();
        send(req, b"parts", 0).unwrap();
        answer(router, &[&["to two"]]);
        assert_eq!(receive(req), b"to two");
    });
}

#[test]
fn a_relaxed_req_takes_no_reply_to_the_request_before() {
    with_req(|req, router| {
        helpers::set_int_opt(req, ZMQ_REQ_RELAXED, 1);
        send(req, b"one", 0).unwrap();
        answer(router, &[&["to one"]]);
        send(req, b"two", 0).unwrap();
        answer(router, &[&["to two"]]);
        assert_eq!(receive(req), b"to two");
    });
}

#[test]
fn only_a_relaxed_req_drops_the_rest_of_a_reply() {
    with_req(|req, router| {
        for relaxed in [0, 1] {
            helpers::set_int_opt(req, ZMQ_REQ_RELAXED, relaxed);
            send(req, b"one", 0).unwrap();
            answer(router, &[&["to", "one"]]);
            assert_eq!(receive(req), b"to");
            if relaxed == 0 {
                assert_eq!(send(req, b"two", 0), Err(EFSM));
                assert_eq!(receive(req), b"one");
            }

            send(req, b"two", 0).unwrap();
            answer(router, &[&["to two"]]);
            assert_eq!(receive(req), b"to two");
        }
    });
}
