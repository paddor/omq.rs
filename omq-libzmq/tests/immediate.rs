//! `ZMQ_IMMEDIATE`: which endpoints take messages before they are connected.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

use std::ffi::c_void;
use std::mem::size_of;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_getsockopt, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_DEALER: i32 = 5;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;

const ZMQ_EVENTS: i32 = 15;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_SNDTIMEO: i32 = 28;
const ZMQ_LAST_ENDPOINT: i32 = 32;
const ZMQ_IMMEDIATE: i32 = 39;

const ZMQ_DONTWAIT: i32 = 1;

fn set_i32(sock: *mut c_void, opt: i32, val: i32) {
    let set = zmq_setsockopt(sock, opt, (&val as *const i32).cast(), size_of::<i32>());
    assert_eq!(set, 0);
}

/// A TCP address that refuses connections.
fn refusing_endpoint() -> std::ffi::CString {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    std::ffi::CString::new(format!("tcp://127.0.0.1:{port}")).unwrap()
}

fn send_one(socket: *mut c_void, flags: i32) -> Result<(), i32> {
    match zmq_send(socket, b"x".as_ptr().cast(), 1, flags) {
        1 => Ok(()),
        _ => Err(omq_zmq::zmq_errno()),
    }
}

fn events(sock: *mut c_void) -> i32 {
    let mut events = 0;
    let mut len = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_EVENTS, (&mut events as *mut i32).cast(), &mut len);
    events
}

/// Messages go to the connected endpoint only, not in turn to one that may
/// never connect.
#[test]
fn immediate_skips_endpoints_without_a_connection() {
    let ctx = zmq_ctx_new();
    for (sender, receiver) in [(ZMQ_PUSH, ZMQ_PULL), (ZMQ_DEALER, ZMQ_DEALER)] {
        let bound = zmq_socket(ctx, receiver);
        set_i32(bound, ZMQ_RCVTIMEO, 5000);
        assert_eq!(zmq_bind(bound, c"tcp://127.0.0.1:*".as_ptr()), 0);
        let mut address = [0u8; 64];
        let mut len = address.len();
        zmq_getsockopt(
            bound,
            ZMQ_LAST_ENDPOINT,
            address.as_mut_ptr().cast(),
            &mut len,
        );

        let socket = zmq_socket(ctx, sender);
        set_i32(socket, ZMQ_LINGER, 0);
        set_i32(socket, ZMQ_IMMEDIATE, 1);
        for endpoint in [refusing_endpoint(), refusing_endpoint()] {
            assert_eq!(zmq_connect(socket, endpoint.as_ptr()), 0);
        }
        assert_eq!(zmq_connect(socket, address.as_ptr().cast()), 0);

        for _ in 0..10 {
            send_one(socket, 0).unwrap();
        }
        let mut buf = [0u8; 8];
        for received in 0..10 {
            let len = zmq_recv(bound, buf.as_mut_ptr().cast(), buf.len(), 0);
            assert_eq!(len, 1, "only {received} messages arrived");
        }

        zmq_close(socket);
        zmq_close(bound);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn immediate_mutes_a_pair_until_it_is_connected() {
    let ctx = zmq_ctx_new();
    let pair = zmq_socket(ctx, ZMQ_PAIR);
    set_i32(pair, ZMQ_LINGER, 0);
    set_i32(pair, ZMQ_IMMEDIATE, 1);
    let endpoint = refusing_endpoint();
    assert_eq!(zmq_connect(pair, endpoint.as_ptr()), 0);
    assert_eq!(send_one(pair, ZMQ_DONTWAIT), Err(libc::EAGAIN));
    assert_eq!(events(pair), 0);

    let bound = zmq_socket(ctx, ZMQ_PAIR);
    set_i32(bound, ZMQ_RCVTIMEO, 5000);
    assert_eq!(zmq_bind(bound, endpoint.as_ptr()), 0);
    set_i32(pair, ZMQ_SNDTIMEO, 5000);
    send_one(pair, 0).unwrap();
    let mut buf = [0u8; 8];
    assert_eq!(zmq_recv(bound, buf.as_mut_ptr().cast(), buf.len(), 0), 1);

    zmq_close(pair);
    zmq_close(bound);
    zmq_ctx_term(ctx);
}

/// As in libzmq, an inproc connect counts as connected before the bind.
#[test]
fn immediate_has_no_effect_on_inproc() {
    let ctx = zmq_ctx_new();
    for (sender, receiver) in [(ZMQ_PUSH, ZMQ_PULL), (ZMQ_PAIR, ZMQ_PAIR)] {
        let endpoint = std::ffi::CString::new(format!("inproc://immediate-{sender}")).unwrap();
        let socket = zmq_socket(ctx, sender);
        set_i32(socket, ZMQ_IMMEDIATE, 1);
        assert_eq!(zmq_connect(socket, endpoint.as_ptr()), 0);
        send_one(socket, ZMQ_DONTWAIT).unwrap();

        let bound = zmq_socket(ctx, receiver);
        assert_eq!(zmq_bind(bound, endpoint.as_ptr()), 0);
        let mut buf = [0u8; 8];
        let len = zmq_recv(bound, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT);
        assert_eq!(len, 1);
        zmq_close(socket);
        zmq_close(bound);
    }
    zmq_ctx_term(ctx);
}
