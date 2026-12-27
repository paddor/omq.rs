//! `ZMQ_MAXMSGSIZE` limits the body of each frame, as in libzmq.

mod helpers;

use std::ffi::{CStr, c_void};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_curve_keypair, zmq_errno,
    zmq_getsockopt, zmq_recv, zmq_send, zmq_socket,
};

const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_LINGER: i32 = 17;
const ZMQ_MAXMSGSIZE: i32 = 22;
const ZMQ_CURVE_SERVER: i32 = 47;
const ZMQ_CURVE_PUBLICKEY: i32 = 48;
const ZMQ_CURVE_SECRETKEY: i32 = 49;
const ZMQ_CURVE_SERVERKEY: i32 = 50;
const ZMQ_SNDMORE: i32 = 2;

const LIMIT: usize = 100;

fn socket(ctx: *mut c_void, socket_type: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, socket_type);
    assert!(!socket.is_null());
    helpers::set_timeouts(socket, 5000);
    helpers::set_int_opt(socket, ZMQ_LINGER, 0);
    socket
}

fn send(sock: *mut c_void, sizes: &[usize]) {
    let body = [7u8; 1000];
    for (index, &size) in sizes.iter().enumerate() {
        let more = index + 1 < sizes.len();
        let flags = if more { ZMQ_SNDMORE } else { 0 };
        let sent = zmq_send(sock, body.as_ptr().cast(), size, flags);
        assert_eq!(usize::try_from(sent).ok(), Some(size));
    }
}

/// The sizes of the frames of the next message.
fn receive(sock: *mut c_void) -> Vec<usize> {
    let mut sizes = Vec::new();
    loop {
        let mut buf = [0u8; 1000];
        let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(size >= 0, "errno {} after {sizes:?}", zmq_errno());
        sizes.push(usize::try_from(size).unwrap());

        let mut more = 0i32;
        let mut len = size_of::<i32>();
        let rc = zmq_getsockopt(sock, ZMQ_RCVMORE, (&raw mut more).cast(), &raw mut len);
        assert_eq!(rc, 0);
        if more == 0 {
            return sizes;
        }
    }
}

/// Encrypts what `pull` and `push` exchange.
fn use_curve(pull: *mut c_void, push: *mut c_void) {
    let mut keys = [[0u8; 41]; 4];
    let [server, server_secret, client, client_secret] = &mut keys;
    for (public, secret) in [(server, server_secret), (client, client_secret)] {
        let rc = zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());
        assert_eq!(rc, 0);
    }

    helpers::set_int_opt(pull, ZMQ_CURVE_SERVER, 1);
    helpers::set_bytes_opt(pull, ZMQ_CURVE_SECRETKEY, &keys[1]).unwrap();
    helpers::set_bytes_opt(push, ZMQ_CURVE_SERVERKEY, &keys[0]).unwrap();
    helpers::set_bytes_opt(push, ZMQ_CURVE_PUBLICKEY, &keys[2]).unwrap();
    helpers::set_bytes_opt(push, ZMQ_CURVE_SECRETKEY, &keys[3]).unwrap();
}

fn connected(ctx: *mut c_void, endpoint: &CStr, curve: bool) -> (*mut c_void, *mut c_void) {
    let (pull, push) = (socket(ctx, ZMQ_PULL), socket(ctx, ZMQ_PUSH));
    if curve {
        use_curve(pull, push);
    }
    let limit = i64::try_from(LIMIT).unwrap();
    helpers::set_bytes_opt(pull, ZMQ_MAXMSGSIZE, &limit.to_ne_bytes()).unwrap();
    assert_eq!(zmq_bind(pull, endpoint.as_ptr()), 0);

    let address = helpers::last_endpoint(pull);
    assert_eq!(zmq_connect(push, address.as_ptr()), 0);
    (pull, push)
}

#[test]
fn a_message_may_have_frames_up_to_the_limit() {
    let ctx = zmq_ctx_new();
    let endpoints = [
        (c"tcp://127.0.0.1:*", false),
        (c"tcp://127.0.0.1:*", true),
        (c"ws://127.0.0.1:*", false),
        (c"inproc://size-limit", false),
    ];
    for (endpoint, encrypted) in endpoints {
        let (pull, push) = connected(ctx, endpoint, encrypted);
        for message in [&[LIMIT][..], &[LIMIT; 3], &[0], &[1, 0, LIMIT, 40]] {
            send(push, message);
            assert_eq!(receive(pull), message, "{endpoint:?}");
        }
        zmq_close(push);
        zmq_close(pull);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn a_larger_frame_ends_the_connection() {
    let ctx = zmq_ctx_new();
    for (encrypted, large) in [(false, &[LIMIT + 1][..]), (true, &[1, LIMIT + 1, 1])] {
        let (pull, push) = connected(ctx, c"tcp://127.0.0.1:*", encrypted);
        send(push, &[1]);
        assert_eq!(receive(pull), [1]);

        // It reconnects then. What it sends until it notices may be lost.
        send(push, large);
        for _ in 0..40 {
            send(push, &[2]);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(receive(pull), [2]);
        zmq_close(push);
        zmq_close(pull);
    }
    zmq_ctx_term(ctx);
}

/// libzmq has no limit there: the message is in memory already.
#[test]
fn inproc_has_no_limit() {
    let ctx = zmq_ctx_new();
    let (pull, push) = connected(ctx, c"inproc://no-size-limit", false);
    send(push, &[LIMIT + 1, 1000]);
    assert_eq!(receive(pull), [LIMIT + 1, 1000]);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}
