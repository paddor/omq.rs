//! Sockets that pass from thread to thread. libzmq allows it, with a full
//! fence in between.

mod helpers;

use std::ffi::c_void;

use omq_zmq::{zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_recv, zmq_send, zmq_socket};

const ZMQ_DEALER: i32 = 5;
const ZMQ_SNDMORE: i32 = 2;

/// Both ends of a connection. Only one thread has them at a time.
struct Pair([*mut c_void; 2]);

// SAFETY: the owner of the pair is the only user of its sockets.
unsafe impl Send for Pair {}

fn send(socket: *mut c_void, part: &[u8], flags: i32) {
    let sent = zmq_send(socket, part.as_ptr().cast(), part.len(), flags);
    assert_eq!(usize::try_from(sent), Ok(part.len()));
}

fn receive(socket: *mut c_void) -> Vec<u8> {
    let mut part = [0; 64];
    let size = zmq_recv(socket, part.as_mut_ptr().cast(), part.len(), 0);
    part[..usize::try_from(size).expect("receive")].to_vec()
}

/// Each thread ends the message that the last one began, in both directions.
fn pass_around(Pair([first, second]): Pair) -> Pair {
    for (from, to) in [(first, second), (second, first)] {
        send(from, b"head", ZMQ_SNDMORE);
        send(from, b"tail", 0);
        assert_eq!(receive(to), b"head");
    }

    let pair = Pair([first, second]);
    std::thread::spawn(move || {
        let pair = pair;
        for socket in pair.0 {
            assert_eq!(receive(socket), b"tail");
            send(socket, b"begun", ZMQ_SNDMORE);
        }
        pair
    })
    .join()
    .unwrap()
}

#[test]
fn a_socket_can_move_between_threads() {
    let ctx = zmq_ctx_new();
    let listener = zmq_socket(ctx, ZMQ_DEALER);
    let dialer = zmq_socket(ctx, ZMQ_DEALER);
    for socket in [listener, dialer] {
        helpers::set_timeouts(socket, 5000);
    }

    let endpoint = helpers::bind_random_tcp(listener);
    assert_eq!(zmq_connect(dialer, endpoint.as_ptr()), 0);

    let Pair(sockets) = pass_around(Pair([listener, dialer]));
    for (from, to) in [(sockets[0], sockets[1]), (sockets[1], sockets[0])] {
        send(from, b"ended", 0);
        assert_eq!(receive(to), b"begun");
        assert_eq!(receive(to), b"ended");
    }

    for socket in sockets {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
