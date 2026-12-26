//! Port of `libzmq/tests/test_inproc.cpp` (subset)
//! Inproc transport: zero-copy in-process messaging.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::time::Duration;

use omq_zmq::{
    omq_ctx_from_share_key, omq_ctx_share_key, zmq_bind, zmq_close, zmq_connect, zmq_ctx_new,
    zmq_ctx_term, zmq_errno, zmq_recv, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_PAIR: i32 = 0;
const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_RECONNECT_IVL: i32 = 18;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_ETERM: i32 = 156_384_765;

#[test]
fn inproc_push_pull() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-inproc-pp").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_rcvtimeo(pull, 1000);

    for i in 0u8..10 {
        let msg = [i; 8];
        zmq_send(push, msg.as_ptr().cast(), 8, 0);
    }

    let mut buf = [0u8; 64];
    for i in 0u8..10 {
        let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(rc, 8, "recv {i}");
        assert!(buf[..8].iter().all(|&b| b == i), "content mismatch at {i}");
    }

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn inproc_same_name_is_context_local() {
    let ctx1 = zmq_ctx_new();
    let ctx2 = zmq_ctx_new();
    let push1 = zmq_socket(ctx1, ZMQ_PUSH);
    let pull1 = zmq_socket(ctx1, ZMQ_PULL);
    let push2 = zmq_socket(ctx2, ZMQ_PUSH);
    let pull2 = zmq_socket(ctx2, ZMQ_PULL);

    let addr = CString::new("inproc://test-context-local").unwrap();
    assert_eq!(zmq_bind(pull1, addr.as_ptr()), 0);
    assert_eq!(zmq_bind(pull2, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push1, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push2, addr.as_ptr()), 0);
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_rcvtimeo(pull1, 1000);
    helpers::set_rcvtimeo(pull2, 1000);

    assert_eq!(zmq_send(push1, b"ctx1".as_ptr().cast(), 4, 0), 4);
    assert_eq!(zmq_send(push2, b"ctx2".as_ptr().cast(), 4, 0), 4);

    let mut buf = [0u8; 32];
    assert_eq!(zmq_recv(pull1, buf.as_mut_ptr().cast(), buf.len(), 0), 4);
    assert_eq!(&buf[..4], b"ctx1");
    assert_eq!(zmq_recv(pull2, buf.as_mut_ptr().cast(), buf.len(), 0), 4);
    assert_eq!(&buf[..4], b"ctx2");

    zmq_close(push1);
    zmq_close(pull1);
    zmq_close(push2);
    zmq_close(pull2);
    zmq_ctx_term(ctx1);
    zmq_ctx_term(ctx2);
}

#[test]
fn inproc_shared_context_key_crosses_c_contexts() {
    let ctx1 = zmq_ctx_new();
    let mut key_hi = 0_u64;
    let mut key_lo = 0_u64;
    assert_eq!(omq_ctx_share_key(ctx1, &mut key_hi, &mut key_lo), 0);
    let ctx2 = omq_ctx_from_share_key(key_hi, key_lo);
    assert!(!ctx2.is_null());

    let pull = zmq_socket(ctx1, ZMQ_PULL);
    let push = zmq_socket(ctx2, ZMQ_PUSH);
    let addr = CString::new("inproc://test-shared-key").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_rcvtimeo(pull, 1000);

    assert_eq!(zmq_send(push, b"shared".as_ptr().cast(), 6, 0), 6);
    let mut buf = [0u8; 32];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 6);
    assert_eq!(&buf[..6], b"shared");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx2);

    let pull = zmq_socket(ctx1, ZMQ_PULL);
    let push = zmq_socket(ctx1, ZMQ_PUSH);
    let addr = CString::new("inproc://test-owner-after-import-term").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    helpers::set_rcvtimeo(pull, 1000);
    assert_eq!(zmq_send(push, b"owner".as_ptr().cast(), 5, 0), 5);
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 5);
    assert_eq!(&buf[..5], b"owner");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx1);
}

#[test]
fn imported_context_observes_owner_term() {
    let ctx1 = zmq_ctx_new();
    let mut key_hi = 0_u64;
    let mut key_lo = 0_u64;
    assert_eq!(omq_ctx_share_key(ctx1, &mut key_hi, &mut key_lo), 0);
    let ctx2 = omq_ctx_from_share_key(key_hi, key_lo);
    assert!(!ctx2.is_null());

    assert_eq!(zmq_ctx_term(ctx1), 0);
    assert!(zmq_socket(ctx2, ZMQ_PUSH).is_null());
    assert_eq!(zmq_errno(), ZMQ_ETERM);
    assert_eq!(omq_ctx_share_key(ctx2, &mut key_hi, &mut key_lo), -1);
    assert_eq!(zmq_errno(), ZMQ_ETERM);
    assert_eq!(zmq_ctx_term(ctx2), 0);
}

#[test]
fn imported_socket_recv_wakes_after_owner_term() {
    let ctx1 = zmq_ctx_new();
    let mut key_hi = 0_u64;
    let mut key_lo = 0_u64;
    assert_eq!(omq_ctx_share_key(ctx1, &mut key_hi, &mut key_lo), 0);
    let ctx2 = omq_ctx_from_share_key(key_hi, key_lo);
    assert!(!ctx2.is_null());

    let pull = zmq_socket(ctx2, ZMQ_PULL);
    let addr = CString::new("inproc://test-imported-owner-term").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);

    let pull_addr = pull as usize;
    let recv_thread = std::thread::spawn(move || {
        let pull = pull_addr as *mut c_void;
        let mut buf = [0u8; 32];
        let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);

        (rc, zmq_errno())
    });

    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(zmq_ctx_term(ctx1), 0);
    let (rc, err) = recv_thread.join().expect("recv thread");
    assert_eq!(rc, -1);
    assert_eq!(err, ZMQ_ETERM);

    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx2), 0);
}

#[test]
fn inproc_pair_bidirectional() {
    let ctx = zmq_ctx_new();
    let a = zmq_socket(ctx, ZMQ_PAIR);
    let b = zmq_socket(ctx, ZMQ_PAIR);

    let addr = CString::new("inproc://test-inproc-pair").unwrap();
    zmq_bind(a, addr.as_ptr());
    zmq_connect(b, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_rcvtimeo(a, 1000);
    helpers::set_rcvtimeo(b, 1000);

    zmq_send(a, b"from-a".as_ptr().cast(), 6, 0);
    zmq_send(b, b"from-b".as_ptr().cast(), 6, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(b, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"from-a");

    let rc = zmq_recv(a, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"from-b");

    zmq_close(a);
    zmq_close(b);
    zmq_ctx_term(ctx);
}

#[test]
fn inproc_multipart() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-inproc-mp").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_rcvtimeo(pull, 1000);

    zmq_send(push, b"part1".as_ptr().cast(), 5, ZMQ_SNDMORE);
    zmq_send(push, b"part2".as_ptr().cast(), 5, ZMQ_SNDMORE);
    zmq_send(push, b"part3".as_ptr().cast(), 5, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"part1");

    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"part2");

    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"part3");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn inproc_pub_sub() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);

    let addr = CString::new("inproc://test-inproc-pubsub").unwrap();
    zmq_bind(pub_, addr.as_ptr());

    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_rcvtimeo(sub, 1000);

    zmq_send(pub_, b"inproc msg".as_ptr().cast(), 10, 0);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(sub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 10);
    assert_eq!(&buf[..10], b"inproc msg");

    zmq_close(sub);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDTIMEO: i32 = 28;

fn hwm_socket(ctx: *mut c_void, socket_type: i32, send_hwm: i32, recv_hwm: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, socket_type);
    helpers::set_int_opt(socket, ZMQ_SNDHWM, send_hwm);
    helpers::set_int_opt(socket, ZMQ_RCVHWM, recv_hwm);
    helpers::set_int_opt(socket, ZMQ_LINGER, 0);
    socket
}

fn send_number(socket: *mut c_void, number: u32) -> bool {
    let body = number.to_le_bytes();
    zmq_send(socket, body.as_ptr().cast(), body.len(), 0) == 4
}

fn recv_number(socket: *mut c_void) -> u32 {
    let mut body = [0u8; 4];
    let rc = zmq_recv(socket, body.as_mut_ptr().cast(), body.len(), 0);
    assert_eq!(rc, 4, "recv failed, errno={}", zmq_errno());
    u32::from_le_bytes(body)
}

/// Fill an unread inproc pipe, then drain it and send once more. Returns how
/// many messages the pipe took.
fn fill_and_drain(types: (i32, i32), hwms: (i32, i32), bind_first: bool) -> u32 {
    let ctx = zmq_ctx_new();
    let sender = hwm_socket(ctx, types.0, hwms.0, 1);
    // The receiver's own send HWM must not count toward this direction.
    let receiver = hwm_socket(ctx, types.1, 1000, hwms.1);
    let addr = c"inproc://hwm-sum";

    if bind_first {
        assert_eq!(zmq_bind(receiver, addr.as_ptr()), 0);
        assert_eq!(zmq_connect(sender, addr.as_ptr()), 0);
    } else {
        assert_eq!(zmq_connect(sender, addr.as_ptr()), 0);
        assert_eq!(zmq_bind(receiver, addr.as_ptr()), 0);
    }

    // The first send waits for the connection. A later one that waits this
    // long found the pipe full.
    helpers::set_int_opt(sender, ZMQ_SNDTIMEO, 5000);
    helpers::set_rcvtimeo(receiver, 5000);
    assert!(send_number(sender, 0));
    helpers::set_int_opt(sender, ZMQ_SNDTIMEO, 300);
    let accepted = (1..10_000)
        .find(|&number| !send_number(sender, number))
        .unwrap();

    for number in 0..accepted {
        assert_eq!(recv_number(receiver), number);
    }

    helpers::set_int_opt(sender, ZMQ_SNDTIMEO, 5000);
    assert!(send_number(sender, accepted), "drained pipe stayed full");
    assert_eq!(recv_number(receiver), accepted);

    zmq_close(sender);
    zmq_close(receiver);
    zmq_ctx_term(ctx);
    accepted
}

/// libzmq gives an inproc pipe the sender's HWM plus the receiver's. OMQ
/// rounds the sum up to a power of two.
#[test]
fn inproc_pipe_holds_send_hwm_plus_recv_hwm() {
    for types in [(ZMQ_PUSH, ZMQ_PULL), (ZMQ_PAIR, ZMQ_PAIR)] {
        for hwms in [(1, 1), (3, 5), (1, 100), (100, 1)] {
            for bind_first in [true, false] {
                let expected = u32::try_from(hwms.0 + hwms.1).unwrap().next_power_of_two();
                assert_eq!(
                    fill_and_drain(types, hwms, bind_first),
                    expected,
                    "types {types:?}, HWMs {hwms:?}, bind first: {bind_first}"
                );
            }
        }
    }
}

#[test]
fn inproc_pipe_keeps_its_hwm_after_the_sender_reconnects() {
    let ctx = zmq_ctx_new();
    let receiver = hwm_socket(ctx, ZMQ_PULL, 1, 1);
    let addr = c"inproc://hwm-reconnect";
    assert_eq!(zmq_bind(receiver, addr.as_ptr()), 0);
    helpers::set_rcvtimeo(receiver, 5000);

    // Each sender leaves its messages queued for the receiver.
    for _ in 0..5 {
        let sender = hwm_socket(ctx, ZMQ_PUSH, 7, 1);
        helpers::set_int_opt(sender, ZMQ_SNDTIMEO, 5000);
        assert_eq!(zmq_connect(sender, addr.as_ptr()), 0);
        for number in 0..8 {
            assert!(send_number(sender, number), "errno={}", zmq_errno());
        }
        zmq_close(sender);
        for number in 0..8 {
            assert_eq!(recv_number(receiver), number);
        }
    }

    zmq_close(receiver);
    zmq_ctx_term(ctx);
}

/// Two sockets that are connected when the second call returns, whichever
/// comes first, as in libzmq. The one that connects never tries twice.
fn connected_pair(ctx: *mut c_void, types: [i32; 2], bind_first: bool) -> [*mut c_void; 2] {
    let name = format!("inproc://at-once-{types:?}-{bind_first}").replace(' ', "");
    let addr = CString::new(name).unwrap();
    let [bound, connected] = types.map(|kind| zmq_socket(ctx, kind));
    helpers::set_int_opt(connected, ZMQ_RECONNECT_IVL, -1);
    if types[1] == ZMQ_SUB {
        assert_eq!(
            zmq_setsockopt(connected, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0),
            0
        );
    }

    if bind_first {
        assert_eq!(zmq_bind(bound, addr.as_ptr()), 0);
    }
    assert_eq!(zmq_connect(connected, addr.as_ptr()), 0);
    if !bind_first {
        assert_eq!(zmq_bind(bound, addr.as_ptr()), 0);
    }

    [bound, connected]
}

#[test]
fn both_sockets_send_as_soon_as_they_are_connected() {
    let ctx = zmq_ctx_new();
    let types = [
        [ZMQ_PUSH, ZMQ_PULL],
        [ZMQ_PULL, ZMQ_PUSH],
        [ZMQ_PAIR, ZMQ_PAIR],
        [ZMQ_PUB, ZMQ_SUB],
        [ZMQ_DEALER, ZMQ_DEALER],
    ];

    for types in types {
        for bind_first in [true, false] {
            let sockets = connected_pair(ctx, types, bind_first);
            for (from, to) in [(0, 1), (1, 0)] {
                if [ZMQ_PULL, ZMQ_SUB].contains(&types[from]) {
                    continue;
                }
                let sent = zmq_send(sockets[from], b"hi".as_ptr().cast(), 2, ZMQ_DONTWAIT);
                assert_eq!(sent, 2, "{types:?} from {from}, bind first: {bind_first}");
                helpers::set_rcvtimeo(sockets[to], 5000);
                let mut buf = [0u8; 8];
                assert_eq!(zmq_recv(sockets[to], buf.as_mut_ptr().cast(), 8, 0), 2);
            }
            for socket in sockets {
                zmq_close(socket);
            }
        }
    }
    zmq_ctx_term(ctx);
}

/// `zmq_ctx_term` waits for the output of closed sockets, but nobody can bind
/// the name of these messages any more.
#[test]
fn term_gives_up_the_messages_for_an_inproc_name_that_is_not_bound() {
    for peer_left in [false, true] {
        let ctx = zmq_ctx_new();
        let addr = CString::new("inproc://nobody").unwrap();
        let push = zmq_socket(ctx, ZMQ_PUSH);
        if peer_left {
            let pull = zmq_socket(ctx, ZMQ_PULL);
            assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
            assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
            assert_eq!(zmq_close(pull), 0);
            std::thread::sleep(Duration::from_millis(50));
        } else {
            assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
        }
        assert_eq!(zmq_send(push, b"lost".as_ptr().cast(), 4, ZMQ_DONTWAIT), 4);
        assert_eq!(zmq_close(push), 0);

        let (done, ended) = std::sync::mpsc::channel();
        let ctx = ctx as usize;
        std::thread::spawn(move || done.send(zmq_ctx_term(ctx as *mut c_void)));
        let term = ended.recv_timeout(Duration::from_secs(10));
        assert_eq!(term, Ok(0), "peer left: {peer_left}");
    }
}

/// A PAIR takes one peer. Its bind does not wait for the others, which stay
/// away until that one leaves.
#[test]
fn a_bind_does_not_wait_for_a_peer_too_many() {
    let ctx = zmq_ctx_new();
    let addr = CString::new("inproc://two-pairs").unwrap();
    let pairs = [(); 2].map(|()| zmq_socket(ctx, ZMQ_PAIR));
    for pair in pairs {
        assert_eq!(zmq_connect(pair, addr.as_ptr()), 0);
    }

    let bound = zmq_socket(ctx, ZMQ_PAIR);
    let started = std::time::Instant::now();
    assert_eq!(zmq_bind(bound, addr.as_ptr()), 0);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(zmq_send(bound, b"hi".as_ptr().cast(), 2, ZMQ_DONTWAIT), 2);
    for socket in [bound, pairs[0], pairs[1]] {
        helpers::set_int_opt(socket, ZMQ_LINGER, 0);
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}
