//! `zmq_setsockopt` / `zmq_getsockopt` round-trip tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::c_void;
use std::mem::size_of;
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_getsockopt, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket, zmq_unbind,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;

#[allow(dead_code)]
const ZMQ_PUB: i32 = 1;

const ZMQ_SUB: i32 = 2;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_DEALER: i32 = 5;
const ZMQ_REQ: i32 = 3;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;

const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_SNDTIMEO: i32 = 28;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_LINGER: i32 = 17;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_IDENTITY: i32 = 5;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_TYPE: i32 = 16;
const ZMQ_RECONNECT_IVL: i32 = 18;
const ZMQ_RECONNECT_IVL_MAX: i32 = 21;
const ZMQ_HEARTBEAT_IVL: i32 = 75;
const ZMQ_HEARTBEAT_TTL: i32 = 76;
const ZMQ_HEARTBEAT_TIMEOUT: i32 = 77;
const ZMQ_HANDSHAKE_IVL: i32 = 66;
const ZMQ_MAXMSGSIZE: i32 = 22;
const OMQ_ARENA_THRESHOLD: i32 = 10_001;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_CONFLATE: i32 = 54;
const ZMQ_TCP_KEEPALIVE: i32 = 34;
const ZMQ_TCP_KEEPALIVE_CNT: i32 = 35;
const ZMQ_TCP_KEEPALIVE_IDLE: i32 = 36;
const ZMQ_TCP_KEEPALIVE_INTVL: i32 = 37;
const ZMQ_TCP_MAXRT: i32 = 80;
const ZMQ_SNDBUF: i32 = 11;
const ZMQ_RCVBUF: i32 = 12;
const ZMQ_MECHANISM: i32 = 43;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_CURVE_SERVER: i32 = 47;
const ZMQ_CURVE_PUBLICKEY: i32 = 48;
const ZMQ_CURVE_SECRETKEY: i32 = 49;
const ZMQ_CURVE_SERVERKEY: i32 = 50;
const OMQ_ON_MUTE: i32 = 1004;
const OMQ_COMPRESSION_LEVEL: i32 = 1005;
const OMQ_COMPRESSION_DICT: i32 = 1006;
const OMQ_COMPRESSION_AUTO_TRAIN: i32 = 1007;
const OMQ_WORKLOAD_PROFILE: i32 = 1008;
const OMQ_MAX_MESSAGE_PARTS: i32 = 1020;
const OMQ_MAX_PEER_SUBSCRIPTIONS: i32 = 1021;
const OMQ_CONNECT_RESOLVE: i32 = 1022;
const OMQ_ON_MUTE_BLOCK: i32 = 0;
const OMQ_ON_MUTE_DROP_NEWEST: i32 = 1;
const OMQ_ON_MUTE_DROP_OLDEST: i32 = 2;
const OMQ_WORKLOAD_DEFAULT: i32 = -1;
const OMQ_WORKLOAD_THROUGHPUT: i32 = 0;
const OMQ_WORKLOAD_LATENCY: i32 = 1;

const ZMQ_NULL: i32 = 0;
const ZMQ_PLAIN: i32 = 1;
const ZMQ_CURVE: i32 = 2;

fn set_i32(sock: *mut c_void, opt: i32, val: i32) -> i32 {
    zmq_setsockopt(sock, opt, (&val as *const i32).cast(), size_of::<i32>())
}

fn get_i32(sock: *mut c_void, opt: i32) -> i32 {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, opt, (&mut v as *mut i32).cast(), &mut sz);

    v
}

fn set_i64(sock: *mut c_void, opt: i32, val: i64) -> i32 {
    zmq_setsockopt(sock, opt, (&val as *const i64).cast(), size_of::<i64>())
}

fn get_i64(sock: *mut c_void, opt: i32) -> i64 {
    let mut v: i64 = 0;
    let mut sz = size_of::<i64>();
    zmq_getsockopt(sock, opt, (&mut v as *mut i64).cast(), &mut sz);

    v
}

fn set_bytes(sock: *mut c_void, opt: i32, data: &[u8]) -> i32 {
    zmq_setsockopt(sock, opt, data.as_ptr().cast(), data.len())
}

fn get_bytes(sock: *mut c_void, opt: i32, buf: &mut [u8]) -> usize {
    let mut sz = buf.len();
    zmq_getsockopt(sock, opt, buf.as_mut_ptr().cast(), &mut sz);
    sz
}

#[test]
fn getsockopt_i32_clears_larger_output_buffer() {
    let ctx = zmq_ctx_new();
    let sub = zmq_socket(ctx, ZMQ_SUB);

    let mut more: i64 = -1;
    let mut more_size = size_of::<i64>();

    assert_eq!(
        zmq_getsockopt(
            sub,
            ZMQ_RCVMORE,
            (&mut more as *mut i64).cast(),
            &mut more_size,
        ),
        0
    );

    assert_eq!(more_size, size_of::<i32>());
    assert_eq!(more, 0);

    zmq_close(sub);
    zmq_ctx_term(ctx);
}

/// A fresh socket reports the HWM that applies, not zero.
#[test]
fn hwm_defaults_read_as_1000() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_SNDHWM), 1000);
    assert_eq!(get_i32(s, ZMQ_RCVHWM), 1000);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn z85_decode_rejects_text_that_is_not_utf8() {
    let mut dest = [0xaa_u8; 4];
    // Five bytes, so the length check passes.
    let text = [0xff_u8, 0xfe, 0xfd, 0xfc, 0xfb, 0];
    assert!(omq_zmq::zmq_z85_decode(dest.as_mut_ptr(), text.as_ptr().cast()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(dest, [0xaa; 4]);
}

#[test]
fn hwm_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    set_i32(s, ZMQ_SNDHWM, 500);
    assert_eq!(get_i32(s, ZMQ_SNDHWM), 500);

    set_i32(s, ZMQ_RCVHWM, 2000);
    assert_eq!(get_i32(s, ZMQ_RCVHWM), 2000);

    assert_eq!(set_i32(s, ZMQ_SNDHWM, -1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, ZMQ_SNDHWM), 500);

    assert_eq!(set_i32(s, ZMQ_RCVHWM, -1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, ZMQ_RCVHWM), 2000);

    // libzmq's "no limit" reads back as set.
    assert_eq!(set_i32(s, ZMQ_SNDHWM, 0), 0);
    assert_eq!(get_i32(s, ZMQ_SNDHWM), 0);

    assert_eq!(set_i32(s, ZMQ_RCVHWM, 0), 0);
    assert_eq!(get_i32(s, ZMQ_RCVHWM), 0);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn timeout_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PULL);

    set_i32(s, ZMQ_SNDTIMEO, 1234);
    assert_eq!(get_i32(s, ZMQ_SNDTIMEO), 1234);

    set_i32(s, ZMQ_RCVTIMEO, 5678);
    assert_eq!(get_i32(s, ZMQ_RCVTIMEO), 5678);

    set_i32(s, ZMQ_SNDTIMEO, -1);
    assert_eq!(get_i32(s, ZMQ_SNDTIMEO), -1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn linger_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_LINGER), -1);

    set_i32(s, ZMQ_LINGER, 100);
    assert_eq!(get_i32(s, ZMQ_LINGER), 100);

    set_i32(s, ZMQ_LINGER, 0);
    assert_eq!(get_i32(s, ZMQ_LINGER), 0);

    set_i32(s, ZMQ_LINGER, -1);
    assert_eq!(get_i32(s, ZMQ_LINGER), -1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn explicit_linger_zero_close_after_connect_without_peer_does_not_hang() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(push, ZMQ_LINGER), -1);
    assert_eq!(set_i32(push, ZMQ_LINGER, 0), 0);
    assert_eq!(get_i32(push, ZMQ_LINGER), 0);

    let endpoint = std::ffi::CString::new(format!("tcp://127.0.0.1:{port}")).unwrap();
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    assert_eq!(zmq_send(push, std::ptr::null(), 0, 0), 0);

    // Regression for rust-zmq #382: a queued send to an unconnected peer
    // must not make close/term hang when the user explicitly disables linger.
    let close_start = Instant::now();
    assert_eq!(zmq_close(push), 0);
    assert!(
        close_start.elapsed() < Duration::from_millis(100),
        "zmq_close blocked with explicit linger=0"
    );

    let term_start = Instant::now();
    assert_eq!(zmq_ctx_term(ctx), 0);
    assert!(
        term_start.elapsed() < Duration::from_millis(500),
        "zmq_ctx_term blocked with explicit linger=0"
    );
}

#[test]
fn linger_delays_context_term_after_close() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_DEALER);
    set_i32(s, ZMQ_LINGER, 200);

    let endpoint = std::ffi::CString::new(format!("tcp://127.0.0.1:{port}")).unwrap();
    assert_eq!(zmq_connect(s, endpoint.as_ptr()), 0);

    let payload = b"queued";
    assert_eq!(
        zmq_send(s, payload.as_ptr().cast(), payload.len(), ZMQ_DONTWAIT),
        i32::try_from(payload.len()).unwrap()
    );

    let close_start = Instant::now();
    assert_eq!(zmq_close(s), 0);
    assert!(
        close_start.elapsed() < Duration::from_millis(100),
        "zmq_close blocked on linger"
    );

    let term_start = Instant::now();
    assert_eq!(zmq_ctx_term(ctx), 0);
    let elapsed = term_start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(100),
        "ctx_term did not wait for linger: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "ctx_term linger wait took too long: {elapsed:?}"
    );
}

#[test]
fn bound_push_without_peer_is_muted_like_libzmq() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_i32(push, ZMQ_LINGER, 0);
    set_i32(push, ZMQ_SNDTIMEO, 50);

    let endpoint = std::ffi::CString::new("tcp://127.0.0.1:0").unwrap();
    assert_eq!(zmq_bind(push, endpoint.as_ptr()), 0);

    let payload = b"x";
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), ZMQ_DONTWAIT),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    let start = Instant::now();
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    assert!(
        start.elapsed() >= Duration::from_millis(40),
        "blocking send did not wait for SNDTIMEO"
    );

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn bound_push_after_last_peer_disconnect_is_muted_like_libzmq() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    set_i32(push, ZMQ_LINGER, 0);
    set_i32(pull, ZMQ_LINGER, 0);
    set_i32(push, ZMQ_SNDTIMEO, 500);
    set_i32(pull, ZMQ_RCVTIMEO, 500);

    let endpoint = helpers::bind_random_tcp(push);
    assert_eq!(zmq_connect(pull, endpoint.as_ptr()), 0);

    let first = b"first";
    assert_eq!(
        zmq_send(push, first.as_ptr().cast(), first.len(), 0),
        i32::try_from(first.len()).unwrap()
    );
    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 5);
    assert_eq!(&buf[..5], first);

    assert_eq!(zmq_close(pull), 0);

    let payload = b"x";
    let mut muted = false;

    for _ in 0..50 {
        let rc = zmq_send(push, payload.as_ptr().cast(), payload.len(), ZMQ_DONTWAIT);
        if rc == -1 {
            assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
            muted = true;
            break;
        }

        std::thread::sleep(Duration::from_millis(20));
    }

    assert!(muted, "bound PUSH stayed writable after last peer closed");

    set_i32(push, ZMQ_SNDTIMEO, 50);
    let start = Instant::now();
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    assert!(
        start.elapsed() >= Duration::from_millis(40),
        "blocking send did not wait for SNDTIMEO after disconnect"
    );

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn immediate_push_connect_without_peer_is_muted_like_libzmq() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_i32(push, ZMQ_LINGER, 0);
    set_i32(push, ZMQ_IMMEDIATE, 1);
    set_i32(push, ZMQ_SNDTIMEO, 50);

    let endpoint = std::ffi::CString::new(format!("tcp://127.0.0.1:{port}")).unwrap();
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);

    let payload = b"x";
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), ZMQ_DONTWAIT),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    let start = Instant::now();
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    assert!(
        start.elapsed() >= Duration::from_millis(40),
        "blocking send did not wait for SNDTIMEO"
    );

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn immediate_set_after_first_connect_does_not_change_send_routing() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_i32(push, ZMQ_LINGER, 0);

    let endpoint = std::ffi::CString::new(format!("tcp://127.0.0.1:{port}")).unwrap();
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    assert_eq!(set_i32(push, ZMQ_IMMEDIATE, 1), 0);
    assert_eq!(get_i32(push, ZMQ_IMMEDIATE), 1);

    let payload = b"queued";
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), ZMQ_DONTWAIT),
        i32::try_from(payload.len()).unwrap()
    );

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn identity_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_DEALER);

    set_bytes(s, ZMQ_IDENTITY, b"my-dealer");
    let mut buf = [0u8; 64];
    let len = get_bytes(s, ZMQ_IDENTITY, &mut buf);
    assert_eq!(&buf[..len], b"my-dealer");

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn getsockopt_identity_small_buffer_returns_einval() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_DEALER);

    assert_eq!(set_bytes(s, ZMQ_IDENTITY, b"my-dealer"), 0);

    let mut buf = [0u8; 4];
    let mut len = buf.len();
    let rc = zmq_getsockopt(s, ZMQ_IDENTITY, buf.as_mut_ptr().cast(), &mut len);
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn getsockopt_null_output_returns_efault() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    let mut len = size_of::<i32>();
    let rc = zmq_getsockopt(s, ZMQ_TYPE, std::ptr::null_mut(), &mut len);
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    let mut ty = 0i32;
    let rc = zmq_getsockopt(
        s,
        ZMQ_TYPE,
        (&mut ty as *mut i32).cast(),
        std::ptr::null_mut(),
    );
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn type_query() {
    let ctx = zmq_ctx_new();

    let push = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(get_i32(push, ZMQ_TYPE), ZMQ_PUSH);

    let pull = zmq_socket(ctx, ZMQ_PULL);
    assert_eq!(get_i32(pull, ZMQ_TYPE), ZMQ_PULL);

    let router = zmq_socket(ctx, ZMQ_ROUTER);
    assert_eq!(get_i32(router, ZMQ_TYPE), ZMQ_ROUTER);

    zmq_close(push);
    zmq_close(pull);
    zmq_close(router);
    zmq_ctx_term(ctx);
}

#[test]
fn rcvmore_initially_false() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PULL);
    assert_eq!(get_i32(s, ZMQ_RCVMORE), 0);
    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn reconnect_ivl_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_RECONNECT_IVL), 100);

    set_i32(s, ZMQ_RECONNECT_IVL, 200);
    assert_eq!(get_i32(s, ZMQ_RECONNECT_IVL), 200);

    set_i32(s, ZMQ_RECONNECT_IVL_MAX, 5000);
    assert_eq!(get_i32(s, ZMQ_RECONNECT_IVL_MAX), 5000);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn heartbeat_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    set_i32(s, ZMQ_HEARTBEAT_IVL, 500);
    assert_eq!(get_i32(s, ZMQ_HEARTBEAT_IVL), 500);

    set_i32(s, ZMQ_HEARTBEAT_TTL, 3000);
    assert_eq!(get_i32(s, ZMQ_HEARTBEAT_TTL), 3000);

    set_i32(s, ZMQ_HEARTBEAT_TIMEOUT, 10000);
    assert_eq!(get_i32(s, ZMQ_HEARTBEAT_TIMEOUT), 10000);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

/// A PING carries the TTL as 16 bits that count tenths of a second.
#[test]
fn heartbeat_ttl_is_what_a_ping_can_carry() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    for (set, get) in [(3299, 3200), (99, 0), (6_553_599, 6_553_500)] {
        assert_eq!(set_i32(s, ZMQ_HEARTBEAT_TTL, set), 0);
        assert_eq!(get_i32(s, ZMQ_HEARTBEAT_TTL), get);
    }

    for refused in [6_553_600, -100] {
        assert_eq!(set_i32(s, ZMQ_HEARTBEAT_TTL, refused), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    }

    assert_eq!(get_i32(s, ZMQ_HEARTBEAT_TTL), 6_553_500);
    let endpoint = std::ffi::CString::new("tcp://127.0.0.1:*").unwrap();
    assert_eq!(omq_zmq::zmq_bind(s, endpoint.as_ptr()), 0);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn handshake_ivl_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_HANDSHAKE_IVL), 10_000);

    set_i32(s, ZMQ_HANDSHAKE_IVL, 10);
    assert_eq!(get_i32(s, ZMQ_HANDSHAKE_IVL), 10);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn maxmsgsize_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i64(s, ZMQ_MAXMSGSIZE), -1);

    set_i64(s, ZMQ_MAXMSGSIZE, 1024 * 1024);
    assert_eq!(get_i64(s, ZMQ_MAXMSGSIZE), 1024 * 1024);

    set_i64(s, ZMQ_MAXMSGSIZE, -1);
    assert_eq!(get_i64(s, ZMQ_MAXMSGSIZE), -1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn arena_threshold_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i64(s, OMQ_ARENA_THRESHOLD), 4 * 1024);

    assert_eq!(set_i64(s, OMQ_ARENA_THRESHOLD, 2048), 0);
    assert_eq!(get_i64(s, OMQ_ARENA_THRESHOLD), 2048);

    assert_eq!(set_i64(s, OMQ_ARENA_THRESHOLD, 0), 0);
    assert_eq!(get_i64(s, OMQ_ARENA_THRESHOLD), 0);

    assert_eq!(set_i64(s, OMQ_ARENA_THRESHOLD, -1), 0);
    assert_eq!(get_i64(s, OMQ_ARENA_THRESHOLD), 4 * 1024);

    assert_eq!(set_i64(s, OMQ_ARENA_THRESHOLD, -2), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i64(s, OMQ_ARENA_THRESHOLD), 4 * 1024);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn omq_on_mute_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, OMQ_ON_MUTE), OMQ_ON_MUTE_BLOCK);

    assert_eq!(set_i32(s, OMQ_ON_MUTE, OMQ_ON_MUTE_DROP_NEWEST), 0);
    assert_eq!(get_i32(s, OMQ_ON_MUTE), OMQ_ON_MUTE_DROP_NEWEST);

    assert_eq!(set_i32(s, OMQ_ON_MUTE, OMQ_ON_MUTE_DROP_OLDEST), 0);
    assert_eq!(get_i32(s, OMQ_ON_MUTE), OMQ_ON_MUTE_DROP_OLDEST);

    assert_eq!(set_i32(s, OMQ_ON_MUTE, OMQ_ON_MUTE_BLOCK), 0);
    assert_eq!(get_i32(s, OMQ_ON_MUTE), OMQ_ON_MUTE_BLOCK);

    assert_eq!(set_i32(s, OMQ_ON_MUTE, 99), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, OMQ_ON_MUTE), OMQ_ON_MUTE_BLOCK);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn omq_workload_profile_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_DEALER);

    assert_eq!(get_i32(s, OMQ_WORKLOAD_PROFILE), OMQ_WORKLOAD_DEFAULT);

    assert_eq!(set_i32(s, OMQ_WORKLOAD_PROFILE, OMQ_WORKLOAD_LATENCY), 0);
    assert_eq!(get_i32(s, OMQ_WORKLOAD_PROFILE), OMQ_WORKLOAD_LATENCY);

    assert_eq!(set_i32(s, OMQ_WORKLOAD_PROFILE, OMQ_WORKLOAD_THROUGHPUT), 0);
    assert_eq!(get_i32(s, OMQ_WORKLOAD_PROFILE), OMQ_WORKLOAD_THROUGHPUT);

    assert_eq!(set_i32(s, OMQ_WORKLOAD_PROFILE, OMQ_WORKLOAD_DEFAULT), 0);
    assert_eq!(get_i32(s, OMQ_WORKLOAD_PROFILE), OMQ_WORKLOAD_DEFAULT);

    assert_eq!(set_i32(s, OMQ_WORKLOAD_PROFILE, 99), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, OMQ_WORKLOAD_PROFILE), OMQ_WORKLOAD_DEFAULT);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn updated_compression_after_materialization_is_validated_before_dns() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(
        zmq_bind(socket, c"inproc://codec-snapshot-validation".as_ptr()),
        0
    );

    assert_eq!(
        set_bytes(socket, OMQ_COMPRESSION_DICT, b"invalid-zstd-dictionary"),
        0
    );

    assert_eq!(
        zmq_connect(socket, c"zstd+tcp://codec-snapshot.invalid:1".as_ptr()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(
        zmq_bind(socket, c"zstd+tcp://codec-snapshot.invalid:2".as_ptr()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn curve_overlay_can_change_on_a_materialized_socket() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(
        zmq_bind(socket, c"inproc://codec-snapshot-curve".as_ptr()),
        0
    );
    // The endpoint keeps its mechanism. The next one takes the new one.
    assert_eq!(set_i32(socket, ZMQ_CURVE_SERVER, 1), 0);
    assert_eq!(get_i32(socket, ZMQ_CURVE_SERVER), 1);

    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn omq_compression_options_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, OMQ_COMPRESSION_LEVEL), 0);
    assert_eq!(set_i32(s, OMQ_COMPRESSION_LEVEL, 1), 0);
    assert_eq!(get_i32(s, OMQ_COMPRESSION_LEVEL), 1);

    assert_eq!(set_i32(s, OMQ_COMPRESSION_LEVEL, -8), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, OMQ_COMPRESSION_LEVEL), 1);

    assert_eq!(set_i32(s, OMQ_COMPRESSION_LEVEL, 5), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, OMQ_COMPRESSION_LEVEL), 1);

    let mut buf = [0u8; 64];
    assert_eq!(get_bytes(s, OMQ_COMPRESSION_DICT, &mut buf), 0);

    assert_eq!(set_bytes(s, OMQ_COMPRESSION_DICT, b"dict-bytes"), 0);
    let len = get_bytes(s, OMQ_COMPRESSION_DICT, &mut buf);
    assert_eq!(&buf[..len], b"dict-bytes");

    assert_eq!(set_bytes(s, OMQ_COMPRESSION_DICT, b""), 0);
    assert_eq!(get_bytes(s, OMQ_COMPRESSION_DICT, &mut buf), 0);

    let too_big = vec![0u8; 8 * 1024 + 1];
    assert_eq!(set_bytes(s, OMQ_COMPRESSION_DICT, &too_big), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(get_i32(s, OMQ_COMPRESSION_AUTO_TRAIN), 0);
    assert_eq!(set_i32(s, OMQ_COMPRESSION_AUTO_TRAIN, 1), 0);
    assert_eq!(get_i32(s, OMQ_COMPRESSION_AUTO_TRAIN), 1);
    assert_eq!(set_i32(s, OMQ_COMPRESSION_AUTO_TRAIN, 0), 0);
    assert_eq!(get_i32(s, OMQ_COMPRESSION_AUTO_TRAIN), 0);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn router_mandatory_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_ROUTER);

    assert_eq!(get_i32(s, ZMQ_ROUTER_MANDATORY), 0);
    set_i32(s, ZMQ_ROUTER_MANDATORY, 1);
    assert_eq!(get_i32(s, ZMQ_ROUTER_MANDATORY), 1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn conflate_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_SUB);

    assert_eq!(get_i32(s, ZMQ_CONFLATE), 0);
    set_i32(s, ZMQ_CONFLATE, 1);
    assert_eq!(get_i32(s, ZMQ_CONFLATE), 1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

/// The usual order of a subscriber: topics, options, connect. As in libzmq, the
/// options apply, and the topics keep their order.
#[test]
fn options_set_after_subscribe_or_join_apply() {
    const ZMQ_SUBSCRIBE: i32 = 6;
    const ZMQ_UNSUBSCRIBE: i32 = 7;
    const ZMQ_RADIO: i32 = 14;
    const ZMQ_DISH: i32 = 15;
    let ctx = zmq_ctx_new();
    for (publisher, subscriber) in [(ZMQ_PUB, ZMQ_SUB), (ZMQ_RADIO, ZMQ_DISH)] {
        let radio = publisher == ZMQ_RADIO;
        let publisher = zmq_socket(ctx, publisher);
        let subscriber = zmq_socket(ctx, subscriber);
        if radio {
            assert_eq!(omq_zmq::zmq_join(subscriber, c"A".as_ptr()), 0);
            assert_eq!(omq_zmq::zmq_leave(subscriber, c"A".as_ptr()), 0);
            assert_eq!(omq_zmq::zmq_join(subscriber, c"B".as_ptr()), 0);
        } else {
            for (option, topic) in [
                (ZMQ_SUBSCRIBE, b"A"),
                (ZMQ_UNSUBSCRIBE, b"A"),
                (ZMQ_SUBSCRIBE, b"B"),
            ] {
                assert_eq!(set_bytes(subscriber, option, topic), 0);
            }
        }
        assert_eq!(set_i32(subscriber, ZMQ_CONFLATE, 1), 0);
        assert_eq!(set_i32(subscriber, ZMQ_RCVTIMEO, 5000), 0);
        let endpoint = c"inproc://options-after-topics".as_ptr();
        assert_eq!(zmq_bind(publisher, endpoint), 0);
        assert_eq!(zmq_connect(subscriber, endpoint), 0);

        for body in ["B1", "B2", "A3"] {
            if radio {
                send_to_group(publisher, &body[..1], body);
            } else {
                assert_eq!(zmq_send(publisher, body.as_ptr().cast(), 2, 0), 2);
            }
        }
        std::thread::sleep(Duration::from_millis(100));

        let mut buf = [0u8; 8];
        assert_eq!(zmq_recv(subscriber, buf.as_mut_ptr().cast(), 8, 0), 2);
        assert_eq!(&buf[..2], b"B2", "the last message, conflated");
        assert_eq!(
            zmq_recv(subscriber, buf.as_mut_ptr().cast(), 8, ZMQ_DONTWAIT),
            -1
        );
        zmq_close(subscriber);
        zmq_close(publisher);
    }
    zmq_ctx_term(ctx);
}

fn send_to_group(radio: *mut c_void, group: &str, body: &str) {
    let group = std::ffi::CString::new(group).unwrap();
    let mut message = [0u64; 8];
    let message = message.as_mut_ptr().cast();
    assert_eq!(omq_zmq::zmq_msg_init_size(message, body.len()), 0);
    // SAFETY: the message has `body.len()` writable bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(
            body.as_ptr(),
            omq_zmq::zmq_msg_data(message).cast(),
            body.len(),
        );
    }
    assert_eq!(omq_zmq::zmq_msg_set_group(message, group.as_ptr()), 0);
    assert_eq!(omq_zmq::zmq_msg_send(message, radio, 0), 2);
}

/// As in libzmq, only some socket types keep just the latest message.
#[test]
fn conflate_has_no_effect_on_other_types() {
    let ctx = zmq_ctx_new();
    for kind in 0..=11 {
        let s = zmq_socket(ctx, kind);
        set_i32(s, ZMQ_CONFLATE, 1);
        assert_eq!(zmq_bind(s, c"tcp://127.0.0.1:0".as_ptr()), 0, "{kind}");
        zmq_close(s);
    }

    let endpoint = c"inproc://conflate-pair".as_ptr();
    let pair = [(); 2].map(|()| zmq_socket(ctx, ZMQ_PAIR));
    for s in pair {
        set_i32(s, ZMQ_CONFLATE, 1);
    }
    assert_eq!(zmq_bind(pair[0], endpoint), 0);
    assert_eq!(zmq_connect(pair[1], endpoint), 0);
    for message in [b"1", b"2", b"3"] {
        assert_eq!(zmq_send(pair[1], message.as_ptr().cast(), 1, 0), 1);
    }
    for message in [b"1", b"2", b"3"] {
        let mut body = [0_u8];
        assert_eq!(zmq_recv(pair[0], body.as_mut_ptr().cast(), 1, 0), 1);
        assert_eq!(body, *message);
    }

    for s in pair {
        zmq_close(s);
    }
    zmq_ctx_term(ctx);
}

/// In libzmq a SUB with the option keeps only the latest message. An XPUB and an
/// XSUB keep them all.
#[test]
fn conflate_has_no_effect_on_xpub_and_xsub() {
    const MESSAGES: [&[u8; 1]; 3] = [b"1", b"2", b"3"];

    let ctx = zmq_ctx_new();
    let (publisher, subscriber) = (zmq_socket(ctx, ZMQ_XPUB), zmq_socket(ctx, ZMQ_XSUB));
    for s in [publisher, subscriber] {
        set_i32(s, ZMQ_CONFLATE, 1);
        set_i32(s, ZMQ_RCVTIMEO, 5000);
    }
    assert_eq!(zmq_bind(publisher, c"tcp://127.0.0.1:0".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(publisher);
    assert_eq!(zmq_connect(subscriber, endpoint.as_ptr()), 0);

    let all_arrive = |from, to, prefix: u8| {
        for message in MESSAGES {
            let message = [prefix, message[0]];
            assert_eq!(zmq_send(from, message.as_ptr().cast(), 2, 0), 2);
        }
        // All of them are there before the first receive.
        std::thread::sleep(Duration::from_millis(500));
        for message in MESSAGES {
            let mut body = [0_u8; 2];
            assert_eq!(zmq_recv(to, body.as_mut_ptr().cast(), 2, 0), 2);
            assert_eq!(body, [prefix, message[0]]);
        }
    };
    all_arrive(subscriber, publisher, 1);
    // This subscription matches all that follows.
    let mut body = [0_u8; 2];
    assert_eq!(zmq_send(subscriber, b"\x01m".as_ptr().cast(), 2, 0), 2);
    assert_eq!(zmq_recv(publisher, body.as_mut_ptr().cast(), 2, 0), 2);
    all_arrive(publisher, subscriber, b'm');

    for s in [publisher, subscriber] {
        assert_eq!(zmq_close(s), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn tcp_keepalive_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    set_i32(s, ZMQ_TCP_KEEPALIVE, 1);
    assert_eq!(get_i32(s, ZMQ_TCP_KEEPALIVE), 1);

    set_i32(s, ZMQ_TCP_KEEPALIVE_CNT, 5);
    assert_eq!(get_i32(s, ZMQ_TCP_KEEPALIVE_CNT), 5);

    set_i32(s, ZMQ_TCP_KEEPALIVE_IDLE, 120);
    assert_eq!(get_i32(s, ZMQ_TCP_KEEPALIVE_IDLE), 120);

    set_i32(s, ZMQ_TCP_KEEPALIVE_INTVL, 30);
    assert_eq!(get_i32(s, ZMQ_TCP_KEEPALIVE_INTVL), 30);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn tcp_maxrt_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_TCP_MAXRT), 0);
    assert_eq!(set_i32(s, ZMQ_TCP_MAXRT, 1500), 0);
    assert_eq!(get_i32(s, ZMQ_TCP_MAXRT), 1500);
    assert_eq!(set_i32(s, ZMQ_TCP_MAXRT, -1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, ZMQ_TCP_MAXRT), 1500);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn sndbuf_rcvbuf_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    // -1 leaves the size to the operating system.
    assert_eq!(get_i32(s, ZMQ_SNDBUF), -1);
    assert_eq!(get_i32(s, ZMQ_RCVBUF), -1);

    set_i32(s, ZMQ_SNDBUF, 65_536);
    assert_eq!(get_i32(s, ZMQ_SNDBUF), 65_536);

    set_i32(s, ZMQ_RCVBUF, 131_072);
    assert_eq!(get_i32(s, ZMQ_RCVBUF), 131_072);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn mechanism_default_null() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_NULL);
    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_server_mechanism() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    set_i32(s, ZMQ_PLAIN_SERVER, 1);
    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_PLAIN);
    assert_eq!(get_i32(s, ZMQ_PLAIN_SERVER), 1);

    set_i32(s, ZMQ_PLAIN_SERVER, 0);
    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_NULL);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_client_username_password() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    set_bytes(s, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(s, ZMQ_PLAIN_PASSWORD, b"secret123");

    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_PLAIN);

    let mut buf = [0u8; 64];
    let len = get_bytes(s, ZMQ_PLAIN_USERNAME, &mut buf);
    assert_eq!(&buf[..len - 1], b"alice");

    let len = get_bytes(s, ZMQ_PLAIN_PASSWORD, &mut buf);
    assert_eq!(&buf[..len - 1], b"secret123");

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_server_mechanism() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    set_i32(s, ZMQ_CURVE_SERVER, 1);
    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_CURVE);
    assert_eq!(get_i32(s, ZMQ_CURVE_SERVER), 1);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_client_keys_binary() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    let pub_key = [0x42u8; 32];
    let sec_key = [0x43u8; 32];
    let srv_key = [0x44u8; 32];

    set_bytes(s, ZMQ_CURVE_PUBLICKEY, &pub_key);
    set_bytes(s, ZMQ_CURVE_SECRETKEY, &sec_key);
    set_bytes(s, ZMQ_CURVE_SERVERKEY, &srv_key);

    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_CURVE);

    let mut buf = [0u8; 32];
    let mut sz = 32usize;
    zmq_getsockopt(s, ZMQ_CURVE_PUBLICKEY, buf.as_mut_ptr().cast(), &mut sz);
    assert_eq!(sz, 32);
    assert_eq!(buf, pub_key);

    zmq_getsockopt(s, ZMQ_CURVE_SECRETKEY, buf.as_mut_ptr().cast(), &mut sz);
    assert_eq!(buf, sec_key);

    zmq_getsockopt(s, ZMQ_CURVE_SERVERKEY, buf.as_mut_ptr().cast(), &mut sz);
    assert_eq!(buf, srv_key);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_client_keys_z85() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    let mut pub_z85 = [0u8; 41];
    let mut sec_z85 = [0u8; 41];
    omq_zmq::zmq_curve_keypair(pub_z85.as_mut_ptr().cast(), sec_z85.as_mut_ptr().cast());

    set_bytes(s, ZMQ_CURVE_PUBLICKEY, &pub_z85[..40]);
    set_bytes(s, ZMQ_CURVE_SECRETKEY, &sec_z85[..40]);
    set_bytes(s, ZMQ_CURVE_SERVERKEY, &pub_z85[..40]);

    assert_eq!(get_i32(s, ZMQ_MECHANISM), ZMQ_CURVE);

    let mut out = [0u8; 41];
    let mut sz = 41usize;
    zmq_getsockopt(s, ZMQ_CURVE_PUBLICKEY, out.as_mut_ptr().cast(), &mut sz);
    assert_eq!(sz, 41);
    assert_eq!(&out[..40], &pub_z85[..40]);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

// --- New option round-trips ---

const ZMQ_BACKLOG: i32 = 19;
const ZMQ_IMMEDIATE: i32 = 39;
const ZMQ_IPV6: i32 = 42;
const ZMQ_PROBE_ROUTER: i32 = 51;
const ZMQ_REQ_CORRELATE: i32 = 52;
const ZMQ_REQ_RELAXED: i32 = 53;
const ZMQ_ROUTER_HANDOVER: i32 = 56;
const ZMQ_XPUB_NODROP: i32 = 69;
const ZMQ_CONNECT_TIMEOUT: i32 = 79;
const ZMQ_LAST_ENDPOINT: i32 = 32;
const ZMQ_EVENTS: i32 = 15;
const ZMQ_POLLIN_: i32 = 1;
const ZMQ_POLLOUT_: i32 = 2;
const ZMQ_WSS_KEY_PEM: i32 = 103;
const ZMQ_WSS_CERT_PEM: i32 = 104;
const ZMQ_WSS_TRUST_PEM: i32 = 105;
const ZMQ_WSS_HOSTNAME: i32 = 106;
const ZMQ_WSS_TRUST_SYSTEM: i32 = 107;

#[test]
fn ipv6_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(get_i32(s, ZMQ_IPV6), 0);
    set_i32(s, ZMQ_IPV6, 1);
    assert_eq!(get_i32(s, ZMQ_IPV6), 1);
    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn backlog_defaults_to_1024_and_rejects_negative() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PULL);

    assert_eq!(get_i32(s, ZMQ_BACKLOG), 1024);
    assert_eq!(set_i32(s, ZMQ_BACKLOG, 4096), 0);
    assert_eq!(get_i32(s, ZMQ_BACKLOG), 4096);
    assert_eq!(set_i32(s, ZMQ_BACKLOG, -1), -1);
    assert_eq!(get_i32(s, ZMQ_BACKLOG), 4096);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn flags_and_connect_timeout_roundtrip() {
    let ctx = zmq_ctx_new();
    for (kind, option, value) in [
        (ZMQ_PUSH, ZMQ_IMMEDIATE, 1),
        (ZMQ_PUSH, ZMQ_CONNECT_TIMEOUT, 5000),
        (ZMQ_REQ, ZMQ_PROBE_ROUTER, 1),
        (ZMQ_REQ, ZMQ_REQ_CORRELATE, 1),
        (ZMQ_REQ, ZMQ_REQ_RELAXED, 1),
        (ZMQ_XPUB, ZMQ_XPUB_NODROP, 1),
    ] {
        let s = zmq_socket(ctx, kind);
        assert_eq!(set_i32(s, option, value), 0);
        assert_eq!(get_i32(s, option), value);
        zmq_close(s);
    }
    zmq_ctx_term(ctx);
}

/// Each with `EINVAL`, as in libzmq.
#[test]
fn options_of_other_sockets_and_bad_values_are_refused() {
    fn refuse(socket: *mut c_void, option: i32, value: &[u8]) {
        let rc = set_bytes(socket, option, value);
        let refused = (rc, omq_zmq::zmq_errno());
        assert_eq!(refused, (-1, libc::EINVAL), "option {option}: {value:?}");
    }

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let one = 1_i32.to_ne_bytes();

    // Read-only, or of another socket type or the context.
    let state = [13, 14, 15, ZMQ_TYPE, 32, ZMQ_MECHANISM, 81, 116];
    let types = [6, 7, 33, 40, 41, 51, 52, 53, 56, 61, 69, 70, 71, 72, 73, 78];
    // GSSAPI, which this library does not have.
    let gssapi = [62, 63, 64, 65, 90, 91];
    for option in state.iter().chain(&types).chain(&gssapi) {
        refuse(push, *option, &one);
    }

    // Metadata, which no peer would find.
    refuse(push, 95, b"X-key:value");
    // A ROUTER that speaks plain TCP.
    let router = zmq_socket(ctx, ZMQ_ROUTER);
    refuse(router, 41, &one);
    assert_eq!(set_bytes(router, 41, &0_i32.to_ne_bytes()), 0);
    zmq_close(router);

    // The traffic would not go through this proxy.
    refuse(push, 68, b"127.0.0.1:1080");
    assert_eq!(set_bytes(push, 68, b""), 0);

    for (option, values) in [
        (ZMQ_LINGER, [-2, i32::MIN]),
        (ZMQ_SNDTIMEO, [-2, i32::MIN]),
        (ZMQ_RCVTIMEO, [-2, i32::MIN]),
        (ZMQ_RECONNECT_IVL, [-2, i32::MIN]),
        (ZMQ_RECONNECT_IVL_MAX, [-1, i32::MIN]),
        (ZMQ_HANDSHAKE_IVL, [-1, i32::MIN]),
        (ZMQ_HEARTBEAT_IVL, [-1, i32::MIN]),
        (ZMQ_HEARTBEAT_TIMEOUT, [-1, i32::MIN]),
        (ZMQ_HEARTBEAT_TTL, [-100, 6_553_600]),
        (ZMQ_CONNECT_TIMEOUT, [-1, i32::MIN]),
        (ZMQ_IMMEDIATE, [-1, 2]),
        (ZMQ_CONFLATE, [-1, 2]),
        (ZMQ_CURVE_SERVER, [-1, 2]),
        (ZMQ_PLAIN_SERVER, [-1, 2]),
        (ZMQ_TCP_KEEPALIVE, [-2, 2]),
        (ZMQ_SNDBUF, [-2, i32::MIN]),
    ] {
        let before = get_i32(push, option);
        for value in values {
            refuse(push, option, &value.to_ne_bytes());
        }
        refuse(push, option, &1_i64.to_ne_bytes());
        refuse(push, option, &[1]);
        assert_eq!(get_i32(push, option), before);
    }

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn wss_options_roundtrip() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(get_i32(s, ZMQ_WSS_TRUST_SYSTEM), 1);

    assert_eq!(set_bytes(s, ZMQ_WSS_KEY_PEM, b"server-key"), 0);
    assert_eq!(set_bytes(s, ZMQ_WSS_CERT_PEM, b"server-cert"), 0);
    assert_eq!(set_bytes(s, ZMQ_WSS_TRUST_PEM, b"trust-cert"), 0);
    assert_eq!(set_bytes(s, ZMQ_WSS_HOSTNAME, b"example.test"), 0);
    assert_eq!(set_i32(s, ZMQ_WSS_TRUST_SYSTEM, 0), 0);

    let mut buf = [0u8; 64];

    let len = get_bytes(s, ZMQ_WSS_KEY_PEM, &mut buf);
    assert_eq!(&buf[..len], b"server-key");

    let len = get_bytes(s, ZMQ_WSS_CERT_PEM, &mut buf);
    assert_eq!(&buf[..len], b"server-cert");

    let len = get_bytes(s, ZMQ_WSS_TRUST_PEM, &mut buf);
    assert_eq!(&buf[..len], b"trust-cert");

    let len = get_bytes(s, ZMQ_WSS_HOSTNAME, &mut buf);
    let hostname = std::ffi::CStr::from_bytes_until_nul(&buf[..len])
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(hostname, "example.test");
    assert_eq!(get_i32(s, ZMQ_WSS_TRUST_SYSTEM), 0);

    assert_eq!(set_bytes(s, ZMQ_WSS_KEY_PEM, b""), 0);
    let len = get_bytes(s, ZMQ_WSS_KEY_PEM, &mut buf);
    assert_eq!(len, 0);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn silent_noop_options_accepted() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_ROUTER);

    for opt in [8, 9, 25, 57, 61, 74, 80, 96, 97] {
        assert_eq!(set_i32(s, opt, 1), 0, "option {opt} should be accepted");
    }
    assert_eq!(set_bytes(s, 4, &1_u64.to_ne_bytes()), 0);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[cfg(not(target_os = "linux"))]
#[test]
fn a_device_to_bind_to_is_refused() {
    const ZMQ_BINDTODEVICE: i32 = 92;
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_ROUTER);
    assert_eq!(set_bytes(s, ZMQ_BINDTODEVICE, b"lo"), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn zap_options_roundtrip() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);

    assert_eq!(set_bytes(socket, ZMQ_ZAP_DOMAIN, b"global"), 0);
    let mut domain = [0u8; 16];
    let len = get_bytes(socket, ZMQ_ZAP_DOMAIN, &mut domain);
    assert_eq!(&domain[..len], b"global\0");

    zmq_close(socket);
    zmq_ctx_term(ctx);
}

#[test]
fn last_endpoint_after_bind() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PULL);
    let addr = helpers::bind_random_tcp(s);
    let addr_str = addr.to_str().unwrap();

    let mut buf = [0u8; 256];
    let len = get_bytes(s, ZMQ_LAST_ENDPOINT, &mut buf);
    let got = std::ffi::CStr::from_bytes_until_nul(&buf[..len])
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(got, addr_str);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn events_after_send() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = std::ffi::CString::new("inproc://test-events").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(std::time::Duration::from_millis(20));

    let events = get_i32(push, ZMQ_EVENTS);
    assert_ne!(events & ZMQ_POLLOUT_, 0, "push should be writable");

    zmq_send(push, b"ev".as_ptr().cast(), 2, 0);
    std::thread::sleep(std::time::Duration::from_millis(20));

    let events = get_i32(pull, ZMQ_EVENTS);
    assert_ne!(
        events & ZMQ_POLLIN_,
        0,
        "pull should be readable after send"
    );

    let mut buf = [0u8; 16];
    let timeo: i32 = 500;
    zmq_setsockopt(pull, 27, (&timeo as *const i32).cast(), 4);
    zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);

    let events = get_i32(pull, ZMQ_EVENTS);
    assert_eq!(
        events & ZMQ_POLLIN_,
        0,
        "pull should not be readable after drain"
    );

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn router_handover_round_trips() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_ROUTER);
    assert_eq!(get_i32(s, ZMQ_ROUTER_HANDOVER), 1);
    assert_eq!(set_i32(s, ZMQ_ROUTER_HANDOVER, 1), 0);
    assert_eq!(get_i32(s, ZMQ_ROUTER_HANDOVER), 1);
    for value in [2, i32::MAX] {
        assert_eq!(set_i32(s, ZMQ_ROUTER_HANDOVER, value), 0);
        assert_eq!(get_i32(s, ZMQ_ROUTER_HANDOVER), 1);
    }
    assert_eq!(set_i32(s, ZMQ_ROUTER_HANDOVER, -1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(s, ZMQ_ROUTER_HANDOVER), 1);
    assert_eq!(set_i32(s, ZMQ_ROUTER_HANDOVER, 0), 0);
    assert_eq!(get_i32(s, ZMQ_ROUTER_HANDOVER), 0);
    zmq_close(s);
    zmq_ctx_term(ctx);
}

// --- IPv6 ---

#[test]
fn ipv6_tcp_push_pull() {
    // Check if IPv6 loopback is available.
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipping: IPv6 loopback not available");
        return;
    }

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let bind_addr = std::ffi::CString::new("tcp://[::1]:0").unwrap();
    zmq_bind(pull, bind_addr.as_ptr());
    let mut ep_buf = [0u8; 256];
    let ep_len = get_bytes(pull, ZMQ_LAST_ENDPOINT, &mut ep_buf);
    let connect_addr = std::ffi::CStr::from_bytes_until_nul(&ep_buf[..ep_len]).unwrap();
    zmq_connect(push, connect_addr.as_ptr());
    std::thread::sleep(std::time::Duration::from_millis(100));

    let timeo: i32 = 2000;
    zmq_setsockopt(push, 28, (&timeo as *const i32).cast(), 4);
    zmq_setsockopt(pull, 27, (&timeo as *const i32).cast(), 4);

    let rc = zmq_send(push, b"ipv6!".as_ptr().cast(), 5, 0);
    assert_eq!(rc, 5, "IPv6 send failed (errno={})", omq_zmq::zmq_errno());

    let mut buf = [0u8; 32];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5, "IPv6 recv failed (errno={})", omq_zmq::zmq_errno());
    assert_eq!(&buf[..5], b"ipv6!");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn ipv6_req_rep() {
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipping: IPv6 loopback not available");
        return;
    }

    let ctx = zmq_ctx_new();
    let rep = zmq_socket(ctx, 4); // ZMQ_REP
    let req = zmq_socket(ctx, 3); // ZMQ_REQ

    let bind_addr = std::ffi::CString::new("tcp://[::1]:0").unwrap();
    zmq_bind(rep, bind_addr.as_ptr());
    let mut ep_buf = [0u8; 256];
    let ep_len = get_bytes(rep, ZMQ_LAST_ENDPOINT, &mut ep_buf);
    let connect_addr = std::ffi::CStr::from_bytes_until_nul(&ep_buf[..ep_len]).unwrap();
    zmq_connect(req, connect_addr.as_ptr());
    std::thread::sleep(std::time::Duration::from_millis(100));

    let timeo: i32 = 2000;
    zmq_setsockopt(rep, 27, (&timeo as *const i32).cast(), 4);
    zmq_setsockopt(rep, 28, (&timeo as *const i32).cast(), 4);
    zmq_setsockopt(req, 27, (&timeo as *const i32).cast(), 4);
    zmq_setsockopt(req, 28, (&timeo as *const i32).cast(), 4);

    zmq_send(req, b"ping6".as_ptr().cast(), 5, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(rep, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"ping6");

    zmq_send(rep, b"pong6".as_ptr().cast(), 5, 0);
    let rc = zmq_recv(req, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"pong6");

    zmq_close(req);
    zmq_close(rep);
    zmq_ctx_term(ctx);
}

#[test]
fn unbracketed_ipv6_tcp_endpoints_take_the_port_after_the_last_colon() {
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipping: IPv6 loopback not available");
        return;
    }

    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(zmq_bind(pull, c"tcp://::1:*".as_ptr()), 0);

    let mut ep_buf = [0u8; 256];
    let ep_len = get_bytes(pull, ZMQ_LAST_ENDPOINT, &mut ep_buf);
    let bound = std::ffi::CStr::from_bytes_until_nul(&ep_buf[..ep_len])
        .unwrap()
        .to_str()
        .unwrap();
    let port = bound.strip_prefix("tcp://[::1]:").expect(bound);
    let unbracketed = std::ffi::CString::new(format!("tcp://::1:{port}")).unwrap();
    assert_eq!(zmq_connect(push, unbracketed.as_ptr()), 0);

    let timeo: i32 = 2000;
    set_i32(push, ZMQ_SNDTIMEO, timeo);
    set_i32(pull, ZMQ_RCVTIMEO, timeo);
    assert_eq!(zmq_send(push, b"bare".as_ptr().cast(), 4, 0), 4);
    let mut buf = [0u8; 8];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 4);
    assert_eq!(&buf[..4], b"bare");
    assert_eq!(zmq_unbind(pull, unbracketed.as_ptr()), 0);

    // With no port, `::1` splits into host `:` and port `1`, as in libzmq.
    assert_eq!(zmq_bind(pull, c"tcp://::1".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Non-UTF-8 bytes in a Z85 key slot must not cause UB or install a zero key.
#[test]
fn curve_key_non_utf8_returns_einval() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    // 40 bytes with invalid UTF-8 (0xFF is never valid).
    let bad_z85 = [0xFFu8; 40];
    let rc = zmq_setsockopt(
        s,
        ZMQ_CURVE_SERVERKEY,
        bad_z85.as_ptr().cast(),
        bad_z85.len(),
    );
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_key_short_z85_returns_einval() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_REQ);

    let short_z85 = [b'0'; 39];
    let rc = zmq_setsockopt(
        s,
        ZMQ_CURVE_SERVERKEY,
        short_z85.as_ptr().cast(),
        short_z85.len(),
    );
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn setsockopt_null_optval_returns_einval() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);

    let rc = zmq_setsockopt(s, ZMQ_SNDHWM, std::ptr::null(), size_of::<i32>());
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let v: i32 = 100;
    let rc = zmq_setsockopt(s, ZMQ_SNDHWM, (&v as *const i32).cast(), 2);
    assert_eq!(rc, -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn ws_origin_allowlist_roundtrip_validation_and_materialization() {
    const OMQ_WS_ALLOWED_ORIGINS: i32 = 1009;
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);
    let mut buffer = [0; 256];
    assert_eq!(get_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, &mut buffer), 0);
    let origins = b"https://app.example.com\nhttp://[::1]:8080";
    assert_eq!(set_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, origins), 0);
    let size = get_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, &mut buffer);
    assert_eq!(&buffer[..size], origins);

    for invalid in [
        "*",
        "null",
        "https://a/path",
        "https://a\n",
        "https://a\n\nhttps://b",
    ] {
        assert_eq!(
            set_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, invalid.as_bytes()),
            -1
        );
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    }

    let size = get_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, &mut buffer);
    assert_eq!(&buffer[..size], origins);
    assert_eq!(set_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, b""), 0);
    assert_eq!(get_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, &mut buffer), 0);

    let endpoint = std::ffi::CString::new("ws://127.0.0.1:0/").unwrap();
    assert_eq!(zmq_bind(socket, endpoint.as_ptr()), 0);
    assert_eq!(set_bytes(socket, OMQ_WS_ALLOWED_ORIGINS, origins), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EBUSY);

    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn ws_ready_peer_limit_roundtrip_validation_and_materialization() {
    const OMQ_WS_MAX_READY_PEERS: i32 = 1010;
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);
    assert_eq!(get_i32(socket, OMQ_WS_MAX_READY_PEERS), 1024);
    assert_eq!(set_i32(socket, OMQ_WS_MAX_READY_PEERS, 7), 0);
    assert_eq!(get_i32(socket, OMQ_WS_MAX_READY_PEERS), 7);

    for invalid in [-1, 0] {
        assert_eq!(set_i32(socket, OMQ_WS_MAX_READY_PEERS, invalid), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    }

    assert_eq!(set_bytes(socket, OMQ_WS_MAX_READY_PEERS, &[1, 2]), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(get_i32(socket, OMQ_WS_MAX_READY_PEERS), 7);

    let endpoint = std::ffi::CString::new("ws://127.0.0.1:0/").unwrap();
    assert_eq!(zmq_bind(socket, endpoint.as_ptr()), 0);
    assert_eq!(set_i32(socket, OMQ_WS_MAX_READY_PEERS, 9), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EBUSY);
    assert_eq!(get_i32(socket, OMQ_WS_MAX_READY_PEERS), 7);

    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn peer_limit_options_default_to_the_c_abi_limits() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);
    assert_eq!(get_i32(socket, OMQ_MAX_MESSAGE_PARTS), 65_536);
    assert_eq!(get_i32(socket, OMQ_MAX_PEER_SUBSCRIPTIONS), 1_048_576);
    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn connect_resolve_can_change_at_any_time() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(get_i32(socket, OMQ_CONNECT_RESOLVE), 0);
    helpers::bind_random_tcp(socket);
    for value in [1, 0] {
        assert_eq!(set_i32(socket, OMQ_CONNECT_RESOLVE, value), 0);
        assert_eq!(get_i32(socket, OMQ_CONNECT_RESOLVE), value);
    }

    assert_eq!(set_i32(socket, OMQ_CONNECT_RESOLVE, 2), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn peer_limit_options_roundtrip_validation_and_materialization() {
    for option in [OMQ_MAX_MESSAGE_PARTS, OMQ_MAX_PEER_SUBSCRIPTIONS] {
        let ctx = zmq_ctx_new();
        let socket = zmq_socket(ctx, ZMQ_PULL);
        assert_eq!(set_i32(socket, option, 7), 0);
        assert_eq!(get_i32(socket, option), 7);
        // -1 is no limit.
        assert_eq!(set_i32(socket, option, -1), 0);
        assert_eq!(get_i32(socket, option), -1);
        assert_eq!(set_i32(socket, option, i32::MAX), 0);
        assert_eq!(get_i32(socket, option), i32::MAX);
        for invalid in [0, -2, i32::MIN] {
            assert_eq!(set_i32(socket, option, invalid), -1);
            assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
        }
        assert_eq!(set_bytes(socket, option, &[1, 2]), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
        assert_eq!(get_i32(socket, option), i32::MAX);
        helpers::bind_random_tcp(socket);
        assert_eq!(set_i32(socket, option, 9), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EBUSY);
        assert_eq!(get_i32(socket, option), i32::MAX);
        assert_eq!(zmq_close(socket), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

fn send_parts(socket: *mut c_void, parts: &[&[u8]]) {
    const ZMQ_SNDMORE: i32 = 2;
    for (index, part) in parts.iter().enumerate() {
        let flags = if index + 1 < parts.len() {
            ZMQ_SNDMORE
        } else {
            0
        };
        let sent = zmq_send(socket, part.as_ptr().cast(), part.len(), flags);
        assert_eq!(usize::try_from(sent), Ok(part.len()));
    }
}

/// A peer that sends more parts than `OMQ_MAX_MESSAGE_PARTS` is disconnected
/// and its message is dropped whole. A message at the limit arrives.
#[test]
fn max_message_parts_drops_an_oversize_multipart_over_tcp() {
    const ZMQ_PAIR: i32 = 0;
    const ZMQ_EVENT_DISCONNECTED: u16 = 0x0200;
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    // The monitor materializes the backend, so the limit is set first.
    assert_eq!(set_i32(pull, OMQ_MAX_MESSAGE_PARTS, 2), 0);
    let monitor_addr = std::ffi::CString::new("inproc://opts-max-parts-monitor").unwrap();
    assert_eq!(
        omq_zmq::zmq_socket_monitor(
            pull,
            monitor_addr.as_ptr(),
            i32::from(ZMQ_EVENT_DISCONNECTED)
        ),
        0
    );
    let monitor = zmq_socket(ctx, ZMQ_PAIR);
    assert_eq!(zmq_connect(monitor, monitor_addr.as_ptr()), 0);
    assert_eq!(set_i32(monitor, ZMQ_RCVTIMEO, 5000), 0);
    assert_eq!(set_i32(pull, ZMQ_RCVTIMEO, 5000), 0);
    let addr = helpers::bind_random_tcp(pull);

    let over = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(set_i32(over, ZMQ_LINGER, 0), 0);
    assert_eq!(set_i32(over, ZMQ_SNDTIMEO, 5000), 0);
    assert_eq!(zmq_connect(over, addr.as_ptr()), 0);
    send_parts(over, &[b"over-1", b"over-2", b"over-3"]);

    // The third part ends the connection: event frame, then endpoint frame.
    let mut event = [0u8; 64];
    let len = zmq_recv(monitor, event.as_mut_ptr().cast(), event.len(), 0);
    assert!(len >= 2, "no monitor event, errno={}", omq_zmq::zmq_errno());
    assert_eq!(
        u16::from_le_bytes([event[0], event[1]]),
        ZMQ_EVENT_DISCONNECTED
    );
    assert!(zmq_recv(monitor, event.as_mut_ptr().cast(), event.len(), 0) > 0);
    assert_eq!(zmq_close(over), 0);

    let within = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(set_i32(within, ZMQ_SNDTIMEO, 5000), 0);
    assert_eq!(zmq_connect(within, addr.as_ptr()), 0);
    send_parts(within, &[b"ok-1", b"ok-2"]);

    // The oversize message would have been queued first.
    let mut buf = [0u8; 16];
    for (expected, more) in [(b"ok-1", 1), (b"ok-2", 0)] {
        let len = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(usize::try_from(len), Ok(expected.len()));
        assert_eq!(&buf[..expected.len()], expected);
        assert_eq!(get_i32(pull, ZMQ_RCVMORE), more);
    }
    assert_eq!(
        zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    assert_eq!(zmq_close(within), 0);
    assert_eq!(zmq_close(monitor), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn an_identity_that_is_too_long_leaves_the_previous_one() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_DEALER);
    assert_eq!(set_bytes(socket, ZMQ_IDENTITY, b"valid\x00suffix"), 0);

    assert_eq!(set_bytes(socket, ZMQ_IDENTITY, &[b'x'; 256]), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    let mut previous = [0; 255];
    let len = get_bytes(socket, ZMQ_IDENTITY, &mut previous);
    assert_eq!(&previous[..len], b"valid\x00suffix");

    // As in libzmq, any other one is fine, also of the form of generated ones.
    for identity in [b"\x00\x01\x02\x03\x04".as_slice(), &[b'x'; 255]] {
        assert_eq!(set_bytes(socket, ZMQ_IDENTITY, identity), 0);
    }
    zmq_close(socket);
    zmq_ctx_term(ctx);
}

/// HWM preallocates queue slots. A huge HWM is clamped instead of aborting
/// on the allocation.
#[test]
fn huge_hwm_values_bind_connect_and_deliver() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);

    assert_eq!(set_i32(pull, ZMQ_RCVHWM, i32::MAX), 0);
    assert_eq!(set_i32(push, ZMQ_SNDHWM, i32::MAX), 0);
    let addr = std::ffi::CString::new("inproc://opts-huge-hwm").unwrap();
    assert_eq!(omq_zmq::zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(omq_zmq::zmq_connect(push, addr.as_ptr()), 0);

    assert_eq!(omq_zmq::zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    let mut buf = [0u8; 4];
    assert_eq!(
        omq_zmq::zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0),
        1
    );

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn router_handover_routes_replies_to_the_selected_owner() {
    for replace in [false, true] {
        let ctx = zmq_ctx_new();
        let router = zmq_socket(ctx, ZMQ_ROUTER);
        let first = zmq_socket(ctx, ZMQ_DEALER);
        let second = zmq_socket(ctx, ZMQ_DEALER);
        let ep = c"inproc://handover-owner";
        for socket in [router, first, second] {
            helpers::set_timeouts(socket, 2000);
            helpers::set_int_opt(socket, ZMQ_LINGER, 0);
            helpers::set_int_opt(socket, ZMQ_RECONNECT_IVL, -1);
        }
        helpers::set_int_opt(router, ZMQ_ROUTER_HANDOVER, i32::from(replace));
        assert_eq!(zmq_bind(router, ep.as_ptr()), 0);
        let mut buf = [0_u8; 16];
        for dealer in [first, second] {
            assert_eq!(
                zmq_setsockopt(dealer, ZMQ_IDENTITY, b"same".as_ptr().cast(), 4),
                0
            );
            assert_eq!(zmq_connect(dealer, ep.as_ptr()), 0);
            if dealer == first || replace {
                assert_eq!(zmq_send(dealer, b"ready".as_ptr().cast(), 5, 0), 5);
                assert_eq!(zmq_recv(router, buf.as_mut_ptr().cast(), 16, 0), 4);
                assert_eq!(&buf[..4], b"same");
                assert_eq!(zmq_recv(router, buf.as_mut_ptr().cast(), 16, 0), 5);
            }
        }
        assert_eq!(zmq_send(router, b"same".as_ptr().cast(), 4, 2), 4);
        assert_eq!(zmq_send(router, b"reply".as_ptr().cast(), 5, 0), 5);
        let owner = if replace { second } else { first };
        assert_eq!(zmq_recv(owner, buf.as_mut_ptr().cast(), 16, 0), 5);
        assert_eq!(&buf[..5], b"reply");
        for socket in [second, first, router] {
            assert_eq!(zmq_close(socket), 0);
        }
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}
