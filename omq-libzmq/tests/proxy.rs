//! `zmq_proxy` tests, including large (>64 KB) message forwarding.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr, clippy::similar_names)]

mod helpers;

use std::ffi::{CString, c_void};
use std::mem::size_of;
use std::time::Duration;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_shutdown, zmq_ctx_term, zmq_errno,
    zmq_getsockopt, zmq_msg_close, zmq_msg_data, zmq_msg_init, zmq_msg_recv, zmq_msg_send,
    zmq_msg_size, zmq_proxy, zmq_proxy_steerable, zmq_recv, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_SNDTIMEO: i32 = 28;

const ETERM: i32 = 156_384_765;

const ZMQ_MSG_WORDS: usize = 64 / size_of::<usize>();

fn set_linger(sock: *mut c_void, ms: i32) {
    helpers::set_int_opt(sock, ZMQ_LINGER, ms);
}

fn rcvmore(sock: *mut c_void) -> bool {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_RCVMORE, (&mut v as *mut i32).cast(), &mut sz);

    v != 0
}

#[repr(C)]
struct ZmqMsg([usize; ZMQ_MSG_WORDS]);

impl ZmqMsg {
    fn zeroed() -> Self {
        Self([0; ZMQ_MSG_WORDS])
    }

    fn new() -> Self {
        let mut m = Self::zeroed();
        zmq_msg_init(m.0.as_mut_ptr().cast());
        m
    }
}

struct ProxyArgs {
    fe: *mut c_void,
    be: *mut c_void,
    cap: *mut c_void,
    ctrl: *mut c_void,
}

// SAFETY: ZMQ sockets are thread-safe when used by one thread at a time.
unsafe impl Send for ProxyArgs {}

/// Run `zmq_proxy` in a thread that returns its result and errno.
fn spawn_plain_proxy(
    fe: *mut c_void,
    be: *mut c_void,
    cap: *mut c_void,
) -> std::thread::JoinHandle<(i32, i32)> {
    let args = ProxyArgs {
        fe,
        be,
        cap,
        ctrl: std::ptr::null_mut(),
    };

    std::thread::spawn(move || {
        let a = args;
        let rc = zmq_proxy(a.fe, a.be, a.cap);
        (rc, zmq_errno())
    })
}

struct SocketArg(*mut c_void);

// SAFETY: tests move each socket to exactly one thread.
unsafe impl Send for SocketArg {}

impl SocketArg {
    fn into_ptr(self) -> *mut c_void {
        self.0
    }
}

/// Run `zmq_proxy_steerable` on its own thread; join for its return code.
fn spawn_proxy(
    fe: *mut c_void,
    be: *mut c_void,
    cap: *mut c_void,
    ctrl: *mut c_void,
) -> std::thread::JoinHandle<i32> {
    let args = ProxyArgs { fe, be, cap, ctrl };
    std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    })
}

/// Send `0..n` as little-endian u32 frames from another thread, retrying
/// each EAGAIN until it is accepted. Join to get the socket back.
fn spawn_counter_sender(src: *mut c_void, n: usize) -> std::thread::JoinHandle<SocketArg> {
    let src_arg = SocketArg(src);
    std::thread::spawn(move || {
        let src = src_arg.into_ptr();
        let mut sent = 0usize;

        while sent < n {
            let data = (sent as u32).to_le_bytes();
            let rc = zmq_send(src, data.as_ptr().cast(), data.len(), ZMQ_DONTWAIT);

            if rc == i32::try_from(data.len()).expect("test payload len fits i32") {
                sent += 1;
            } else {
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        SocketArg(src)
    })
}

/// Receive `count` 4-byte frames, failing on the first short or missing one.
fn recv_u32_frames(sock: *mut c_void, count: usize) {
    let mut buf = [0u8; 4];
    for n in 0..count {
        let rc = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(
            rc,
            4,
            "hot recv {n}/{count} failed (errno={})",
            omq_zmq::zmq_errno()
        );
    }
}

/// Send `0..count` as non-blocking u32 frames; return how many were accepted.
fn send_burst(sock: *mut c_void, count: u32) -> usize {
    let mut sent = 0usize;
    for i in 0..count {
        let data = i.to_le_bytes();
        let rc = zmq_send(sock, data.as_ptr().cast(), data.len(), ZMQ_DONTWAIT);

        if rc == i32::try_from(data.len()).expect("test payload len fits i32") {
            sent += 1;
        }
    }

    sent
}

/// Proxy forwards a small message (well under 64 KB).
#[test]
fn proxy_small_message() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_fe = CString::new("inproc://proxy-fe-small").unwrap();
    let addr_be = CString::new("inproc://proxy-be-small").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-small").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);
    helpers::set_int_opt(src, ZMQ_SNDTIMEO, 5000);

    let args = ProxyArgs {
        fe,
        be,
        cap: std::ptr::null_mut(),
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    let payload = b"small proxy test";
    zmq_send(src, payload.as_ptr().cast(), payload.len(), 0);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc as usize, payload.len());
    assert_eq!(&buf[..payload.len()], payload);

    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    proxy.join().ok();

    zmq_close(src);
    zmq_close(dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_retries_pending_after_inproc_backpressure() {
    const N: usize = 64;

    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    // Small HWMs on the proxy's backend path force EAGAIN inside the proxy.
    let hwm = 16i32;
    helpers::set_int_opt(be, ZMQ_SNDHWM, hwm);
    helpers::set_int_opt(dst, ZMQ_RCVHWM, hwm);

    let addr_fe = CString::new("inproc://proxy-fe-backpressure").unwrap();
    let addr_be = CString::new("inproc://proxy-be-backpressure").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-backpressure").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);

    let proxy = spawn_proxy(fe, be, std::ptr::null_mut(), ctrl_a);
    let sender = spawn_counter_sender(src, N);

    std::thread::sleep(Duration::from_millis(200));

    let mut got = Vec::with_capacity(N);
    let mut buf = [0u8; 4];

    for _ in 0..N {
        let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(rc, 4, "dst recv failed (errno={})", omq_zmq::zmq_errno());
        got.push(u32::from_le_bytes(buf));
    }

    assert_eq!(got, (0..N as u32).collect::<Vec<_>>());

    let src = sender.join().unwrap().0;
    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(src);
    zmq_close(dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_does_not_starve_reverse_direction_when_frontend_is_hot() {
    const HOT_MESSAGES: u32 = 128;

    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PAIR);
    let be = zmq_socket(ctx, ZMQ_PAIR);
    let left = zmq_socket(ctx, ZMQ_PAIR);
    let right = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    // This test builds frontend-to-backend backlog before asserting reverse
    // progress. Keep teardown independent of any late queued sends.
    for sock in [fe, be, left, right, ctrl_a, ctrl_b] {
        set_linger(sock, 0);
    }

    let hwm = 16i32;
    helpers::set_int_opt(be, ZMQ_SNDHWM, hwm);
    helpers::set_int_opt(right, ZMQ_RCVHWM, hwm);

    let addr_fe = CString::new("inproc://proxy-fe-starve").unwrap();
    let addr_be = CString::new("inproc://proxy-be-starve").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-starve").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(left, addr_fe.as_ptr());
    zmq_connect(right, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(left, ZMQ_RCVTIMEO, 5000);
    helpers::set_int_opt(right, ZMQ_SNDTIMEO, 5000);

    let proxy = spawn_proxy(fe, be, std::ptr::null_mut(), ctrl_a);

    let hot_sent = send_burst(left, HOT_MESSAGES);
    assert!(
        hot_sent > hwm as usize,
        "hot path did not build backlog (sent {hot_sent})"
    );

    let payload = b"right-to-left";
    let rc = zmq_send(right, payload.as_ptr().cast(), payload.len(), 0);
    assert_eq!(rc as usize, payload.len());

    let mut buf = [0u8; 64];
    let rc = zmq_recv(left, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc as usize,
        payload.len(),
        "left recv failed (errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..payload.len()], payload);

    helpers::set_int_opt(right, ZMQ_RCVTIMEO, 5000);
    recv_u32_frames(right, hot_sent);

    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(left);
    zmq_close(right);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_multipart_message() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_fe = CString::new("inproc://proxy-fe-multipart").unwrap();
    let addr_be = CString::new("inproc://proxy-be-multipart").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-multipart").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);
    helpers::set_int_opt(src, ZMQ_SNDTIMEO, 5000);

    let args = ProxyArgs {
        fe,
        be,
        cap: std::ptr::null_mut(),
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    zmq_send(src, b"part-a".as_ptr().cast(), 6, ZMQ_SNDMORE);
    zmq_send(src, b"part-b".as_ptr().cast(), 6, 0);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"part-a");
    assert!(rcvmore(dst));
    let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"part-b");
    assert!(!rcvmore(dst));

    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(src);
    zmq_close(dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_capture_gets_copy() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let cap = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let cap_dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_fe = CString::new("inproc://proxy-fe-capture").unwrap();
    let addr_be = CString::new("inproc://proxy-be-capture").unwrap();
    let addr_cap = CString::new("inproc://proxy-cap-capture").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-capture").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(cap, addr_cap.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(cap_dst, addr_cap.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);
    helpers::set_int_opt(cap_dst, ZMQ_RCVTIMEO, 5000);

    let args = ProxyArgs {
        fe,
        be,
        cap,
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    let payload = b"capture copy";
    zmq_send(src, payload.as_ptr().cast(), payload.len(), 0);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc as usize, payload.len());
    assert_eq!(&buf[..payload.len()], payload);
    let rc = zmq_recv(cap_dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc as usize, payload.len());
    assert_eq!(&buf[..payload.len()], payload);

    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(src);
    zmq_close(dst);
    zmq_close(cap_dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(cap);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

/// The capture peer connects late and reads slowly, yet misses nothing.
#[test]
fn proxy_capture_waits_for_its_peer() {
    const MESSAGES: u32 = 3000;

    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let cap = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let cap_dst = zmq_socket(ctx, ZMQ_PULL);

    helpers::set_int_opt(cap, ZMQ_SNDHWM, 10);
    helpers::set_int_opt(cap_dst, ZMQ_RCVHWM, 10);
    helpers::set_int_opt(src, ZMQ_SNDTIMEO, 10_000);
    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 10_000);
    helpers::set_int_opt(cap_dst, ZMQ_RCVTIMEO, 10_000);

    let addr_fe = helpers::bind_random_tcp(fe);
    let addr_be = helpers::bind_random_tcp(be);
    let addr_cap = helpers::bind_random_tcp(cap);
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());

    let proxy = spawn_plain_proxy(fe, be, cap);

    let receive = |socket, expected: u32| {
        let mut buf = [0u8; 4];
        let rc = zmq_recv(socket, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!((rc, u32::from_ne_bytes(buf)), (4, expected));
    };
    let send = |n: u32| {
        assert_eq!(zmq_send(src, n.to_ne_bytes().as_ptr().cast(), 4, 0), 4);
    };

    send(0);
    receive(dst, 0);
    zmq_connect(cap_dst, addr_cap.as_ptr());
    receive(cap_dst, 0);

    let reader = SocketArg(cap_dst);
    let reader = std::thread::spawn(move || {
        let reader = reader;
        std::thread::sleep(Duration::from_millis(100));
        for n in 1..=MESSAGES {
            receive(reader.0, n);
        }
    });
    for n in 1..=MESSAGES {
        send(n);
        receive(dst, n);
    }

    reader.join().unwrap();
    zmq_ctx_shutdown(ctx);
    assert_eq!(proxy.join().unwrap(), (-1, ETERM));

    for socket in [src, dst, cap_dst, fe, be, cap] {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn a_proxy_that_waits_for_its_capture_ends_with_the_context() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let cap = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);

    let addr_fe = helpers::bind_random_tcp(fe);
    let addr_be = helpers::bind_random_tcp(be);
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    let proxy = spawn_plain_proxy(fe, be, cap);

    assert_eq!(zmq_send(src, b"x".as_ptr().cast(), 1, 0), 1);
    let mut buf = [0u8; 1];
    assert_eq!(zmq_recv(dst, buf.as_mut_ptr().cast(), 1, 0), 1);
    std::thread::sleep(Duration::from_millis(50));
    assert!(!proxy.is_finished());

    zmq_ctx_shutdown(ctx);
    assert_eq!(proxy.join().unwrap(), (-1, ETERM));

    for socket in [src, dst, fe, be, cap] {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_pause_resume() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_fe = CString::new("inproc://proxy-fe-pause").unwrap();
    let addr_be = CString::new("inproc://proxy-be-pause").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-ctrl-pause").unwrap();

    zmq_bind(fe, addr_fe.as_ptr());
    zmq_bind(be, addr_be.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 100);

    let args = ProxyArgs {
        fe,
        be,
        cap: std::ptr::null_mut(),
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    zmq_send(ctrl_b, b"PAUSE".as_ptr().cast(), 5, 0);
    std::thread::sleep(Duration::from_millis(100));

    let payload = b"paused payload";
    zmq_send(src, payload.as_ptr().cast(), payload.len(), 0);
    let mut buf = [0u8; 64];
    assert!(zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0) < 0);

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 5000);
    zmq_send(ctrl_b, b"RESUME".as_ptr().cast(), 6, 0);
    let rc = zmq_recv(dst, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc as usize, payload.len());
    assert_eq!(&buf[..payload.len()], payload);

    zmq_send(ctrl_b, b"KILL".as_ptr().cast(), 4, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(src);
    zmq_close(dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

/// Read the eight numbers with which a proxy answers `STATISTICS`.
fn recv_statistics(sock: *mut c_void) -> [u64; 8] {
    std::array::from_fn(|i| {
        let mut number = [0u8; 8];
        assert_eq!(zmq_recv(sock, number.as_mut_ptr().cast(), 8, 0), 8);
        assert_eq!(rcvmore(sock), i < 7);
        u64::from_ne_bytes(number)
    })
}

/// `STATISTICS` reports the parts and bytes that each side received and sent.
#[test]
fn proxy_reports_statistics() {
    for (control_type, client_type) in [(ZMQ_PAIR, ZMQ_PAIR), (ZMQ_REP, ZMQ_REQ)] {
        let ctx = zmq_ctx_new();
        let pair = |types: [i32; 2], name: &str| {
            let addr = CString::new(format!("inproc://proxy-stats-{name}")).unwrap();
            let sockets = types.map(|kind| zmq_socket(ctx, kind));
            for sock in sockets {
                set_linger(sock, 0);
                helpers::set_timeouts(sock, 5000);
            }
            assert_eq!(zmq_bind(sockets[0], addr.as_ptr()), 0);
            assert_eq!(zmq_connect(sockets[1], addr.as_ptr()), 0);
            sockets
        };
        let [fe, client] = pair([ZMQ_PAIR, ZMQ_PAIR], "fe");
        let [be, server] = pair([ZMQ_PAIR, ZMQ_PAIR], "be");
        let [control, steer] = pair([control_type, client_type], "control");
        let send = |sock, frame: &[u8], flags| {
            let sent = zmq_send(sock, frame.as_ptr().cast(), frame.len(), flags);
            assert_eq!(sent as usize, frame.len());
        };
        let recv = |sock, frame: &[u8]| {
            let mut buf = [0u8; 16];
            let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
            assert_eq!(&buf[..size as usize], frame);
        };

        let proxy = spawn_proxy(fe, be, std::ptr::null_mut(), control);
        send(client, b"ab", ZMQ_SNDMORE);
        send(client, b"cde", 0);
        recv(server, b"ab");
        recv(server, b"cde");
        send(server, b"reply", 0);
        recv(client, b"reply");

        send(steer, b"STATISTICS", 0);
        assert_eq!(recv_statistics(steer), [2, 5, 1, 5, 1, 5, 2, 5]);

        send(steer, b"TERMINATE", 0);
        assert_eq!(proxy.join().unwrap(), 0);
        for sock in [fe, client, be, server, control, steer] {
            zmq_close(sock);
        }
        zmq_ctx_term(ctx);
    }
}

/// Proxy correctly forwards messages larger than 64 KB.
///
/// Before the fix, `forward()` used a 64 KB stack buffer with `zmq_recv`,
/// which returned the full frame length even when truncated. Indexing
/// `buf[..len]` with `len > 65536` panicked on the bounds check.
#[test]
fn proxy_large_message() {
    let ctx = zmq_ctx_new();
    let fe = zmq_socket(ctx, ZMQ_PULL);
    let be = zmq_socket(ctx, ZMQ_PUSH);
    let src = zmq_socket(ctx, ZMQ_PUSH);
    let dst = zmq_socket(ctx, ZMQ_PULL);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_ctrl = CString::new("inproc://proxy-ctrl-large").unwrap();

    let addr_fe = helpers::bind_random_tcp(fe);
    let addr_be = helpers::bind_random_tcp(be);
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(src, addr_fe.as_ptr());
    zmq_connect(dst, addr_be.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    std::thread::sleep(Duration::from_millis(200));

    helpers::set_int_opt(dst, ZMQ_RCVTIMEO, 10000);
    helpers::set_int_opt(src, ZMQ_SNDTIMEO, 10000);

    let args = ProxyArgs {
        fe,
        be,
        cap: std::ptr::null_mut(),
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    // 128 KB payload: well above the old 64 KB stack buffer limit.
    let size = 128 * 1024;
    let payload: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();

    let mut msg = ZmqMsg::zeroed();
    omq_zmq::zmq_msg_init_size(msg.0.as_mut_ptr().cast(), size);
    let data = zmq_msg_data(msg.0.as_mut_ptr().cast());
    unsafe { std::ptr::copy_nonoverlapping(payload.as_ptr(), data.cast::<u8>(), size) };
    let rc = zmq_msg_send(msg.0.as_mut_ptr().cast(), src, 0);
    assert_eq!(rc as usize, size);

    let mut recv_msg = ZmqMsg::new();
    let rc = zmq_msg_recv(recv_msg.0.as_mut_ptr().cast(), dst, 0);
    assert_eq!(rc as usize, size);
    assert_eq!(zmq_msg_size(recv_msg.0.as_ptr().cast()), size);

    let got = unsafe {
        std::slice::from_raw_parts(
            zmq_msg_data(recv_msg.0.as_mut_ptr().cast()).cast::<u8>(),
            size,
        )
    };

    assert_eq!(got, &payload[..]);

    zmq_msg_close(recv_msg.0.as_mut_ptr().cast());
    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    proxy.join().ok();

    zmq_close(src);
    zmq_close(dst);
    zmq_close(ctrl_b);
    zmq_close(fe);
    zmq_close(be);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}

#[test]
fn proxy_forwards_xpub_subscriptions_to_xsub() {
    let ctx = zmq_ctx_new();
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let publisher = zmq_socket(ctx, ZMQ_PUB);
    let subscriber = zmq_socket(ctx, ZMQ_SUB);
    let ctrl_a = zmq_socket(ctx, ZMQ_PAIR);
    let ctrl_b = zmq_socket(ctx, ZMQ_PAIR);

    let addr_xsub = CString::new("inproc://proxy-xsub-side").unwrap();
    let addr_xpub = CString::new("inproc://proxy-xpub-side").unwrap();
    let addr_ctrl = CString::new("inproc://proxy-xpub-ctrl").unwrap();

    zmq_bind(xsub, addr_xsub.as_ptr());
    zmq_bind(xpub, addr_xpub.as_ptr());
    zmq_bind(ctrl_a, addr_ctrl.as_ptr());
    zmq_connect(publisher, addr_xsub.as_ptr());
    zmq_connect(subscriber, addr_xpub.as_ptr());
    zmq_connect(ctrl_b, addr_ctrl.as_ptr());
    helpers::set_int_opt(subscriber, ZMQ_RCVTIMEO, 5000);

    let args = ProxyArgs {
        fe: xsub,
        be: xpub,
        cap: std::ptr::null_mut(),
        ctrl: ctrl_a,
    };
    let proxy = std::thread::spawn(move || {
        let a = args;
        zmq_proxy_steerable(a.fe, a.be, a.cap, a.ctrl)
    });

    std::thread::sleep(Duration::from_millis(100));
    zmq_setsockopt(subscriber, ZMQ_SUBSCRIBE, b"news.".as_ptr().cast(), 5);
    std::thread::sleep(Duration::from_millis(300));

    let payload = b"news.hello";
    zmq_send(publisher, payload.as_ptr().cast(), payload.len(), 0);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(subscriber, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc as usize,
        payload.len(),
        "subscriber recv failed (errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..payload.len()], payload);

    zmq_send(ctrl_b, b"TERMINATE".as_ptr().cast(), 9, 0);
    assert_eq!(proxy.join().unwrap(), 0);

    zmq_close(publisher);
    zmq_close(subscriber);
    zmq_close(ctrl_b);
    zmq_close(xsub);
    zmq_close(xpub);
    zmq_close(ctrl_a);
    zmq_ctx_term(ctx);
}
