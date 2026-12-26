//! XPUB/XSUB tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]
#![allow(clippy::similar_names)]

mod helpers;

use std::ffi::{CString, c_void};
use std::mem::size_of;
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_getsockopt, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_DONTWAIT: i32 = 1;

const ZMQ_RCVMORE: i32 = 13;
const ZMQ_SNDMORE: i32 = 2;

const ZMQ_TYPE: i32 = 16;

fn set_linger_zero(sock: *mut c_void) {
    let ms: i32 = 0;
    zmq_setsockopt(
        sock,
        ZMQ_LINGER,
        (&ms as *const i32).cast(),
        size_of::<i32>(),
    );
}

fn get_type(sock: *mut c_void) -> i32 {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_TYPE, (&mut v as *mut i32).cast(), &mut sz);

    v
}

fn more_follows(sock: *mut c_void) -> i32 {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_RCVMORE, (&mut v as *mut i32).cast(), &mut sz);

    v
}

/// Basic XPUB/XSUB: XSUB subscribes via send, XPUB receives subscriptions.
#[test]
fn xpub_xsub_basic() {
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    set_linger_zero(xpub);
    set_linger_zero(xsub);
    assert_eq!(get_type(xpub), ZMQ_XPUB);
    assert_eq!(get_type(xsub), ZMQ_XSUB);

    let addr = CString::new("inproc://test-xpub-xsub").unwrap();
    zmq_bind(xpub, addr.as_ptr());
    zmq_connect(xsub, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(xpub, 2000);
    helpers::set_timeouts(xsub, 2000);

    // XSUB subscribes by sending a subscribe frame (0x01 + topic).
    let sub_frame = b"\x01topic";
    zmq_send(xsub, sub_frame.as_ptr().cast(), sub_frame.len(), 0);
    std::thread::sleep(Duration::from_millis(50));

    // XPUB publishes.
    zmq_send(xpub, b"topic hello".as_ptr().cast(), 11, 0);

    // XSUB receives the matching message.
    let mut buf = [0u8; 64];
    let rc = zmq_recv(xsub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 11, "xsub recv failed (errno={})", omq_zmq::zmq_errno());
    assert_eq!(&buf[..11], b"topic hello");

    zmq_close(xsub);
    zmq_close(xpub);
    zmq_ctx_term(ctx);
}

/// XPUB receives subscription notifications from SUB.
#[test]
fn xpub_receives_sub_notifications() {
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);
    set_linger_zero(xpub);
    set_linger_zero(sub);

    let addr = CString::new("inproc://test-xpub-sub-notifications").unwrap();
    zmq_bind(xpub, addr.as_ptr());
    helpers::set_timeouts(xpub, 2000);

    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"news".as_ptr().cast(), 4);
    zmq_connect(sub, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(sub, 2000);

    // XPUB should receive a subscription notification: 0x01 + "news".
    let mut buf = [0u8; 64];
    let rc = zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(
        rc >= 5,
        "xpub should receive sub notification (rc={rc}, errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(buf[0], 0x01);
    assert_eq!(&buf[1..rc as usize], b"news");

    // Publish a matching message.
    zmq_send(xpub, b"news flash".as_ptr().cast(), 10, 0);

    let rc = zmq_recv(sub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 10);
    assert_eq!(&buf[..10], b"news flash");

    // Publish a non-matching message.
    zmq_send(xpub, b"sports score".as_ptr().cast(), 12, 0);

    // Should not reach SUB. Use nonblocking polls to avoid depending on
    // platform timeout behavior in this filtering test.
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        let rc = zmq_recv(sub, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT);
        assert!(rc < 0, "sub should not receive non-matching msg");
        std::thread::sleep(Duration::from_millis(10));
    }

    zmq_close(sub);
    zmq_close(xpub);
    zmq_ctx_term(ctx);
}

/// XPUB/XSUB proxy pattern: SUB -> XSUB -> XPUB -> SUB.
#[test]
fn xpub_xsub_proxy_pattern() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);

    set_linger_zero(pub_);
    set_linger_zero(xsub);
    set_linger_zero(xpub);
    set_linger_zero(sub);

    // Backend: PUB -> XSUB
    let addr_be = helpers::bind_random_tcp(xsub);
    zmq_connect(pub_, addr_be.as_ptr());

    // Frontend: XPUB -> SUB
    let addr_fe = helpers::bind_random_tcp(xpub);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub, addr_fe.as_ptr());

    std::thread::sleep(Duration::from_millis(200));
    helpers::set_timeouts(xsub, 1000);
    helpers::set_timeouts(xpub, 1000);
    helpers::set_timeouts(sub, 2000);

    // Forward subscription from XPUB to XSUB.
    let mut buf = [0u8; 256];
    let rc = zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), 0);

    if rc > 0 {
        zmq_send(xsub, buf[..rc as usize].as_ptr().cast(), rc as usize, 0);
    }

    std::thread::sleep(Duration::from_millis(50));

    // PUB sends.
    zmq_send(pub_, b"proxied msg".as_ptr().cast(), 11, 0);

    // Forward from XSUB to XPUB.
    let rc = zmq_recv(xsub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc,
        11,
        "xsub proxy recv failed (errno={})",
        omq_zmq::zmq_errno()
    );
    zmq_send(xpub, buf[..rc as usize].as_ptr().cast(), rc as usize, 0);

    // SUB receives.
    let rc = zmq_recv(sub, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 11);
    assert_eq!(&buf[..11], b"proxied msg");

    zmq_close(sub);
    zmq_close(xpub);
    zmq_close(xsub);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

/// Only a first frame with a leading 0x01 or 0x00 is a subscription. All else
/// that XSUB sends is a message, which a proxy forwards too.
#[test]
fn messages_of_an_xsub_pass_a_proxy() {
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let frontend = zmq_socket(ctx, ZMQ_XPUB);
    let backend = zmq_socket(ctx, ZMQ_XSUB);
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    for sock in [xpub, frontend, backend, xsub] {
        set_linger_zero(sock);
    }
    helpers::set_rcvtimeo(xpub, 5000);

    let upstream = helpers::bind_random_tcp(xpub);
    let downstream = helpers::bind_random_tcp(frontend);
    assert_eq!(zmq_connect(backend, upstream.as_ptr()), 0);
    assert_eq!(zmq_connect(xsub, downstream.as_ptr()), 0);

    let sockets = [frontend as usize, backend as usize];
    let proxy = std::thread::spawn(move || {
        let [frontend, backend] = sockets.map(|sock| sock as *mut c_void);
        omq_zmq::zmq_proxy(frontend, backend, std::ptr::null_mut());
        zmq_close(frontend);
        zmq_close(backend);
    });

    let send = |frame: &[u8], flags| {
        let rc = zmq_send(xsub, frame.as_ptr().cast(), frame.len(), flags);
        assert_eq!(rc, i32::try_from(frame.len()).unwrap());
    };
    let recv = || {
        let mut buf = [0u8; 64];
        let rc = zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(rc >= 0, "a message is missing");
        let more = more_follows(xpub);
        (buf[..rc as usize].to_vec(), more)
    };

    // The subscription shows that both connections are up.
    send(b"\x01topic", 0);
    assert_eq!(recv(), (b"\x01topic".to_vec(), 0));

    send(b"\x02single", 0);
    send(b"", 0);
    send(b"header", ZMQ_SNDMORE);
    send(b"\x01body", 0);
    for (frame, more) in [
        (&b"\x02single"[..], 0),
        (b"", 0),
        (b"header", 1),
        (b"\x01body", 0),
    ] {
        assert_eq!(recv(), (frame.to_vec(), more));
    }

    zmq_close(xsub);
    zmq_close(xpub);
    zmq_ctx_term(ctx);
    proxy.join().unwrap();
}

/// Subscribes to the topic in `frame` (0x01 + topic). Returns the errno of a
/// failure.
fn subscribe(sock: *mut c_void, frame: &[u8], flags: i32) -> Result<(), i32> {
    let rc = if get_type(sock) == ZMQ_XSUB {
        zmq_send(sock, frame.as_ptr().cast(), frame.len(), flags)
    } else {
        let topic = &frame[1..];
        zmq_setsockopt(sock, ZMQ_SUBSCRIBE, topic.as_ptr().cast(), topic.len())
    };

    if rc < 0 {
        Err(omq_zmq::zmq_errno())
    } else {
        Ok(())
    }
}

/// Subscribes far ahead of an XPUB that does not receive, on the thread that
/// uses both sockets.
fn subscribe_ahead_of_an_xpub(kind: i32, flags: i32, timeout_ms: i32) {
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let sub = zmq_socket(ctx, kind);
    set_linger_zero(xpub);
    set_linger_zero(sub);
    helpers::set_int_opt(sub, ZMQ_SNDHWM, 10);
    helpers::set_sndtimeo(sub, timeout_ms);
    helpers::set_rcvtimeo(xpub, 2000);

    let addr = CString::new("inproc://subscribe-ahead").unwrap();
    assert_eq!(zmq_bind(xpub, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(sub, addr.as_ptr()), 0);

    let frame = |n: usize| format!("\x01topic {n}").into_bytes();
    let refused = (0..20_000)
        .find(|n| {
            let result = subscribe(sub, &frame(*n), flags);
            assert!(matches!(result, Ok(()) | Err(libc::EAGAIN)), "{result:?}");
            result.is_err()
        })
        .expect("subscriptions queue without a limit");

    // The XPUB gets every accepted subscription, and the refused one only
    // after it was sent again.
    let mut buf = [0u8; 64];
    for n in 0..=refused {
        if n == refused {
            subscribe(sub, &frame(n), flags).expect("the XPUB has read everything");
        }

        let rc = zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(rc > 0, "subscription {n} of {refused} is missing");
        assert_eq!(&buf[..rc as usize], frame(n));
    }
    let rc = zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT);
    assert_eq!(rc, -1, "a refused subscription arrived");

    zmq_close(sub);
    zmq_close(xpub);
    zmq_ctx_term(ctx);
}

fn pollout(sock: *mut c_void) -> bool {
    const ZMQ_EVENTS: i32 = 15;
    const ZMQ_POLLOUT: i32 = 2;
    let mut events = 0i32;
    let mut size = size_of::<i32>();
    let rc = zmq_getsockopt(sock, ZMQ_EVENTS, (&raw mut events).cast(), &raw mut size);
    assert_eq!(rc, 0);
    events & ZMQ_POLLOUT != 0
}

/// A program that waits for `ZMQ_POLLOUT` after `EAGAIN` must not spin.
#[test]
fn xsub_is_not_writable_while_a_subscription_is_refused() {
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    set_linger_zero(xpub);
    set_linger_zero(xsub);
    helpers::set_int_opt(xsub, ZMQ_SNDHWM, 10);
    helpers::set_rcvtimeo(xpub, 2000);
    assert_eq!(zmq_bind(xpub, c"inproc://refused-pollout".as_ptr()), 0);
    assert_eq!(zmq_connect(xsub, c"inproc://refused-pollout".as_ptr()), 0);

    let frame = |n: usize| format!("\x01topic {n}").into_bytes();
    assert!(pollout(xsub));
    let refused = (0..20_000)
        .find(|n| subscribe(xsub, &frame(*n), ZMQ_DONTWAIT).is_err())
        .expect("subscriptions queue without a limit");
    assert!(!pollout(xsub), "refused, yet writable");

    let mut buf = [0u8; 64];
    for _ in 0..refused {
        assert!(zmq_recv(xpub, buf.as_mut_ptr().cast(), buf.len(), 0) > 0);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pollout(xsub) {
        assert!(Instant::now() < deadline, "writable again");
        std::thread::sleep(Duration::from_millis(1));
    }
    subscribe(xsub, &frame(refused), ZMQ_DONTWAIT).expect("room again");

    zmq_close(xsub);
    zmq_close(xpub);
    zmq_ctx_term(ctx);
}

/// A subscription that cannot go to a peer yet waits as long as a message
/// would, and is not made when that is over.
#[test]
fn subscriptions_wait_no_longer_than_the_send_timeout() {
    for (kind, flags, timeout_ms) in [
        (ZMQ_XSUB, ZMQ_DONTWAIT, -1),
        (ZMQ_XSUB, 0, 0),
        (ZMQ_XSUB, 0, 100),
        (ZMQ_SUB, 0, 0),
        (ZMQ_SUB, 0, 100),
    ] {
        let (done, finished) = std::sync::mpsc::channel();
        let test = std::thread::spawn(move || {
            subscribe_ahead_of_an_xpub(kind, flags, timeout_ms);
            let _ = done.send(());
        });

        // A failed test thread disconnects the channel.
        let result = finished.recv_timeout(Duration::from_secs(60));
        assert_ne!(
            result,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout),
            "type {kind}, flags {flags}, timeout {timeout_ms}: subscribing hangs"
        );
        test.join().unwrap();
    }
}
