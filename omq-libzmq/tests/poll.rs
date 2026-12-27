//! `zmq_poll` smoke tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::time::Duration;

use serial_test::serial;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_shutdown, zmq_ctx_term, zmq_poll,
    zmq_ppoll, zmq_recv, zmq_send, zmq_socket,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;

#[allow(dead_code)]
const ZMQ_PAIR: i32 = 0;

const ZMQ_POLLIN: i16 = 1;
const ZMQ_POLLOUT: i16 = 2;

// POSIX defines this code, so `zmq.h` keeps the system value there. Only
// a Unix test checks it.
#[cfg(unix)]
const ZMQ_ENOTSUP: i32 = libc::ENOTSUP;

const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_ETERM: i32 = 156_384_765;

#[repr(C)]
struct PollItem {
    socket: *mut c_void,
    fd: ZmqFd,
    events: i16,
    revents: i16,
}

#[cfg(unix)]
type ZmqFd = i32;

#[cfg(windows)]
type ZmqFd = usize;

fn invalid_fd() -> ZmqFd {
    #[cfg(unix)]
    {
        -1
    }

    #[cfg(windows)]
    {
        ZmqFd::MAX
    }
}

#[test]
fn poll_null_items_zero_count_is_valid() {
    let rc = zmq_poll(std::ptr::null_mut(), 0, 0);
    assert_eq!(rc, 0);
}

#[test]
fn ppoll_null_sigmask_delegates_to_poll() {
    assert_eq!(zmq_ppoll(std::ptr::null_mut(), 0, 0, std::ptr::null()), 0);
}

#[cfg(unix)]
#[test]
fn ppoll_non_null_sigmask_returns_enotsup() {
    let mask = std::mem::MaybeUninit::<libc::sigset_t>::zeroed();
    assert_eq!(
        zmq_ppoll(std::ptr::null_mut(), 0, 0, mask.as_ptr().cast()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSUP);
}

#[test]
fn poll_timeout_no_events() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let addr = CString::new("inproc://test-poll-timeout").unwrap();
    zmq_bind(pull, addr.as_ptr());

    let mut items = [PollItem {
        socket: pull,
        fd: invalid_fd(),
        events: ZMQ_POLLIN,
        revents: 0,
    }];

    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 10);
    assert_eq!(rc, 0, "expected 0 ready items on timeout");
    assert_eq!(items[0].revents, 0);

    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// `ZMQ_FD` also fires when a socket turns writable. `zmq_poll` must not
/// take that wake for a message.
#[cfg(unix)]
#[test]
fn poll_does_not_report_pollin_for_a_write_wake() {
    const ZMQ_FD: i32 = 14;
    const ZMQ_EVENTS: i32 = 15;
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let addr = helpers::bind_random_tcp(push);
    // Fetch the descriptor and see the socket blocked: this arms the wake.
    for option in [ZMQ_FD, ZMQ_EVENTS] {
        let mut value: i32 = 0;
        let mut sz = size_of::<i32>();
        let rc = omq_zmq::zmq_getsockopt(push, option, (&mut value as *mut i32).cast(), &mut sz);
        assert_eq!(rc, 0);
    }
    assert_eq!(zmq_connect(pull, addr.as_ptr()), 0);

    let mut items = [PollItem {
        socket: push,
        fd: invalid_fd(),
        events: ZMQ_POLLIN,
        revents: 0,
    }];
    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 500);
    assert_eq!(rc, 0, "a PUSH socket never has input");
    assert_eq!(items[0].revents, 0);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn poll_detects_readable() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-poll-readable").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_timeouts(push, 1000);
    helpers::set_timeouts(pull, 1000);

    zmq_send(push, b"msg".as_ptr().cast(), 3, 0);
    std::thread::sleep(Duration::from_millis(20));

    let mut items = [PollItem {
        socket: pull,
        fd: invalid_fd(),
        events: ZMQ_POLLIN,
        revents: 0,
    }];

    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 1000);
    assert_eq!(rc, 1);
    assert_ne!(items[0].revents & ZMQ_POLLIN, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 3);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn poll_multiple_sockets() {
    let ctx = zmq_ctx_new();
    let push1 = zmq_socket(ctx, ZMQ_PUSH);
    let pull1 = zmq_socket(ctx, ZMQ_PULL);
    let push2 = zmq_socket(ctx, ZMQ_PUSH);
    let pull2 = zmq_socket(ctx, ZMQ_PULL);

    let addr1 = CString::new("inproc://poll-multi-1").unwrap();
    let addr2 = CString::new("inproc://poll-multi-2").unwrap();
    zmq_bind(pull1, addr1.as_ptr());
    zmq_connect(push1, addr1.as_ptr());
    zmq_bind(pull2, addr2.as_ptr());
    zmq_connect(push2, addr2.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_timeouts(push1, 1000);
    helpers::set_timeouts(push2, 1000);

    zmq_send(push2, b"two".as_ptr().cast(), 3, 0);
    std::thread::sleep(Duration::from_millis(20));

    let mut items = [
        PollItem {
            socket: pull1,
            fd: invalid_fd(),
            events: ZMQ_POLLIN,
            revents: 0,
        },
        PollItem {
            socket: pull2,
            fd: invalid_fd(),
            events: ZMQ_POLLIN,
            revents: 0,
        },
    ];

    let rc = zmq_poll(items.as_mut_ptr().cast(), 2, 1000);
    assert!(rc >= 1);
    assert_eq!(
        items[0].revents & ZMQ_POLLIN,
        0,
        "pull1 should not be readable"
    );
    assert_ne!(items[1].revents & ZMQ_POLLIN, 0, "pull2 should be readable");

    zmq_close(push1);
    zmq_close(pull1);
    zmq_close(push2);
    zmq_close(pull2);
    zmq_ctx_term(ctx);
}

#[test]
fn poll_pollout_on_empty_socket() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://poll-pollout").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));

    let mut items = [PollItem {
        socket: push,
        fd: invalid_fd(),
        events: ZMQ_POLLOUT,
        revents: 0,
    }];

    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 100);
    assert_eq!(rc, 1);
    assert_ne!(items[0].revents & ZMQ_POLLOUT, 0);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A descriptor item is checked like a socket item: with a zero timeout,
/// and in the same call that reports a ready socket.
#[cfg(unix)]
#[test]
fn poll_reports_a_ready_descriptor_without_waiting() {
    let mut pipe = [0; 2];
    // SAFETY: `pipe` has room for the two descriptors.
    assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
    // SAFETY: the write end is open and the buffer holds one byte.
    assert_eq!(unsafe { libc::write(pipe[1], b"x".as_ptr().cast(), 1) }, 1);

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let addr = CString::new("inproc://test-poll-descriptor").unwrap();
    zmq_connect(push, addr.as_ptr());

    let mut items = [PollItem {
        socket: std::ptr::null_mut(),
        fd: pipe[0],
        events: ZMQ_POLLIN,
        revents: 0,
    }];
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 1, 0), 1);
    assert_eq!(items[0].revents, ZMQ_POLLIN);

    // A connecting PUSH is writable at once.
    let mut items = [
        PollItem {
            socket: push,
            fd: invalid_fd(),
            events: ZMQ_POLLOUT,
            revents: 0,
        },
        PollItem {
            socket: std::ptr::null_mut(),
            fd: pipe[0],
            events: ZMQ_POLLIN,
            revents: 0,
        },
    ];
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 2, 1000), 2);
    assert_eq!(items[0].revents, ZMQ_POLLOUT);
    assert_eq!(items[1].revents, ZMQ_POLLIN);

    zmq_close(push);
    zmq_ctx_term(ctx);
    // SAFETY: both descriptors are open and owned by this test.
    unsafe {
        libc::close(pipe[0]);
        libc::close(pipe[1]);
    }
}

/// Urgent data on a TCP connection, or a GPIO interrupt, is `ZMQ_POLLPRI`.
/// `poll` of macOS does not report the former.
#[cfg(target_os = "linux")]
#[test]
fn poll_reports_urgent_data_on_a_descriptor() {
    use std::os::fd::AsRawFd;

    const ZMQ_POLLPRI: i16 = 8;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let sender = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (receiver, _) = listener.accept().unwrap();

    let mut items = [PollItem {
        socket: std::ptr::null_mut(),
        fd: receiver.as_raw_fd(),
        events: ZMQ_POLLPRI,
        revents: 0,
    }];
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 1, 0), 0);
    // SAFETY: the socket is open and the buffer holds one byte.
    let sent = unsafe { libc::send(sender.as_raw_fd(), b"!".as_ptr().cast(), 1, libc::MSG_OOB) };
    assert_eq!(sent, 1);
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 1, 1000), 1);
    assert_eq!(items[0].revents, ZMQ_POLLPRI);
}

/// Helper to create N push-pull socket pairs over inproc.
/// Returns (ctx, vec of (push, pull) pairs, addresses for cleanup).
fn create_n_socket_pairs(n: usize) -> (*mut c_void, Vec<(*mut c_void, *mut c_void)>, Vec<CString>) {
    let ctx = zmq_ctx_new();
    let mut pairs = Vec::new();
    let mut addrs = Vec::new();

    for i in 0..n {
        let push = zmq_socket(ctx, ZMQ_PUSH);
        let pull = zmq_socket(ctx, ZMQ_PULL);
        assert!(!push.is_null(), "failed to create push socket {i}");
        assert!(!pull.is_null(), "failed to create pull socket {i}");

        let addr_str = format!("inproc://poll-test-{i}");
        let addr = CString::new(addr_str).unwrap();

        assert_eq!(zmq_bind(pull, addr.as_ptr()), 0, "bind failed for {i}");
        assert_eq!(
            zmq_connect(push, addr.as_ptr()),
            0,
            "connect failed for {i}"
        );

        helpers::set_timeouts(push, 100);
        helpers::set_timeouts(pull, 100);

        pairs.push((push, pull));
        addrs.push(addr);
    }

    // Allow connections to settle
    std::thread::sleep(Duration::from_millis(50));

    (ctx, pairs, addrs)
}

/// Create poll items for all pull sockets with POLLIN events.
fn create_poll_items(pairs: &[(*mut c_void, *mut c_void)]) -> Vec<PollItem> {
    pairs
        .iter()
        .map(|(_push, pull)| PollItem {
            socket: *pull,
            fd: invalid_fd(),
            events: ZMQ_POLLIN,
            revents: 0,
        })
        .collect()
}

#[test]
#[serial]
#[cfg(unix)]
fn poll_many_sockets_unix_smoke() {
    let (ctx, pairs, _addrs) = create_n_socket_pairs(16);
    let target_indices = [2, 7, 13];

    for &idx in &target_indices {
        let (push, _) = pairs[idx];
        let msg = format!("msg{idx}");
        let len = i32::try_from(msg.len()).unwrap();
        assert_eq!(zmq_send(push, msg.as_ptr().cast(), msg.len(), 0), len);
    }

    std::thread::sleep(Duration::from_millis(20));

    let mut items = create_poll_items(&pairs);
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 100);

    assert_eq!(
        rc as usize,
        target_indices.len(),
        "expected {} ready sockets, got {rc}",
        target_indices.len()
    );

    for &idx in &target_indices {
        assert_ne!(
            items[idx].revents & ZMQ_POLLIN,
            0,
            "Socket {idx} should be readable"
        );
    }

    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

#[test]
fn poll_simple_two_socket_test() {
    let ctx = zmq_ctx_new();
    let push1 = zmq_socket(ctx, ZMQ_PUSH);
    let pull1 = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://simple-test").unwrap();
    zmq_bind(pull1, addr.as_ptr());
    zmq_connect(push1, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));

    // Send a message
    zmq_send(push1, b"hello".as_ptr().cast(), 5, 0);

    std::thread::sleep(Duration::from_millis(50));

    let mut items = [PollItem {
        socket: pull1,
        fd: invalid_fd(),
        events: ZMQ_POLLIN,
        revents: 0,
    }];

    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 1000);

    // Try to receive - should work because poll detected it
    let mut buf = [0u8; 32];
    zmq_recv(pull1, buf.as_mut_ptr().cast(), buf.len(), 0);

    // The important assertion
    assert_eq!(rc, 1, "poll() should have detected readable socket");

    zmq_close(push1);
    zmq_close(pull1);
    zmq_ctx_term(ctx);
}

#[test]
#[serial]
#[cfg(windows)]
fn poll_65_sockets_boundary() {
    // Test: 65 sockets (crosses batch 0→1 on Windows)
    // Send to socket at index 50, poll, verify detection
    let (ctx, pairs, _addrs) = create_n_socket_pairs(65);

    // Send message to socket 50
    let (push_50, _pull_50) = pairs[50];
    zmq_send(push_50, b"msg50".as_ptr().cast(), 5, 0);
    std::thread::sleep(Duration::from_millis(20));

    // Poll all 65 sockets
    let mut items = create_poll_items(&pairs);
    // In this test we know this is safe
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 100);

    // Should detect at least socket 50
    assert!(rc >= 1, "Expected at least 1 ready socket, got {rc}");
    assert_ne!(
        items[50].revents & ZMQ_POLLIN,
        0,
        "Socket 50 should be readable"
    );

    // Cleanup
    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

#[test]
#[serial]
#[cfg(windows)]
fn poll_128_sockets_boundary() {
    // Test: 128 sockets (crosses batch 1→2 on Windows)
    // Send to socket at indices 30 and 100, verify both detected
    let (ctx, pairs, _addrs) = create_n_socket_pairs(128);

    // Send to socket 30 (in batch 0)
    let (push_30, _pull_30) = pairs[30];
    zmq_send(push_30, b"msg30".as_ptr().cast(), 5, 0);

    // Send to socket 100 (in batch 1)
    let (push_100, _pull_100) = pairs[100];
    zmq_send(push_100, b"msg100".as_ptr().cast(), 7, 0);

    std::thread::sleep(Duration::from_millis(20));

    // Poll all 128 sockets
    let mut items = create_poll_items(&pairs);
    // In this test we know this is safe
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 100);

    // Should detect both sockets
    assert!(rc >= 2, "Expected at least 2 ready sockets, got {rc}");
    assert_ne!(
        items[30].revents & ZMQ_POLLIN,
        0,
        "Socket 30 should be readable"
    );
    assert_ne!(
        items[100].revents & ZMQ_POLLIN,
        0,
        "Socket 100 should be readable"
    );

    // Cleanup
    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

#[test]
#[serial]
#[cfg(windows)]
fn poll_256_sockets_boundary() {
    // Test: 256 sockets (3 batches on Windows)
    // Send to socket indices 20, 90, 200, verify all detected
    let (ctx, pairs, _addrs) = create_n_socket_pairs(256);

    // Send to sockets across all 3 batches
    let (push_20, _) = pairs[20];
    zmq_send(push_20, b"msg20".as_ptr().cast(), 5, 0);

    let (push_90, _) = pairs[90];
    zmq_send(push_90, b"msg90".as_ptr().cast(), 5, 0);

    let (push_200, _) = pairs[200];
    zmq_send(push_200, b"msg200".as_ptr().cast(), 7, 0);

    std::thread::sleep(Duration::from_millis(20));

    // Poll all 256 sockets
    let mut items = create_poll_items(&pairs);
    // In this test we know this is safe
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 100);

    // Should detect all three sockets
    assert!(rc >= 3, "Expected at least 3 ready sockets, got {rc}");
    assert_ne!(
        items[20].revents & ZMQ_POLLIN,
        0,
        "Socket 20 should be readable"
    );
    assert_ne!(
        items[90].revents & ZMQ_POLLIN,
        0,
        "Socket 90 should be readable"
    );
    assert_ne!(
        items[200].revents & ZMQ_POLLIN,
        0,
        "Socket 200 should be readable"
    );

    // Cleanup
    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

#[test]
#[serial]
#[cfg(windows)]
fn poll_128_sockets_timeout() {
    // Test: 128 sockets with no messages, verify timeout honored
    let (ctx, pairs, _addrs) = create_n_socket_pairs(128);

    // Create poll items but don't send any messages
    let mut items = create_poll_items(&pairs);

    let start = std::time::Instant::now();
    // In this test we know this is safe
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 50);
    let elapsed = start.elapsed();

    // Should timeout and return 0
    assert_eq!(rc, 0, "Expected 0 ready sockets on timeout, got {rc}");
    // Verify timeout was actually honored (at least 40ms, allow some margin)
    assert!(elapsed.as_millis() >= 40, "Timeout too short: {elapsed:?}");

    // Cleanup
    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

#[test]
#[serial]
#[cfg(windows)]
fn poll_128_sockets_fairness() {
    // Test: 128 sockets with sends scattered across all batches
    // Verify all sends are detected in a single poll
    let (ctx, pairs, _addrs) = create_n_socket_pairs(128);

    // Send to specific indices to test fairness across batches
    let target_indices = vec![5, 32, 50, 80, 95, 110, 125];

    for &idx in &target_indices {
        let (push, _) = pairs[idx];
        let msg = format!("msg{idx}").into_bytes();
        zmq_send(push, msg.as_ptr().cast(), msg.len(), 0);
    }

    std::thread::sleep(Duration::from_millis(20));

    // Poll all 128 sockets
    let mut items = create_poll_items(&pairs);
    // In this test we know this is safe
    #[allow(clippy::cast_possible_wrap)]
    let rc = zmq_poll(items.as_mut_ptr().cast(), items.len() as i32, 100);

    // Should detect all sent sockets
    assert_eq!(
        rc as usize,
        target_indices.len(),
        "Expected {} ready sockets, got {}",
        target_indices.len(),
        rc
    );

    // Verify each target is detected
    for &idx in &target_indices {
        assert_ne!(
            items[idx].revents & ZMQ_POLLIN,
            0,
            "Socket {idx} should be readable"
        );
    }

    // Cleanup
    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }

    zmq_ctx_term(ctx);
}

/// Windows waits for at most 64 events at once.
#[test]
#[serial]
fn a_poll_of_many_sockets_wakes_for_the_last_one() {
    let (ctx, pairs, _addrs) = create_n_socket_pairs(70);
    let mut items = create_poll_items(&pairs);
    let last = pairs[69].0 as usize;

    let begin = std::time::Instant::now();
    let sender = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        zmq_send(last as *mut c_void, b"x".as_ptr().cast(), 1, 0)
    });
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 70, 10_000), 1);
    assert!(begin.elapsed() < Duration::from_secs(5));
    assert_eq!(items[69].revents, ZMQ_POLLIN);
    assert_eq!(sender.join().unwrap(), 1);

    for (push, pull) in pairs {
        zmq_close(push);
        zmq_close(pull);
    }
    zmq_ctx_term(ctx);
}

#[test]
#[serial]
fn poll_both_events_counts_as_one_item() {
    const ZMQ_LAST_ENDPOINT: i32 = 32;

    let ctx = zmq_ctx_new();
    let a = zmq_socket(ctx, ZMQ_PAIR);
    let b = zmq_socket(ctx, ZMQ_PAIR);
    assert!(!a.is_null(), "failed to create pair socket a");
    assert!(!b.is_null(), "failed to create pair socket b");
    helpers::set_timeouts(a, 1000);
    helpers::set_timeouts(b, 1000);

    let addr = CString::new("tcp://127.0.0.1:*").unwrap();
    assert_eq!(zmq_bind(a, addr.as_ptr()), 0);

    let mut ep_buf = [0u8; 256];
    let mut ep_sz = ep_buf.len();
    assert_eq!(
        omq_zmq::zmq_getsockopt(a, ZMQ_LAST_ENDPOINT, ep_buf.as_mut_ptr().cast(), &mut ep_sz),
        0
    );
    assert!(ep_sz > 0, "ZMQ_LAST_ENDPOINT returned empty endpoint");

    let ep_end = if ep_sz > 0 && ep_buf[ep_sz - 1] == 0 {
        ep_sz - 1
    } else {
        ep_sz
    };

    let ep = CString::new(&ep_buf[..ep_end]).unwrap();
    assert_eq!(zmq_connect(b, ep.as_ptr()), 0);
    assert_eq!(zmq_send(b, b"hi".as_ptr().cast(), 2, 0), 2);

    // The socket is writable once its peer is there, before the message is.
    let mut items = [PollItem {
        socket: a,
        fd: invalid_fd(),
        events: ZMQ_POLLIN,
        revents: 0,
    }];
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 1, 5000), 1);

    items[0].events = ZMQ_POLLIN | ZMQ_POLLOUT;
    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 1000);
    assert_ne!(items[0].revents & ZMQ_POLLIN, 0, "should be readable");
    assert_ne!(items[0].revents & ZMQ_POLLOUT, 0, "should be writable");
    assert_eq!(rc, 1, "ready_count should count items, not event types");

    let mut buf = [0u8; 16];
    zmq_recv(a, buf.as_mut_ptr().cast(), buf.len(), 0);

    zmq_close(a);
    zmq_close(b);
    zmq_ctx_term(ctx);
}

/// A socket handed to exactly one helper thread.
struct ThreadSocket(*mut c_void);

// SAFETY: each socket is used by one thread at a time.
unsafe impl Send for ThreadSocket {}

impl ThreadSocket {
    fn get(&self) -> *mut c_void {
        self.0
    }
}

fn poll_out(sock: *mut c_void, timeout_ms: i64) -> (i32, Duration) {
    let mut items = [PollItem {
        socket: sock,
        fd: invalid_fd(),
        events: ZMQ_POLLOUT,
        revents: 0,
    }];
    let started = std::time::Instant::now();
    let rc = zmq_poll(items.as_mut_ptr().cast(), 1, timeout_ms as libc::c_long);

    if rc > 0 {
        assert_ne!(items[0].revents & ZMQ_POLLOUT, 0);
    }

    (rc, started.elapsed())
}

/// An event loop that waits for `ZMQ_POLLOUT` before it sends must not wait for
/// a bind or connect that comes later, or never.
#[test]
fn sockets_that_send_without_peers_are_writable_from_the_start() {
    // PUB, ROUTER, XPUB, XSUB, STREAM, SERVER, RADIO and PEER.
    let sends_without_peers = [1, 6, 9, 10, 11, 12, 14, 19];
    let ctx = zmq_ctx_new();
    for kind in (0..=20).filter(|&kind| kind != 18) {
        let sock = zmq_socket(ctx, kind);
        let writable = i32::from(sends_without_peers.contains(&kind));
        assert_eq!(poll_out(sock, 0).0, writable, "type {kind}");
        zmq_close(sock);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn pollout_waits_for_a_bound_peer() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let addr = CString::new("inproc://pollout-bound-peer").unwrap();
    assert_eq!(zmq_bind(push, addr.as_ptr()), 0);
    assert_eq!(poll_out(push, 50).0, 0, "bound PUSH without peers is mute");

    let pull = zmq_socket(ctx, ZMQ_PULL);
    let connector = {
        let pull = ThreadSocket(pull);
        let addr = addr.clone();

        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(zmq_connect(pull.get(), addr.as_ptr()), 0);
        })
    };

    let (rc, elapsed) = poll_out(push, 5_000);
    connector.join().unwrap();
    assert_eq!(rc, 1);
    assert!(elapsed < Duration::from_secs(2), "woke after {elapsed:?}");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn pollout_waits_for_queue_space() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(push, ZMQ_SNDHWM, 4);
    helpers::set_int_opt(pull, ZMQ_RCVHWM, 4);
    let addr = CString::new("inproc://pollout-queue-space").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    // Internal queues drain asynchronously; refill until the PUSH stays full.
    // Every POLLOUT report must be backed by an accepted send.
    let mut queued = 0;

    loop {
        while zmq_send(push, b"x".as_ptr().cast(), 1, ZMQ_DONTWAIT) == 1 {
            queued += 1;
            assert!(queued < 100_000, "queue never filled");
        }

        if poll_out(push, 50).0 == 0 {
            break;
        }

        assert_eq!(
            zmq_send(push, b"x".as_ptr().cast(), 1, ZMQ_DONTWAIT),
            1,
            "POLLOUT without an accepted send"
        );
        queued += 1;
    }

    let drainer = {
        let pull = ThreadSocket(pull);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            let mut buf = [0u8; 8];

            for _ in 0..queued {
                assert_eq!(
                    zmq_recv(pull.get(), buf.as_mut_ptr().cast(), buf.len(), 0),
                    1
                );
            }
        })
    };

    let (rc, elapsed) = poll_out(push, 5_000);
    drainer.join().unwrap();
    assert_eq!(rc, 1);
    assert!(elapsed < Duration::from_secs(2), "woke after {elapsed:?}");
    assert_eq!(zmq_send(push, b"y".as_ptr().cast(), 1, ZMQ_DONTWAIT), 1);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn pollout_follows_req_rep_alternation() {
    let ctx = zmq_ctx_new();
    let rep = zmq_socket(ctx, ZMQ_REP);
    let req = zmq_socket(ctx, ZMQ_REQ);
    let addr = CString::new("inproc://pollout-req-rep").unwrap();
    assert_eq!(zmq_bind(rep, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(req, addr.as_ptr()), 0);
    assert_eq!(poll_out(req, 1_000).0, 1, "REQ before request");
    assert_eq!(poll_out(rep, 0).0, 0, "REP before request");

    assert_eq!(zmq_send(req, b"q".as_ptr().cast(), 1, 0), 1);
    assert_eq!(poll_out(req, 0).0, 0, "REQ awaiting reply");
    let mut buf = [0u8; 8];
    assert_eq!(zmq_recv(rep, buf.as_mut_ptr().cast(), buf.len(), 0), 1);
    assert_eq!(poll_out(rep, 1_000).0, 1, "REP with request");
    assert_eq!(zmq_send(rep, b"a".as_ptr().cast(), 1, 0), 1);
    assert_eq!(poll_out(rep, 0).0, 0, "REP after reply");
    assert_eq!(zmq_recv(req, buf.as_mut_ptr().cast(), buf.len(), 0), 1);
    assert_eq!(poll_out(req, 1_000).0, 1, "REQ after reply");

    zmq_close(req);
    zmq_close(rep);
    zmq_ctx_term(ctx);
}

/// Run a poll on another thread and signal that thread until the poll returns.
/// Returns what the poll returned with its errno, or `None` when no signal
/// ended it within five seconds: its thread is then left behind.
#[cfg(unix)]
fn interrupted_poll(items: Vec<PollItem>, timeout_ms: i64) -> Option<(i32, i32)> {
    struct Items(Vec<PollItem>);
    // SAFETY: only the polling thread uses the socket while it polls.
    unsafe impl Send for Items {}

    helpers::install_returning_signal_handler();
    let items = Items(items);
    let (started, thread_id) = std::sync::mpsc::channel();
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut items = items;
        // SAFETY: pthread_self has no preconditions.
        let id = unsafe { libc::pthread_self() } as usize;
        let count = i32::try_from(items.0.len()).unwrap();
        let first = items.0.as_mut_ptr().cast();
        started.send(id).unwrap();
        let rc = zmq_poll(first, count, timeout_ms as libc::c_long);
        let _ = done.send((rc, omq_zmq::zmq_errno()));
        // Lives until every signal has been sent.
        std::thread::park_timeout(Duration::from_secs(1));
    });
    let thread = thread_id.recv().unwrap() as libc::pthread_t;

    // Early signals can land before the poll blocks, so keep sending.
    for _ in 0..5000 {
        // SAFETY: the thread is alive while no result has come.
        unsafe { libc::pthread_kill(thread, libc::SIGUSR1) };
        if let Ok(result) = result.recv_timeout(Duration::from_millis(1)) {
            return Some(result);
        }
    }
    None
}

/// Without an item that could become ready, a poll with a negative timeout
/// blocks until a signal, as a plain `poll` does. It never returns zero.
#[cfg(unix)]
#[test]
fn poll_without_interests_blocks_until_a_signal() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let idle = || {
        vec![PollItem {
            socket: pull,
            fd: invalid_fd(),
            events: 0,
            revents: 0,
        }]
    };
    for timeout_ms in [-1, 60_000] {
        assert_eq!(
            interrupted_poll(Vec::new(), timeout_ms),
            Some((-1, libc::EINTR))
        );
        assert_eq!(
            interrupted_poll(idle(), timeout_ms),
            Some((-1, libc::EINTR))
        );
    }

    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A socket without interests still ends the poll with its context.
#[test]
fn poll_without_interests_fails_with_eterm_after_shutdown() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let ctx_addr = ctx as usize;
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        zmq_ctx_shutdown(ctx_addr as *mut c_void)
    });

    let mut items = [PollItem {
        socket: pull,
        fd: invalid_fd(),
        events: 0,
        revents: 0,
    }];
    assert_eq!(zmq_poll(items.as_mut_ptr().cast(), 1, 10_000), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ETERM);
    assert_eq!(stopper.join().unwrap(), 0);

    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A poll blocked on a socket whose context shuts down fails with ETERM,
/// as in libzmq, instead of reporting the shutdown wake as input.
#[test]
fn poll_blocked_when_the_context_shuts_down_fails_with_eterm() {
    for bound in [false, true] {
        let ctx = zmq_ctx_new();
        let pull = zmq_socket(ctx, ZMQ_PULL);
        if bound {
            let addr = CString::new("inproc://poll-ctx-shutdown").unwrap();
            assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
        }

        let pull_addr = pull as usize;
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let poller = std::thread::spawn(move || {
            let mut items = [PollItem {
                socket: pull_addr as *mut c_void,
                fd: invalid_fd(),
                events: ZMQ_POLLIN,
                revents: 0,
            }];
            entered_tx.send(()).unwrap();
            let rc = zmq_poll(items.as_mut_ptr().cast(), 1, 10_000);
            done_tx
                .send((rc, omq_zmq::zmq_errno(), items[0].revents))
                .unwrap();
        });

        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("poll thread entered");
        // Let the poll block. Either order must give ETERM.
        std::thread::sleep(Duration::from_millis(50));

        assert_eq!(zmq_ctx_shutdown(ctx), 0);
        let (rc, errno, revents) = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("poll should wake on context shutdown");
        assert_eq!(
            (rc, errno),
            (-1, ZMQ_ETERM),
            "bound={bound} revents={revents}"
        );
        poller.join().unwrap();

        assert_eq!(zmq_close(pull), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}
