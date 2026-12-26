//! `zmq_poller_*` C ABI compatibility tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_shutdown, zmq_ctx_term, zmq_poller_add,
    zmq_poller_destroy, zmq_poller_modify, zmq_poller_new, zmq_poller_remove, zmq_poller_size,
    zmq_poller_wait, zmq_poller_wait_all, zmq_send, zmq_socket,
};
#[cfg(unix)]
use omq_zmq::{zmq_poller_add_fd, zmq_poller_fd, zmq_poller_modify_fd, zmq_poller_remove_fd};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_POLLIN: i16 = 1;

// POSIX defines this code, so `zmq.h` keeps the system value there.
#[cfg(unix)]
const ZMQ_ENOTSOCK: i32 = libc::ENOTSOCK;
#[cfg(not(unix))]
const ZMQ_ENOTSOCK: i32 = 156_384_721;
const ZMQ_ETERM: i32 = 156_384_765;

#[cfg(unix)]
type ZmqFd = i32;

#[cfg(windows)]
type ZmqFd = usize;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct PollerEvent {
    socket: *mut c_void,
    fd: ZmqFd,
    user_data: *mut c_void,
    events: i16,
}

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

fn unique_addr(label: &str) -> CString {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    CString::new(format!(
        "inproc://poller-{label}-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
    .unwrap()
}

fn push_pull_pair(label: &str) -> (*mut c_void, *mut c_void, *mut c_void) {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    assert!(!push.is_null());
    assert!(!pull.is_null());

    let addr = unique_addr(label);
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    helpers::set_timeouts(push, 1000);
    helpers::set_timeouts(pull, 1000);
    std::thread::sleep(Duration::from_millis(20));

    (ctx, push, pull)
}

fn blank_events<const N: usize>() -> [PollerEvent; N] {
    [PollerEvent {
        socket: std::ptr::null_mut(),
        fd: invalid_fd(),
        user_data: std::ptr::null_mut(),
        events: 0,
    }; N]
}

/// A handle of another type is refused, not read as a poller.
#[test]
fn poller_calls_refuse_a_socket_handle() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);

    assert_eq!(zmq_poller_size(socket), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    assert_eq!(
        zmq_poller_add(socket, socket, std::ptr::null_mut(), ZMQ_POLLIN),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    let mut handle = socket;
    assert_eq!(zmq_poller_destroy(&mut handle), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    assert_eq!(handle, socket, "a refused destroy leaves the pointer alone");

    assert_eq!(zmq_close(socket), 0);
    zmq_ctx_term(ctx);
}

#[test]
fn poller_wait_all_reports_socket_user_data() {
    let (ctx, push1, pull1) = push_pull_pair("wait-all-1");
    let push2 = zmq_socket(ctx, ZMQ_PUSH);
    let pull2 = zmq_socket(ctx, ZMQ_PULL);
    let addr2 = unique_addr("wait-all-2");
    assert_eq!(zmq_bind(pull2, addr2.as_ptr()), 0);
    assert_eq!(zmq_connect(push2, addr2.as_ptr()), 0);
    helpers::set_timeouts(push2, 1000);
    helpers::set_timeouts(pull2, 1000);
    std::thread::sleep(Duration::from_millis(20));

    let poller = zmq_poller_new();
    assert!(!poller.is_null());
    let tag1 = 0x1111usize;
    let tag2 = 0x2222usize;
    let user1 = std::ptr::from_ref(&tag1).cast::<c_void>().cast_mut();
    let user2 = std::ptr::from_ref(&tag2).cast::<c_void>().cast_mut();

    assert_eq!(zmq_poller_add(poller, pull1, user1, ZMQ_POLLIN), 0);
    assert_eq!(zmq_poller_add(poller, pull2, user2, ZMQ_POLLIN), 0);
    assert_eq!(zmq_poller_size(poller), 2);

    assert_eq!(zmq_send(push1, b"a".as_ptr().cast(), 1, 0), 1);
    assert_eq!(zmq_send(push2, b"b".as_ptr().cast(), 1, 0), 1);
    std::thread::sleep(Duration::from_millis(20));

    let mut events = blank_events::<2>();
    assert_eq!(
        zmq_poller_wait_all(poller, events.as_mut_ptr().cast(), 2, 1000),
        2
    );

    let seen = events
        .iter()
        .map(|event| (event.socket, event.user_data, event.events & ZMQ_POLLIN))
        .collect::<Vec<_>>();
    assert!(seen.contains(&(pull1, user1, ZMQ_POLLIN)));
    assert!(seen.contains(&(pull2, user2, ZMQ_POLLIN)));

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    assert!(poller_slot.is_null());
    zmq_close(push1);
    zmq_close(pull1);
    zmq_close(push2);
    zmq_close(pull2);
    zmq_ctx_term(ctx);
}

/// Registrations check the poller, then the socket or descriptor, then the
/// events, as in libzmq.
#[test]
fn poller_registrations_refuse_invalid_arguments() {
    const UNKNOWN_EVENT: i16 = 16;
    let (ctx, push, pull) = push_pull_pair("arguments");
    let null = std::ptr::null_mut();
    let poller = zmq_poller_new();
    let fails = |rc: i32, errno: i32| {
        assert_eq!((rc, omq_zmq::zmq_errno()), (-1, errno));
    };

    // No poller counts before no socket and no events.
    fails(
        zmq_poller_add(null, null, null, UNKNOWN_EVENT),
        libc::EFAULT,
    );
    fails(zmq_poller_modify(null, null, UNKNOWN_EVENT), libc::EFAULT);
    fails(zmq_poller_remove(null, null), libc::EFAULT);

    // A null pointer and another handle are no sockets.
    for no_socket in [null, ctx, poller] {
        fails(
            zmq_poller_add(poller, no_socket, null, UNKNOWN_EVENT),
            ZMQ_ENOTSOCK,
        );
        fails(
            zmq_poller_modify(poller, no_socket, UNKNOWN_EVENT),
            ZMQ_ENOTSOCK,
        );
        fails(zmq_poller_remove(poller, no_socket), ZMQ_ENOTSOCK);
    }
    assert_eq!(zmq_poller_size(poller), 0);

    fails(
        zmq_poller_add(poller, pull, null, UNKNOWN_EVENT),
        libc::EINVAL,
    );
    assert_eq!(zmq_poller_size(poller), 0);
    assert_eq!(zmq_poller_add(poller, pull, null, ZMQ_POLLIN), 0);
    fails(zmq_poller_modify(poller, pull, UNKNOWN_EVENT), libc::EINVAL);

    // The interests are still those of the add.
    assert_eq!(zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    let mut event = blank_events::<1>()[0];
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 1000),
        0
    );
    assert_eq!(event.events, ZMQ_POLLIN);

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[cfg(unix)]
#[test]
fn poller_descriptor_registrations_refuse_invalid_arguments() {
    const UNKNOWN_EVENT: i16 = 16;
    let null = std::ptr::null_mut();
    let poller = zmq_poller_new();
    let fails = |rc: i32, errno: i32| {
        assert_eq!((rc, omq_zmq::zmq_errno()), (-1, errno));
    };

    fails(
        zmq_poller_add_fd(null, -1, null, UNKNOWN_EVENT),
        libc::EFAULT,
    );
    fails(
        zmq_poller_add_fd(poller, -1, null, UNKNOWN_EVENT),
        libc::EBADF,
    );
    fails(zmq_poller_modify_fd(poller, -1, UNKNOWN_EVENT), libc::EBADF);
    fails(zmq_poller_remove_fd(poller, -1), libc::EBADF);
    fails(
        zmq_poller_add_fd(poller, 0, null, UNKNOWN_EVENT),
        libc::EINVAL,
    );
    assert_eq!(zmq_poller_size(poller), 0);

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
}

/// The entries that a wait does not fill hold no event of an earlier wait.
#[test]
fn poller_waits_blank_the_events_they_do_not_fill() {
    let (ctx, push, pull) = push_pull_pair("blank");
    let poller = zmq_poller_new();
    assert_eq!(
        zmq_poller_add(poller, pull, std::ptr::null_mut(), ZMQ_POLLIN),
        0
    );
    let stale = PollerEvent {
        socket: pull,
        fd: 5,
        user_data: pull,
        events: ZMQ_POLLIN,
    };
    let is_blank = |event: PollerEvent| {
        event.socket.is_null()
            && event.fd == invalid_fd()
            && event.user_data.is_null()
            && event.events == 0
    };

    let mut event = stale;
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 0),
        -1
    );
    assert!(is_blank(event), "{event:?}");

    assert_eq!(zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    let mut events = [stale; 3];
    assert_eq!(
        zmq_poller_wait_all(poller, events.as_mut_ptr().cast(), 3, 1000),
        1
    );
    assert_eq!(events[0].socket, pull);
    assert!(is_blank(events[1]) && is_blank(events[2]), "{events:?}");

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn poller_modify_zero_suppresses_and_restore_reports_event() {
    let (ctx, push, pull) = push_pull_pair("modify-zero");
    let poller = zmq_poller_new();
    assert_eq!(
        zmq_poller_add(poller, pull, std::ptr::null_mut(), ZMQ_POLLIN),
        0
    );
    assert_eq!(zmq_poller_modify(poller, pull, 0), 0);
    assert_eq!(zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    std::thread::sleep(Duration::from_millis(20));

    let mut event = blank_events::<1>()[0];
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    assert_eq!(zmq_poller_modify(poller, pull, ZMQ_POLLIN), 0);
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 1000),
        0
    );
    assert_eq!(event.socket, pull);
    assert_ne!(event.events & ZMQ_POLLIN, 0);

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn poller_validation_errors_match_errno_contract() {
    let (ctx, push, pull) = push_pull_pair("validation");
    let poller = zmq_poller_new();

    assert_eq!(
        zmq_poller_add(poller, pull, std::ptr::null_mut(), ZMQ_POLLIN),
        0
    );
    assert_eq!(
        zmq_poller_add(poller, pull, std::ptr::null_mut(), ZMQ_POLLIN),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(
        zmq_poller_add(
            poller,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            ZMQ_POLLIN,
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    assert_eq!(zmq_poller_remove(poller, std::ptr::null_mut()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    let mut null_poller_event = blank_events::<1>();
    assert_eq!(
        zmq_poller_wait(
            std::ptr::null_mut(),
            null_poller_event.as_mut_ptr().cast(),
            0,
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    assert_eq!(zmq_poller_wait(poller, std::ptr::null_mut(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    let mut event = blank_events::<1>()[0];
    for (n_events, errno) in [(-1, libc::EINVAL), (0, libc::EAGAIN)] {
        assert_eq!(
            zmq_poller_wait_all(poller, std::ptr::from_mut(&mut event).cast(), n_events, 0),
            -1
        );
        assert_eq!(omq_zmq::zmq_errno(), errno);
    }

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    assert_eq!(zmq_poller_destroy(&mut poller_slot), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    assert_eq!(zmq_poller_destroy(std::ptr::null_mut()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Without an interest a wait takes the whole timeout, so that a loop around
/// it does not spin. Without a timeout it fails: it could never end.
#[test]
fn poller_without_interests_waits_for_the_timeout() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let poller = zmq_poller_new();
    let mut event = blank_events::<1>()[0];
    let event = std::ptr::from_mut(&mut event).cast();

    for registered in [false, true] {
        if registered {
            assert_eq!(zmq_poller_add(poller, pull, std::ptr::null_mut(), 0), 0);
        }
        assert_eq!(zmq_poller_wait(poller, event, -1), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
        assert_eq!(zmq_poller_wait(poller, event, 0), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

        let start = Instant::now();
        assert_eq!(zmq_poller_wait(poller, event, 30), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
        assert!(start.elapsed() >= Duration::from_millis(30));
    }

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn poller_wait_after_ctx_shutdown_returns_eterm() {
    let (ctx, push, pull) = push_pull_pair("eterm");
    let poller = zmq_poller_new();
    assert_eq!(
        zmq_poller_add(poller, pull, std::ptr::null_mut(), ZMQ_POLLIN),
        0
    );

    assert_eq!(zmq_ctx_shutdown(ctx), 0);
    let mut event = blank_events::<1>()[0];
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ETERM);

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[cfg(unix)]
#[test]
fn poller_fd_lifecycle_reports_pipe_readability() {
    let mut fds = [-1; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);

    let poller = zmq_poller_new();
    let tag = 0xFDFDusize;
    let user = std::ptr::from_ref(&tag).cast::<c_void>().cast_mut();

    assert_eq!(zmq_poller_add_fd(poller, -1, user, ZMQ_POLLIN), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EBADF);

    assert_eq!(zmq_poller_add_fd(poller, fds[0], user, ZMQ_POLLIN), 0);
    assert_eq!(zmq_poller_add_fd(poller, fds[0], user, ZMQ_POLLIN), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_poller_modify_fd(poller, fds[0], 0), 0);

    let mut event = blank_events::<1>()[0];
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    assert_eq!(zmq_poller_modify_fd(poller, fds[0], ZMQ_POLLIN), 0);
    assert_eq!(unsafe { libc::write(fds[1], b"x".as_ptr().cast(), 1) }, 1);
    assert_eq!(
        zmq_poller_wait(poller, std::ptr::from_mut(&mut event).cast(), 1000),
        0
    );
    assert!(event.socket.is_null());
    assert_eq!(event.fd, fds[0]);
    assert_eq!(event.user_data, user);
    assert_ne!(event.events & ZMQ_POLLIN, 0);

    let mut fd = -1;
    assert_eq!(zmq_poller_fd(poller, &mut fd), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(zmq_poller_remove_fd(poller, fds[0]), 0);
    assert_eq!(zmq_poller_remove_fd(poller, fds[0]), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let mut poller_slot = poller;
    assert_eq!(zmq_poller_destroy(&mut poller_slot), 0);

    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
}
