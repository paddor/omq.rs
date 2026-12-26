//! Calls on a thread-safe socket that another thread closes meanwhile.

use std::ffi::{CStr, CString, c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::*;
use crate::error::{ENOTSOCK, zmq_errno};
use crate::{zmq_ctx_new, zmq_ctx_term, zmq_getsockopt, zmq_join, zmq_poll};

const ZMQ_PULL: c_int = 7;
const ZMQ_SERVER: c_int = 12;
const ZMQ_DISH: c_int = 15;
const ZMQ_LAST_ENDPOINT: c_int = 32;
const ZMQ_POLLIN: i16 = 1;
const ANY: &CStr = c"tcp://127.0.0.1:*";

/// A thread-safe socket, or items to poll.
#[derive(Clone, Copy)]
struct Shared(*mut c_void);

// SAFETY: these socket types are thread-safe, and one thread polls.
unsafe impl Send for Shared {}
// SAFETY: as above.
unsafe impl Sync for Shared {}

impl Shared {
    /// For closures, which would capture only the pointer.
    fn handle(&self) -> *mut c_void {
        self.0
    }

    fn bound(ctx: *mut c_void, kind: c_int) -> Self {
        let socket = zmq_socket(ctx, kind);
        assert!(!socket.is_null());
        assert_eq!(zmq_bind(socket, ANY.as_ptr()), 0);
        Self(socket)
    }

    fn endpoint(self) -> CString {
        let mut endpoint = [0_u8; 64];
        let mut size = endpoint.len();
        let endpoint_ptr = endpoint.as_mut_ptr().cast();
        let rc = zmq_getsockopt(self.0, ZMQ_LAST_ENDPOINT, endpoint_ptr, &raw mut size);
        assert_eq!(rc, 0);
        CStr::from_bytes_until_nul(&endpoint).unwrap().to_owned()
    }
}

fn result(rc: c_int) -> Result<(), c_int> {
    if rc < 0 { Err(zmq_errno()) } else { Ok(()) }
}

/// The result of a `call` on `socket`, which this thread closes a `delay` after
/// its start.
fn close_during<T: Send>(
    socket: Shared,
    delay: Duration,
    call: impl FnOnce(*mut c_void) -> T + Send,
) -> T {
    // A call that begins after the close must not find freed memory.
    // SAFETY: the socket is open.
    let kept = unsafe { crate::handle::socket(socket.0) }.unwrap();
    let started = AtomicBool::new(false);
    let result = std::thread::scope(|scope| {
        let called = scope.spawn(|| {
            started.store(true, Ordering::Release);
            call(socket.handle())
        });
        while !started.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
        let end = Instant::now() + delay;
        while Instant::now() < end {
            std::hint::spin_loop();
        }
        assert_eq!(zmq_close(socket.0), 0);
        called.join().unwrap()
    });
    drop(kept);
    result
}

/// 0 to 200 microseconds.
fn delays(rounds: u64) -> impl Iterator<Item = Duration> {
    (0..rounds).map(|round| Duration::from_micros(round * 37 % 200))
}

#[test]
fn a_poll_that_just_begins_ends_with_the_close() {
    let ctx = zmq_ctx_new();
    let pull = Shared::bound(ctx, ZMQ_PULL);
    for delay in delays(300) {
        let server = Shared::bound(ctx, ZMQ_SERVER);
        let item = |Shared(socket)| crate::poll::ZmqPollItem {
            socket,
            fd: 0,
            events: ZMQ_POLLIN,
            revents: 0,
        };
        // The many others make the preparation of the wait take longer.
        let mut items: Vec<_> = (0..100).map(|_| item(pull)).collect();
        items.push(item(server));
        let first = Shared(items.as_mut_ptr().cast());

        let begin = Instant::now();
        let polled = close_during(server, delay, move |_| {
            result(zmq_poll(first.handle().cast(), 101, 5_000))
        });
        assert_eq!(polled, Err(ENOTSOCK), "{delay:?}");
        assert!(begin.elapsed() < Duration::from_secs(4), "{delay:?}");
    }
    assert_eq!(zmq_close(pull.0), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn a_first_bind_leaves_nothing_behind_a_close() {
    let ctx = zmq_ctx_new();
    for delay in delays(100) {
        let free = Shared::bound(ctx, ZMQ_SERVER);
        let endpoint = free.endpoint();
        assert_eq!(zmq_close(free.0), 0);

        let bind = |socket| result(zmq_bind(socket, endpoint.as_ptr()));
        let server = Shared(zmq_socket(ctx, ZMQ_SERVER));
        let bound = close_during(server, delay, bind);
        // Another process can have taken the address since.
        let expected = matches!(bound, Ok(()) | Err(ENOTSOCK | libc::EADDRINUSE));
        assert!(expected, "{bound:?}");

        let next = zmq_socket(ctx, ZMQ_SERVER);
        let deadline = Instant::now() + Duration::from_secs(5);
        while let Err(errno) = bind(next) {
            assert_eq!(errno, libc::EADDRINUSE);
            assert!(Instant::now() < deadline, "still in use after {delay:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(zmq_close(next), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

type Call = fn(*mut c_void) -> c_int;

/// The context has not ended, so no call may fail as if it had.
#[test]
fn a_call_on_a_socket_that_closes_fails_with_enotsock() {
    let ctx = zmq_ctx_new();
    let peer = c"tcp://127.0.0.1:1";
    let calls: [(&str, Call); 4] = [
        ("bind", |socket| zmq_bind(socket, ANY.as_ptr())),
        ("connect", |socket| {
            zmq_connect(socket, c"tcp://127.0.0.1:1".as_ptr())
        }),
        ("disconnect", |socket| {
            zmq_disconnect(socket, c"tcp://127.0.0.1:1".as_ptr())
        }),
        ("join", |socket| zmq_join(socket, c"group".as_ptr())),
    ];
    for (name, call) in calls {
        for delay in delays(200) {
            let dish = Shared(zmq_socket(ctx, ZMQ_DISH));
            assert_eq!(zmq_connect(dish.0, peer.as_ptr()), 0);
            let called = close_during(dish, delay, |socket| result(call(socket)));
            assert!(
                matches!(called, Ok(()) | Err(ENOTSOCK)),
                "{name}: {called:?}"
            );
        }
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
