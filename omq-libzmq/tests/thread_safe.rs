//! CLIENT, SERVER, RADIO, DISH, SCATTER, GATHER, PEER and CHANNEL sockets that
//! several threads use at once, as libzmq allows.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{Scope, ScopedJoinHandle};
use std::time::{Duration, Instant};

use omq_zmq::poll::ZmqPollItem;
use omq_zmq::{
    omq_recv_into, zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_shutdown, zmq_ctx_term,
    zmq_errno, zmq_getsockopt, zmq_join, zmq_leave, zmq_msg_close, zmq_msg_init_buffer,
    zmq_msg_init_data, zmq_msg_recv, zmq_msg_send, zmq_msg_set_group, zmq_poll, zmq_recv, zmq_send,
    zmq_setsockopt, zmq_socket, zmq_socket_monitor,
};

#[cfg(unix)]
const ZMQ_PULL: i32 = 7;
const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_RADIO: i32 = 14;
const ZMQ_DISH: i32 = 15;
const ZMQ_GATHER: i32 = 16;
const ZMQ_SCATTER: i32 = 17;
const ZMQ_PEER: i32 = 19;
const ZMQ_CHANNEL: i32 = 20;

const ZMQ_IDENTITY: i32 = 5;
const ZMQ_IMMEDIATE: i32 = 39;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_EVENTS: i32 = 15;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_THREAD_SAFE: i32 = 81;

const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_POLLIN: i16 = 1;
const ZMQ_POLLOUT: i16 = 2;
const ETERM: i32 = 156_384_765;
const ENOTSOCK: i32 = libc::ENOTSOCK;

const TIMEOUT_MS: i32 = 10_000;

/// A thread-safe socket.
#[derive(Clone, Copy)]
struct Shared(*mut c_void);

// SAFETY: that is what these tests are about.
unsafe impl Send for Shared {}
// SAFETY: as above.
unsafe impl Sync for Shared {}

impl Shared {
    fn new(ctx: *mut c_void, socket_type: i32) -> Self {
        let socket = zmq_socket(ctx, socket_type);
        assert!(!socket.is_null());
        helpers::set_timeouts(socket, TIMEOUT_MS);
        helpers::set_int_opt(socket, ZMQ_LINGER, 0);
        Self(socket)
    }

    /// For closures, which would capture only the pointer.
    fn handle(&self) -> *mut c_void {
        self.0
    }

    /// Two connected sockets, the first one bound.
    fn pair(ctx: *mut c_void, types: [i32; 2], hwm: i32, endpoint: &str) -> [Self; 2] {
        let [bound, connected] = types.map(|socket_type| Self::new(ctx, socket_type));
        for Self(socket) in [bound, connected] {
            helpers::set_int_opt(socket, ZMQ_SNDHWM, hwm);
            helpers::set_int_opt(socket, ZMQ_RCVHWM, hwm);
        }
        let endpoint = if endpoint == "tcp" {
            helpers::bind_random_tcp(bound.0)
        } else {
            let endpoint = CString::new(endpoint).unwrap();
            assert_eq!(zmq_bind(bound.0, endpoint.as_ptr()), 0);
            endpoint
        };
        assert_eq!(zmq_connect(connected.0, endpoint.as_ptr()), 0);
        [bound, connected]
    }

    fn send(self, part: &[u8], flags: i32) -> Result<(), i32> {
        let sent = zmq_send(self.0, part.as_ptr().cast(), part.len(), flags);
        if sent < 0 { Err(zmq_errno()) } else { Ok(()) }
    }

    fn receive(self, flags: i32) -> Result<Vec<u8>, i32> {
        let mut part = [0; 128];
        let size = zmq_recv(self.0, part.as_mut_ptr().cast(), part.len(), flags);
        match usize::try_from(size) {
            Ok(size) => Ok(part[..size].to_vec()),
            Err(_) => Err(zmq_errno()),
        }
    }

    fn poll(self, events: i16) -> Result<(), i32> {
        let mut item = ZmqPollItem {
            socket: self.0,
            events,
            ..blank_item()
        };
        match zmq_poll(&raw mut item, 1, 10_000) {
            0 => Err(libc::EAGAIN),
            1 => Ok(()),
            _ => Err(zmq_errno()),
        }
    }
}

fn blank_item() -> ZmqPollItem {
    ZmqPollItem {
        socket: std::ptr::null_mut(),
        fd: 0,
        events: 0,
        revents: 0,
    }
}

fn close(ctx: *mut c_void, sockets: impl IntoIterator<Item = Shared>) {
    for Shared(socket) in sockets {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// A lost wake shows as a call that ends only with its timeout. That call may
/// have begun a little before this.
fn without_timeout(run: impl FnOnce()) {
    let start = Instant::now();
    run();
    assert!(start.elapsed() < Duration::from_millis(TIMEOUT_MS as u64 / 2));
}

/// Message number `number`: of a size that is stored inline or not.
fn body(number: usize) -> Vec<u8> {
    let mut body = number.to_le_bytes().to_vec();
    body.resize([8, 50, 100][number % 3], number.to_le_bytes()[0]);
    body
}

/// Threads that send the messages up to `total` once each.
fn send_all<'scope>(
    scope: &'scope Scope<'scope, '_>,
    socket: Shared,
    threads: usize,
    next: &'scope AtomicUsize,
    total: usize,
) {
    for _ in 0..threads {
        scope.spawn(move || {
            loop {
                let number = next.fetch_add(1, Ordering::Relaxed);
                if number >= total {
                    return;
                }
                socket.send(&body(number), 0).expect("send");
            }
        });
    }
}

/// Mark one message as received. It must be whole and new.
fn check(message: &[u8], seen: &[AtomicUsize]) {
    let number = usize::from_le_bytes(message[..8].try_into().unwrap());
    assert_eq!(message, body(number));
    assert_eq!(seen[number].fetch_add(1, Ordering::Relaxed), 0);
}

#[test]
fn only_the_newer_socket_types_are_thread_safe() {
    let ctx = zmq_ctx_new();
    for socket_type in (0..=20).filter(|&socket_type| socket_type != 18) {
        let socket = zmq_socket(ctx, socket_type);
        let expected = i32::from(socket_type >= ZMQ_SERVER);
        let value = read_int(Shared(socket), ZMQ_THREAD_SAFE);
        assert_eq!(value, expected, "type {socket_type}");
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn threads_that_receive_on_one_socket_get_each_message_once() {
    const TOTAL: usize = 20_000;
    for (types, endpoint) in [
        ([ZMQ_GATHER, ZMQ_SCATTER], "tcp"),
        ([ZMQ_SERVER, ZMQ_CLIENT], "tcp"),
        ([ZMQ_CHANNEL, ZMQ_CHANNEL], "inproc://received-once"),
    ] {
        let ctx = zmq_ctx_new();
        let [receiver, sender] = Shared::pair(ctx, types, 100, endpoint);
        let next = AtomicUsize::new(0);
        let left = AtomicUsize::new(TOTAL);
        let seen: Vec<_> = (0..TOTAL).map(|_| AtomicUsize::new(0)).collect();

        std::thread::scope(|scope| {
            send_all(scope, sender, 2, &next, TOTAL);
            for _ in 0..3 {
                scope.spawn(|| {
                    // Whoever takes a number finds a message for it.
                    while take_one(&left) {
                        check(&receiver.receive(0).expect("receive"), &seen);
                    }
                });
            }
            scope.spawn(|| {
                while take_one(&left) {
                    let message = loop {
                        receiver.poll(ZMQ_POLLIN).expect("poll");
                        match receiver.receive(ZMQ_DONTWAIT) {
                            // Another thread was faster.
                            Err(libc::EAGAIN) => {}
                            result => break result.expect("receive"),
                        }
                    };
                    check(&message, &seen);
                }
            });
        });
        close(ctx, [receiver, sender]);
    }
}

fn take_one(left: &AtomicUsize) -> bool {
    // Atomic::try_update is unstable on MSRV 1.92.
    #[allow(deprecated)]
    left.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
        left.checked_sub(1)
    })
    .is_ok()
}

#[test]
fn threads_that_wait_for_space_in_one_socket_all_go_on() {
    const TOTAL: usize = 3_000;
    for endpoint in ["tcp", "inproc://space"] {
        let ctx = zmq_ctx_new();
        let [receiver, sender] = Shared::pair(ctx, [ZMQ_GATHER, ZMQ_SCATTER], 2, endpoint);
        let next = AtomicUsize::new(0);
        let seen: Vec<_> = (0..TOTAL).map(|_| AtomicUsize::new(0)).collect();

        let transfer = || {
            std::thread::scope(|scope| {
                send_all(scope, sender, 3, &next, TOTAL);
                scope.spawn(|| {
                    loop {
                        sender.poll(ZMQ_POLLOUT).expect("poll");
                        let number = next.fetch_add(1, Ordering::Relaxed);
                        if number >= TOTAL {
                            return;
                        }
                        sender.send(&body(number), 0).expect("send");
                    }
                });
                for _ in 0..TOTAL {
                    check(&receiver.receive(0).expect("receive"), &seen);
                }
            });
        };
        without_timeout(transfer);
        close(ctx, [receiver, sender]);
    }
}

/// Threads that wait for input and for space. `socket` has a peer that sends
/// nothing and no room.
fn start_waits<'scope>(
    scope: &'scope Scope<'scope, '_>,
    socket: Shared,
) -> Vec<ScopedJoinHandle<'scope, Result<(), i32>>> {
    let waits: [fn(Shared) -> Result<(), i32>; 4] = [
        |socket| socket.receive(0).map(drop),
        |socket| socket.send(b"x", 0),
        |socket| socket.poll(ZMQ_POLLIN),
        |socket| socket.poll(ZMQ_POLLOUT),
    ];
    let threads = waits.into_iter().chain(waits);
    let threads = threads
        .map(|wait| scope.spawn(move || wait(socket)))
        .collect();
    // Nothing tells when a thread waits. A late one fails all the same.
    std::thread::sleep(Duration::from_millis(100));
    threads
}

/// A CLIENT without a peer that takes its messages, and full.
fn full_client(ctx: *mut c_void) -> Shared {
    let client = Shared::new(ctx, ZMQ_CLIENT);
    helpers::set_int_opt(client.0, ZMQ_SNDHWM, 1);
    assert_eq!(zmq_connect(client.0, c"tcp://127.0.0.1:1".as_ptr()), 0);
    while client.send(b"x", ZMQ_DONTWAIT).is_ok() {}
    assert_eq!(zmq_errno(), libc::EAGAIN);
    client
}

#[test]
fn close_ends_the_waits_of_other_threads() {
    let ctx = zmq_ctx_new();
    let client = full_client(ctx);
    std::thread::scope(|scope| {
        let waits = start_waits(scope, client);
        without_timeout(|| {
            assert_eq!(zmq_close(client.0), 0);
            for wait in waits {
                assert_eq!(wait.join().unwrap(), Err(ENOTSOCK));
            }
        });
    });
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn shutdown_ends_the_waits_of_all_threads() {
    let ctx = zmq_ctx_new();
    let client = full_client(ctx);
    std::thread::scope(|scope| {
        let waits = start_waits(scope, client);
        without_timeout(|| {
            assert_eq!(zmq_ctx_shutdown(ctx), 0);
            for wait in waits {
                assert_eq!(wait.join().unwrap(), Err(ETERM));
            }
        });
    });
    close(ctx, [client]);
}

/// A CLIENT that never connected has no space. Its first connect makes some,
/// also if nobody listens there.
#[test]
fn a_wait_for_space_sees_the_first_connect_of_another_thread() {
    let ctx = zmq_ctx_new();
    let waits: [fn(Shared) -> Result<(), i32>; 2] = [
        |client| client.poll(ZMQ_POLLOUT),
        |client| client.send(b"x", 0),
    ];
    without_timeout(|| {
        for (wait, bound) in waits
            .into_iter()
            .flat_map(|wait| [(wait, false), (wait, true)])
        {
            let client = Shared::new(ctx, ZMQ_CLIENT);
            if bound {
                helpers::bind_random_tcp(client.0);
            }
            std::thread::scope(|scope| {
                let waited = scope.spawn(move || wait(client));
                std::thread::sleep(Duration::from_millis(20));
                assert_eq!(zmq_connect(client.0, c"tcp://127.0.0.1:1".as_ptr()), 0);
                assert_eq!(waited.join().unwrap(), Ok(()), "bound: {bound}");
            });
            assert_eq!(zmq_close(client.0), 0);
        }
    });
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// With `ZMQ_IMMEDIATE`, a send that waits from before the first connect goes to
/// the first connection.
#[test]
fn a_wait_for_space_ends_with_the_first_immediate_connection() {
    let ctx = zmq_ctx_new();
    without_timeout(|| {
        let client = Shared::new(ctx, ZMQ_CLIENT);
        helpers::bind_random_tcp(client.0);
        std::thread::scope(|scope| {
            let sent = scope.spawn(move || client.send(b"x", 0));
            std::thread::sleep(Duration::from_millis(20));
            helpers::set_int_opt(client.0, ZMQ_IMMEDIATE, 1);
            assert_eq!(zmq_connect(client.0, c"tcp://127.0.0.1:1".as_ptr()), 0);
            std::thread::sleep(Duration::from_millis(100));
            assert!(!sent.is_finished(), "a message for nobody");

            let server = Shared::new(ctx, ZMQ_SERVER);
            let endpoint = helpers::bind_random_tcp(server.0);
            assert_eq!(zmq_connect(client.0, endpoint.as_ptr()), 0);
            assert_eq!(sent.join().unwrap(), Ok(()));
            assert_eq!(server.receive(0).unwrap(), b"x");
            assert_eq!(zmq_close(server.0), 0);
        });
        assert_eq!(zmq_close(client.0), 0);
    });
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// The frames of a PEER message belong together: `[routing ID, body]`.
#[test]
fn each_thread_sends_and_receives_whole_peer_messages() {
    const PER_THREAD: usize = 1_000;
    const THREADS: usize = 3;
    let ctx = zmq_ctx_new();
    let peers = [Shared::new(ctx, ZMQ_PEER), Shared::new(ctx, ZMQ_PEER)];
    for (Shared(peer), name) in peers.into_iter().zip([b"peer-a", b"peer-b"]) {
        let set = zmq_setsockopt(peer, ZMQ_IDENTITY, name.as_ptr().cast(), name.len());
        assert_eq!(set, 0);
        helpers::set_int_opt(peer, ZMQ_ROUTER_MANDATORY, 1);
    }
    let [bound, connected] = peers;
    let endpoint = helpers::bind_random_tcp(bound.0);
    assert_eq!(zmq_connect(connected.0, endpoint.as_ptr()), 0);
    // A handshake makes the route.
    while connected.send(b"peer-a", ZMQ_SNDMORE).is_err() || connected.send(b"first", 0).is_err() {
        assert_eq!(zmq_errno(), libc::EHOSTUNREACH);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(bound.receive(0).unwrap(), b"peer-b");
    assert_eq!(bound.receive(0).unwrap(), b"first");

    let seen: Vec<_> = (0..THREADS * PER_THREAD)
        .map(|_| AtomicUsize::new(0))
        .collect();
    let start = Barrier::new(2 * THREADS);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (start, seen) = (&start, &seen);
            scope.spawn(move || {
                start.wait();
                for number in 0..PER_THREAD {
                    connected.send(b"peer-a", ZMQ_SNDMORE).expect("route");
                    let body = body(thread * PER_THREAD + number);
                    connected.send(&body, 0).expect("send");
                }
            });
            scope.spawn(move || {
                start.wait();
                for _ in 0..PER_THREAD {
                    assert_eq!(bound.receive(0).expect("route"), b"peer-b");
                    check(&bound.receive(0).expect("receive"), seen);
                }
            });
        }
    });
    close(ctx, peers);
}

fn send_to_group(Shared(radio): Shared, group: &CStr) {
    let mut message = [0_usize; 64 / size_of::<usize>()];
    let message = message.as_mut_ptr().cast();
    let body = group.to_bytes();
    zmq_msg_init_buffer(message, body.as_ptr().cast(), body.len());
    zmq_msg_set_group(message, group.as_ptr());
    assert_eq!(zmq_msg_send(message, radio, 0), 4);
}

fn read_int(Shared(socket): Shared, option: i32) -> i32 {
    let (mut value, mut size) = (-1, size_of::<i32>());
    let value_ptr = (&raw mut value).cast();
    assert_eq!(zmq_getsockopt(socket, option, value_ptr, &raw mut size), 0);
    value
}

/// Receives into a message whose free function takes the next one of `socket`.
/// Returns the size of both.
fn receive_while_freeing(
    socket: Shared,
    receive: impl Fn(*mut c_void, *mut c_void) -> i32,
) -> (i32, usize) {
    unsafe extern "C" fn take_next(size: *mut c_void, socket: *mut c_void) {
        let next = Shared(socket).receive(0).map_or(0, |next| next.len());
        // SAFETY: `size` is the variable below.
        unsafe { size.cast::<usize>().write(next) };
    }

    let mut next = 0_usize;
    let mut message = [0_usize; 64 / size_of::<usize>()];
    let message = message.as_mut_ptr();
    let size = size_of::<usize>();
    let data = (&raw mut next).cast();
    zmq_msg_init_data(message.cast(), data, size, Some(take_next), socket.0);
    let first = receive(message.cast(), socket.0);
    zmq_msg_close(message.cast());
    (first, next)
}

/// As in libzmq, whose sockets a thread can lock twice.
#[test]
fn a_free_function_can_use_the_socket_that_receives() {
    let (done, results) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let ctx = zmq_ctx_new();
        for kinds in [[ZMQ_SERVER, ZMQ_CLIENT], [ZMQ_GATHER, ZMQ_SCATTER]] {
            let endpoint = format!("inproc://free-{}", kinds[0]);
            let [receiver, sender] = Shared::pair(ctx, kinds, 10, &endpoint);
            for number in [0, 1, 0, 1] {
                sender.send(&body(number), 0).expect("send");
            }

            let sizes = receive_while_freeing(receiver, |message, socket| {
                zmq_msg_recv(message.cast(), socket, 0)
            });
            done.send(sizes).unwrap();
            let sizes = receive_while_freeing(receiver, |message, socket| {
                let info = std::ptr::null_mut();
                omq_recv_into(socket, std::ptr::null_mut(), 0, message.cast(), 0, info)
            });
            done.send(sizes).unwrap();
            assert_eq!(zmq_close(sender.0), 0);
            assert_eq!(zmq_close(receiver.0), 0);
        }
        assert_eq!(zmq_ctx_term(ctx), 0);
    });

    for _ in 0..4 {
        let sizes = results.recv_timeout(Duration::from_millis(TIMEOUT_MS as u64));
        assert_eq!(sizes, Ok((8, 50)));
    }
}

/// The first bind among them: it creates what the other calls use.
#[test]
fn a_dish_takes_all_calls_at_once() {
    const ROUNDS: usize = 20;
    let ctx = zmq_ctx_new();
    for round in 0..ROUNDS {
        let [dish, radio] = [ZMQ_DISH, ZMQ_RADIO].map(|kind| Shared::new(ctx, kind));
        let monitor = CString::new(format!("inproc://monitor-{round}")).unwrap();
        let calls: [&(dyn Fn() + Sync); 5] = [
            &|| {
                helpers::bind_random_tcp(dish.handle());
            },
            &|| {
                assert_eq!(zmq_join(dish.handle(), c"kept".as_ptr()), 0);
                assert_eq!(zmq_join(dish.handle(), c"left".as_ptr()), 0);
                assert_eq!(zmq_leave(dish.handle(), c"left".as_ptr()), 0);
            },
            &|| {
                assert_eq!(
                    zmq_socket_monitor(dish.handle(), monitor.as_ptr(), 0xffff),
                    0
                );
                assert_eq!(zmq_socket_monitor(dish.handle(), std::ptr::null(), 0), 0);
            },
            &|| {
                for _ in 0..20 {
                    assert_eq!(read_int(dish, ZMQ_EVENTS) & i32::from(ZMQ_POLLIN), 0);
                    assert_eq!(read_int(dish, ZMQ_RCVMORE), 0);
                    helpers::set_int_opt(dish.handle(), ZMQ_LINGER, 0);
                }
            },
            &|| {
                for _ in 0..20 {
                    assert_eq!(dish.receive(ZMQ_DONTWAIT), Err(libc::EAGAIN));
                }
            },
        ];
        let start = Barrier::new(calls.len());
        std::thread::scope(|scope| {
            for call in calls {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    call();
                });
            }
        });

        let endpoint = helpers::last_endpoint(dish.0);
        assert_eq!(zmq_connect(radio.0, endpoint.as_ptr()), 0);
        // The join takes a moment to arrive.
        let deadline = Instant::now() + Duration::from_secs(5);
        while read_int(dish, ZMQ_EVENTS) & i32::from(ZMQ_POLLIN) == 0 {
            assert!(Instant::now() < deadline, "the join was lost");
            send_to_group(radio, c"left");
            send_to_group(radio, c"kept");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(dish.receive(0).unwrap(), b"kept");
        assert_eq!(zmq_close(dish.0), 0);
        assert_eq!(zmq_close(radio.0), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// As in libzmq. The receive of other sockets fails with `EINTR`.
#[cfg(unix)]
#[test]
fn a_signal_does_not_end_the_wait_of_a_thread_safe_socket() {
    use std::os::unix::thread::JoinHandleExt;

    helpers::install_returning_signal_handler();
    let ctx = zmq_ctx_new();
    for (socket_type, errno) in [(ZMQ_GATHER, libc::EAGAIN), (ZMQ_PULL, libc::EINTR)] {
        let socket = Shared::new(ctx, socket_type);
        helpers::set_rcvtimeo(socket.0, 300);
        let receive = std::thread::spawn(move || {
            let socket = socket;
            socket.receive(0)
        });
        std::thread::sleep(Duration::from_millis(100));
        // SAFETY: the thread was not joined, so its handle is valid.
        unsafe { libc::pthread_kill(receive.as_pthread_t(), libc::SIGUSR1) };
        assert_eq!(receive.join().unwrap(), Err(errno));
        assert_eq!(zmq_close(socket.0), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
