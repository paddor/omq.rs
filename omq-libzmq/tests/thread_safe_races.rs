//! Calls on a thread-safe socket that meet a first bind or a receive of another
//! thread at a bad moment.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

#[cfg(unix)]
use helpers::get_int_opt;
use helpers::{bind_random_tcp, last_endpoint, set_int_opt, set_rcvtimeo, set_timeouts};
use omq_zmq::{
    recv_frame_with, zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno,
    zmq_join, zmq_leave, zmq_msg_init_buffer, zmq_msg_send, zmq_msg_set_group, zmq_recv, zmq_send,
    zmq_socket,
};

const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_RADIO: i32 = 14;
const ZMQ_DISH: i32 = 15;
const ZMQ_GATHER: i32 = 16;
const ZMQ_SCATTER: i32 = 17;

#[cfg(unix)]
const ZMQ_FD: i32 = 14;
#[cfg(unix)]
const ZMQ_EVENTS: i32 = 15;
const ZMQ_LINGER: i32 = 17;
const ZMQ_IMMEDIATE: i32 = 39;

#[cfg(unix)]
const ZMQ_DONTWAIT: i32 = 1;
#[cfg(unix)]
const ZMQ_POLLIN: i16 = 1;

#[derive(Clone, Copy)]
struct Shared(*mut c_void);

// SAFETY: these socket types are thread-safe.
unsafe impl Send for Shared {}
// SAFETY: as above.
unsafe impl Sync for Shared {}

impl Shared {
    fn new(ctx: *mut c_void, kind: i32) -> Self {
        let socket = zmq_socket(ctx, kind);
        assert!(!socket.is_null());
        set_int_opt(socket, ZMQ_LINGER, 0);
        set_timeouts(socket, 10_000);
        Self(socket)
    }

    /// For closures, which would capture only the pointer.
    fn handle(&self) -> *mut c_void {
        self.0
    }

    fn send(self, body: &[u8], flags: i32) -> Result<(), i32> {
        let sent = zmq_send(self.0, body.as_ptr().cast(), body.len(), flags);
        if sent < 0 { Err(zmq_errno()) } else { Ok(()) }
    }

    fn receive(self, flags: i32) -> Result<Vec<u8>, i32> {
        let mut body = [0; 16];
        let size = zmq_recv(self.0, body.as_mut_ptr().cast(), body.len(), flags);
        match usize::try_from(size) {
            Ok(size) => Ok(body[..size].to_vec()),
            Err(_) => Err(zmq_errno()),
        }
    }

    fn close(self) {
        assert_eq!(zmq_close(self.0), 0);
    }
}

/// A context with its threads already running, so that a first bind is quick.
fn warm_context() -> *mut c_void {
    let ctx = zmq_ctx_new();
    let socket = Shared::new(ctx, ZMQ_SERVER);
    bind_random_tcp(socket.0);
    socket.close();
    ctx
}

/// Run `call` and, a `delay` after its start, `other`.
fn beside<T: Send>(call: impl FnOnce() -> T + Send, delay: Duration, other: impl FnOnce()) -> T {
    let started = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let called = scope.spawn(|| {
            started.store(true, Ordering::Release);
            call()
        });
        while !started.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
        let end = Instant::now() + delay;
        while Instant::now() < end {
            std::hint::spin_loop();
        }
        other();
        called.join().unwrap()
    })
}

/// 0 to 200 microseconds.
fn delays(rounds: u64) -> impl Iterator<Item = Duration> {
    (0..rounds).map(|round| Duration::from_micros(round * 37 % 200))
}

/// An event loop waits on the descriptor while another thread takes the message
/// that made it readable. The next one must not wait unseen.
#[cfg(unix)]
#[test]
fn the_descriptor_tells_of_what_another_receiver_leaves() {
    let ctx = zmq_ctx_new();
    let [server, client] = [ZMQ_SERVER, ZMQ_CLIENT].map(|kind| Shared::new(ctx, kind));
    assert_eq!(zmq_bind(server.0, c"inproc://left".as_ptr()), 0);
    assert_eq!(zmq_connect(client.0, c"inproc://left".as_ptr()), 0);
    let fd = get_int_opt(server.0, ZMQ_FD).unwrap();
    let readable = |timeout| {
        let mut item = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one item.
        unsafe { libc::poll(&raw mut item, 1, timeout) == 1 }
    };

    for round in 0..200 {
        let first = std::thread::scope(|scope| {
            let receiver = scope.spawn(|| server.receive(0));
            // Read the events first, as the descriptor demands.
            while get_int_opt(server.0, ZMQ_EVENTS).unwrap() & i32::from(ZMQ_POLLIN) != 0 {}
            std::thread::sleep(Duration::from_millis(1));
            client.send(b"a", 0).unwrap();
            client.send(b"b", 0).unwrap();
            receiver.join().unwrap().unwrap()
        });
        assert_eq!(first, b"a");
        assert!(readable(5_000), "round {round}: a message waits unseen");
        assert_eq!(server.receive(ZMQ_DONTWAIT).unwrap(), b"b");
    }

    client.close();
    server.close();
    assert_eq!(zmq_ctx_term(ctx), 0);
}

fn send_to_group(Shared(radio): Shared, group: &CStr) {
    let mut message = [0_usize; 64 / size_of::<usize>()];
    let message = message.as_mut_ptr().cast();
    let body = group.to_bytes();
    zmq_msg_init_buffer(message, body.as_ptr().cast(), body.len());
    zmq_msg_set_group(message, group.as_ptr());
    assert!(zmq_msg_send(message, radio, 0) > 0);
}

/// The first bind sends the groups so far. A leave that comes meanwhile has to
/// wait for them.
#[test]
fn a_leave_beside_the_first_bind_takes_the_group_back() {
    let ctx = warm_context();
    let names: Vec<_> = (0..20)
        .map(|index| CString::new(format!("x{index}")).unwrap())
        .collect();
    for delay in delays(100) {
        let [dish, radio] = [ZMQ_DISH, ZMQ_RADIO].map(|kind| Shared::new(ctx, kind));
        for name in &names {
            assert_eq!(zmq_join(dish.0, name.as_ptr()), 0);
        }
        assert_eq!(zmq_join(dish.0, c"left".as_ptr()), 0);
        beside(
            move || {
                bind_random_tcp(dish.handle());
            },
            delay,
            || assert_eq!(zmq_leave(dish.0, c"left".as_ptr()), 0),
        );
        assert_eq!(zmq_join(dish.0, c"kept".as_ptr()), 0);

        let endpoint = last_endpoint(dish.0);
        assert_eq!(zmq_connect(radio.0, endpoint.as_ptr()), 0);
        set_rcvtimeo(dish.0, 1);
        let deadline = Instant::now() + Duration::from_secs(5);
        for _ in 0..2 {
            let received = loop {
                assert!(Instant::now() < deadline, "the join was lost");
                send_to_group(radio, c"left");
                send_to_group(radio, c"kept");
                if let Ok(received) = dish.receive(0) {
                    break received;
                }
            };
            assert_eq!(received, b"kept", "{delay:?}");
        }
        radio.close();
        dish.close();
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// Nobody listens at the first endpoint, for which `ZMQ_IMMEDIATE` lets nothing
/// queue. For the second one it may.
#[test]
fn a_wait_for_a_peer_sees_an_endpoint_that_queues() {
    let ctx = zmq_ctx_new();
    for kind in [ZMQ_CLIENT, ZMQ_SCATTER] {
        let socket = Shared::new(ctx, kind);
        set_int_opt(socket.0, ZMQ_IMMEDIATE, 1);
        assert_eq!(zmq_connect(socket.0, c"tcp://127.0.0.1:1".as_ptr()), 0);
        std::thread::scope(|scope| {
            let sent = scope.spawn(move || socket.send(b"x", 0));
            std::thread::sleep(Duration::from_millis(50));
            assert!(!sent.is_finished(), "a message for nobody");

            set_int_opt(socket.0, ZMQ_IMMEDIATE, 0);
            assert_eq!(zmq_connect(socket.0, c"tcp://127.0.0.1:2".as_ptr()), 0);
            assert_eq!(sent.join().unwrap(), Ok(()), "type {kind}");
        });
        socket.close();
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn a_receive_callback_can_use_the_socket() {
    let ctx = zmq_ctx_new();
    let kinds = [
        (ZMQ_SERVER, ZMQ_CLIENT, c"inproc://server"),
        (ZMQ_GATHER, ZMQ_SCATTER, c"inproc://gather"),
    ];
    for (receiver, sender, endpoint) in kinds {
        let [receiver, sender] = [receiver, sender].map(|kind| Shared::new(ctx, kind));
        assert_eq!(zmq_bind(receiver.0, endpoint.as_ptr()), 0);
        assert_eq!(zmq_connect(sender.0, endpoint.as_ptr()), 0);
        sender.send(b"first", 0).unwrap();
        sender.send(b"second", 0).unwrap();

        // A deadlock ends the test, not the thread.
        let (done, result) = channel();
        std::thread::spawn(move || {
            let messages = recv_frame_with(receiver.handle(), 0, |first, _| {
                (first.to_vec(), receiver.receive(0))
            });
            let _ = done.send(messages);
        });
        let messages = result.recv_timeout(Duration::from_secs(10));
        let messages = messages.expect("deadlock").unwrap();
        assert_eq!(messages, (b"first".to_vec(), Ok(b"second".to_vec())));
        receiver.close();
        sender.close();
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
