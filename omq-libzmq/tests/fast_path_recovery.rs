//! Verify fast paths recover after peer churn, and serve all peers in turn.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::time::Duration;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_disconnect, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket, zmq_socket_monitor,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_REP: i32 = 4;
const ZMQ_DEALER: i32 = 5;
const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_GATHER: i32 = 16;
const ZMQ_SCATTER: i32 = 17;
const ZMQ_CHANNEL: i32 = 20;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RECONNECT_IVL: i32 = 18;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_EVENT_ACCEPTED: i32 = 0x0020;
const ZMQ_EVENT_DISCONNECTED: i32 = 0x0200;

#[test]
fn inproc_recovers_after_disconnect_reconnect() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let addr = CString::new("inproc://recovery").unwrap();

    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(30));
    helpers::set_rcvtimeo(pull, 2000);

    let msg = b"hello";
    zmq_send(push, msg.as_ptr().cast(), msg.len(), 0);
    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"hello");

    zmq_disconnect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(30));

    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(30));

    let msg2 = b"world";
    zmq_send(push, msg2.as_ptr().cast(), msg2.len(), 0);
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"world");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn inproc_multi_churn() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let addr = CString::new("inproc://multi-churn").unwrap();

    zmq_bind(pull, addr.as_ptr());
    helpers::set_rcvtimeo(pull, 2000);

    for i in 0u8..5 {
        zmq_connect(push, addr.as_ptr());
        std::thread::sleep(Duration::from_millis(30));

        let msg = [i; 4];
        zmq_send(push, msg.as_ptr().cast(), msg.len(), 0);
        let mut buf = [0u8; 64];
        let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(rc, 4, "iteration {i}");
        assert_eq!(buf[0], i, "content mismatch at iteration {i}");

        zmq_disconnect(push, addr.as_ptr());
        std::thread::sleep(Duration::from_millis(30));
    }

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Accept every peer until the context ends.
fn spawn_zap_handler(ctx: *mut c_void) -> std::thread::JoinHandle<()> {
    let handler = zmq_socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, c"inproc://zeromq.zap.01".as_ptr()), 0);
    let handler = handler as usize;

    std::thread::spawn(move || {
        let handler = handler as *mut c_void;
        let receive = || {
            let mut frame = [0u8; 256];
            let size = usize::try_from(zmq_recv(handler, frame.as_mut_ptr().cast(), 256, 0));
            size.ok().map(|size| frame[..size].to_vec())
        };

        // A NULL request has six frames; the second one is its ID.
        while let Some(request) = (0..6).map(|_| receive()).collect::<Option<Vec<_>>>() {
            let reply: [&[u8]; 6] = [b"1.0", &request[1], b"200", b"OK", b"", b""];
            for (index, frame) in reply.iter().enumerate() {
                let flags = if index < 5 { ZMQ_SNDMORE } else { 0 };
                zmq_send(handler, frame.as_ptr().cast(), frame.len(), flags);
            }
        }
        zmq_close(handler);
    })
}

/// A socket that is bound but does not receive yet, with a monitor.
struct LateReceiver {
    ctx: *mut c_void,
    zap: Option<std::thread::JoinHandle<()>>,
    socket: *mut c_void,
    monitor: *mut c_void,
    endpoint: CString,
}

impl LateReceiver {
    fn bind(kind: i32, endpoint: &CStr, zap: bool) -> Self {
        let ctx = zmq_ctx_new();
        let socket = zmq_socket(ctx, kind);
        helpers::set_rcvtimeo(socket, 5000);
        let zap = zap.then(|| {
            zmq_setsockopt(socket, ZMQ_ZAP_DOMAIN, b"global".as_ptr().cast(), 6);
            spawn_zap_handler(ctx)
        });

        let events = ZMQ_EVENT_ACCEPTED | ZMQ_EVENT_DISCONNECTED;
        let address = c"inproc://late-receiver-monitor";
        assert_eq!(zmq_socket_monitor(socket, address.as_ptr(), events), 0);
        let monitor = zmq_socket(ctx, ZMQ_PAIR);
        helpers::set_rcvtimeo(monitor, 10_000);
        assert_eq!(zmq_connect(monitor, address.as_ptr()), 0);

        assert_eq!(zmq_bind(socket, endpoint.as_ptr()), 0);
        Self {
            ctx,
            zap,
            socket,
            monitor,
            endpoint: helpers::last_endpoint(socket),
        }
    }

    fn wait_for(&self, event: i32) {
        loop {
            let (mut header, mut endpoint) = ([0u8; 6], [0u8; 256]);
            let received = zmq_recv(self.monitor, header.as_mut_ptr().cast(), header.len(), 0);
            assert_eq!(received, 6, "no monitor event {event:#x}");
            zmq_recv(
                self.monitor,
                endpoint.as_mut_ptr().cast(),
                endpoint.len(),
                0,
            );
            if i32::from(u16::from_le_bytes([header[0], header[1]])) == event {
                return;
            }
        }
    }

    /// One more connection that sends `numbers`.
    fn connect(&self, kind: i32, numbers: std::ops::Range<u32>) -> *mut c_void {
        let sender = zmq_socket(self.ctx, kind);
        helpers::set_int_opt(sender, ZMQ_LINGER, 10_000);
        helpers::set_sndtimeo(sender, 5000);
        assert_eq!(zmq_connect(sender, self.endpoint.as_ptr()), 0);
        for number in numbers {
            let body = number.to_le_bytes();
            assert_eq!(zmq_send(sender, body.as_ptr().cast(), body.len(), 0), 4);
        }
        sender
    }

    /// Whatever these connections sent has arrived when this returns.
    fn leave(&self, senders: &[*mut c_void]) {
        for sender in senders {
            assert_eq!(zmq_close(*sender), 0);
        }
        for _ in senders {
            self.wait_for(ZMQ_EVENT_DISCONNECTED);
        }
    }

    /// One more connection that leaves `numbers` unread.
    fn connect_and_leave(&self, kind: i32, numbers: std::ops::Range<u32>) {
        self.leave(&[self.connect(kind, numbers)]);
    }

    fn receive(&self, count: usize) -> Vec<u32> {
        let receive = || {
            let mut body = [0u8; 4];
            let size = zmq_recv(self.socket, body.as_mut_ptr().cast(), body.len(), 0);
            (size == 4).then(|| u32::from_le_bytes(body))
        };
        std::iter::from_fn(receive).take(count).collect()
    }
}

impl Drop for LateReceiver {
    fn drop(&mut self) {
        zmq_close(self.monitor);
        zmq_close(self.socket);
        zmq_ctx_term(self.ctx);
        if let Some(zap) = self.zap.take() {
            zap.join().unwrap();
        }
    }
}

const EACH: u32 = 4;
const CONNECTIONS: u32 = 5;

/// PAIR and CHANNEL have one peer at a time. An application that lags behind
/// gets the messages of each connection before those of the next one.
#[test]
fn one_peer_sockets_keep_the_order_over_many_connections() {
    let expected: Vec<_> = (0..CONNECTIONS * EACH).collect();
    let cases = [
        (c"tcp://127.0.0.1:0", false),
        (c"tcp://127.0.0.1:0", true),
        (c"inproc://one-peer-order", false),
    ];

    for (endpoint, zap) in cases {
        for kind in [ZMQ_PAIR, ZMQ_CHANNEL] {
            let receiver = LateReceiver::bind(kind, endpoint, zap);
            for connection in 0..CONNECTIONS {
                let first = connection * EACH;
                receiver.connect_and_leave(kind, first..first + EACH);
            }

            let numbers = receiver.receive(expected.len());
            assert_eq!(numbers, expected, "{kind} {endpoint:?} ZAP: {zap}");
        }
    }
}

/// A connection that has not finished its handshake is not the peer. It must
/// not hold back or reorder the messages of those that have.
#[test]
fn an_unfinished_handshake_does_not_change_the_order() {
    let expected: Vec<_> = (0..CONNECTIONS * EACH).collect();

    for zap in [false, true] {
        let receiver = LateReceiver::bind(ZMQ_PAIR, c"tcp://127.0.0.1:0", zap);
        let address = receiver.endpoint.to_str().unwrap();
        let address = address.strip_prefix("tcp://").unwrap();
        let mut silent = Vec::new();

        for connection in 0..CONNECTIONS {
            let mut ended = 0;
            if connection < CONNECTIONS / 2 {
                silent.push(std::net::TcpStream::connect(address).unwrap());
                receiver.wait_for(ZMQ_EVENT_ACCEPTED);
            } else {
                ended = silent.drain(..).count();
            }

            let first = connection * EACH;
            receiver.connect_and_leave(ZMQ_PAIR, first..first + EACH);
            for _ in 0..ended {
                receiver.wait_for(ZMQ_EVENT_DISCONNECTED);
            }
        }

        assert_eq!(receiver.receive(expected.len()), expected, "ZAP: {zap}");
    }
}

/// Every peer whose messages wait gets one receive per round, whichever came
/// first, and also one that came after an earlier peer had left.
#[test]
fn peers_with_waiting_messages_get_equal_turns() {
    let kinds = [
        (ZMQ_PULL, ZMQ_PUSH),
        (ZMQ_DEALER, ZMQ_DEALER),
        (ZMQ_GATHER, ZMQ_SCATTER),
        (ZMQ_SERVER, ZMQ_CLIENT),
    ];

    for endpoint in [c"tcp://127.0.0.1:0", c"inproc://equal-turns"] {
        for (receiving, sending) in kinds {
            let receiver = LateReceiver::bind(receiving, endpoint, false);
            let numbers = |peer: u32| peer * EACH..(peer + 1) * EACH;
            receiver.connect_and_leave(sending, numbers(0));
            let others: Vec<_> = (1..CONNECTIONS)
                .map(|peer| receiver.connect(sending, numbers(peer)))
                .collect();
            receiver.leave(&others);

            let mut turns = receiver.receive((CONNECTIONS * EACH) as usize);
            for round in turns.chunks_mut(CONNECTIONS as usize) {
                round.sort_unstable();
            }
            let expected: Vec<_> = (0..EACH)
                .flat_map(|round| (0..CONNECTIONS).map(move |peer| peer * EACH + round))
                .collect();
            assert_eq!(turns, expected, "{receiving} {endpoint:?}");
        }
    }
}

/// A sender that starts again has its new messages read after the old ones, also
/// beside another peer, which was there first.
#[test]
fn a_reconnect_does_not_change_the_order_of_messages() {
    for with_other in [false, true] {
        let ctx = zmq_ctx_new();
        let receiver = zmq_socket(ctx, ZMQ_PULL);
        helpers::set_rcvtimeo(receiver, 5000);
        helpers::set_int_opt(receiver, ZMQ_RECONNECT_IVL, 1);
        let receive = || {
            let mut byte = 0_u8;
            assert_eq!(zmq_recv(receiver, (&raw mut byte).cast(), 1, 0), 1);
            byte
        };

        let other = zmq_socket(ctx, ZMQ_PUSH);
        if with_other {
            let endpoint = helpers::bind_random_tcp(other);
            assert_eq!(zmq_connect(receiver, endpoint.as_ptr()), 0);
            assert_eq!(zmq_send(other, [u8::MAX].as_ptr().cast(), 1, 0), 1);
            assert_eq!(receive(), u8::MAX);
        }

        let mut endpoint = c"tcp://127.0.0.1:0".to_owned();
        for start in [0, 4, 8] {
            let sender = zmq_socket(ctx, ZMQ_PUSH);
            helpers::set_int_opt(sender, ZMQ_LINGER, 5000);
            helpers::set_sndtimeo(sender, 5000);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            // The last sender may still have the port.
            while zmq_bind(sender, endpoint.as_ptr()) != 0 {
                assert!(std::time::Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            if start == 0 {
                endpoint = helpers::last_endpoint(sender);
                assert_eq!(zmq_connect(receiver, endpoint.as_ptr()), 0);
            }
            for number in start..start + 4_u8 {
                assert_eq!(zmq_send(sender, (&raw const number).cast(), 1, 0), 1);
            }
            assert_eq!(zmq_close(sender), 0);
        }

        // All of them have to wait at the same time.
        std::thread::sleep(Duration::from_millis(200));
        let numbers: Vec<_> = (0..12).map(|_| receive()).collect();
        assert!(numbers.is_sorted(), "{with_other}: {numbers:?}");
        for socket in [receiver, other] {
            zmq_close(socket);
        }
        zmq_ctx_term(ctx);
    }
}

/// The same when the application disconnects and connects again. The socket
/// keeps what it has received.
#[test]
fn a_new_connect_does_not_change_the_order_of_messages() {
    for with_other in [false, true] {
        let ctx = zmq_ctx_new();
        let receiver = zmq_socket(ctx, ZMQ_PULL);
        helpers::set_rcvtimeo(receiver, 5000);
        let senders = [c"inproc://new-connect", c"inproc://new-connect-other"];
        let [sender, other] = senders.map(|endpoint| {
            let sender = zmq_socket(ctx, ZMQ_PUSH);
            helpers::set_sndtimeo(sender, 5000);
            assert_eq!(zmq_bind(sender, endpoint.as_ptr()), 0);
            sender
        });
        let send = |sender, number: u8| {
            assert_eq!(zmq_send(sender, (&raw const number).cast(), 1, 0), 1);
        };

        if with_other {
            assert_eq!(zmq_connect(receiver, senders[1].as_ptr()), 0);
            send(other, 0);
        }
        for start in [0, 4, 8] {
            assert_eq!(zmq_connect(receiver, senders[0].as_ptr()), 0);
            (start..start + 4).for_each(|number| send(sender, number));
            assert_eq!(zmq_disconnect(receiver, senders[0].as_ptr()), 0);
        }

        let numbers = (0..12 + u8::from(with_other)).map(|_| {
            let mut byte = 0_u8;
            assert_eq!(zmq_recv(receiver, (&raw mut byte).cast(), 1, 0), 1);
            byte
        });
        let numbers: Vec<_> = numbers.collect();
        assert!(numbers.is_sorted(), "{with_other}: {numbers:?}");
        for socket in [receiver, sender, other] {
            zmq_close(socket);
        }
        zmq_ctx_term(ctx);
    }
}

/// An application that lags behind by less than its receive HWM loses no peer,
/// also if each one sent a single message and left.
#[test]
fn many_short_lived_peers_leave_one_message_each() {
    const PEERS: u32 = 1100;
    let pull = LateReceiver::bind(ZMQ_PULL, c"tcp://127.0.0.1:0", false);
    let numbers: Vec<_> = (0..PEERS).collect();
    for batch in numbers.chunks(20) {
        let connect = |&number| pull.connect(ZMQ_PUSH, number..number + 1);
        pull.leave(&batch.iter().map(connect).collect::<Vec<_>>());
    }

    let mut received = pull.receive(numbers.len());
    received.sort_unstable();
    assert_eq!(received, numbers);
}

/// Two sockets that never receive close with full queues. Each drops its input,
/// so that the other one's output drains. When the bound one ends first, the
/// other one may keep messages. Those are for the next socket that binds.
#[test]
fn one_peer_sockets_with_unread_input_close_with_unlimited_linger() {
    for kind in [ZMQ_PAIR, ZMQ_CHANNEL] {
        let contexts = [zmq_ctx_new(), zmq_ctx_new()];
        let sockets = contexts.map(|ctx| zmq_socket(ctx, kind));
        for socket in sockets {
            helpers::set_int_opt(socket, ZMQ_LINGER, -1);
            helpers::set_int_opt(socket, ZMQ_SNDHWM, 4);
            helpers::set_int_opt(socket, ZMQ_RCVHWM, 4);
            helpers::set_sndtimeo(socket, 500);
        }

        let endpoint = helpers::bind_random_tcp(sockets[0]);
        assert_eq!(zmq_connect(sockets[1], endpoint.as_ptr()), 0);
        // More than both queues and the kernel buffers hold.
        let body = vec![0_u8; 500_000];
        for socket in sockets {
            while zmq_send(socket, body.as_ptr().cast(), body.len(), 0) > 0 {}
        }

        for socket in sockets {
            assert_eq!(zmq_close(socket), 0);
        }
        let [bound, connected] = contexts.map(term);
        let end = bound.recv_timeout(Duration::from_secs(60));
        end.expect("the bound socket waits for the other one");

        let ctx = zmq_ctx_new();
        let next = zmq_socket(ctx, kind);
        helpers::set_int_opt(next, ZMQ_LINGER, 0);
        helpers::set_rcvtimeo(next, 100);
        assert_eq!(zmq_bind(next, endpoint.as_ptr()), 0);
        let start = std::time::Instant::now();
        while connected.try_recv().is_err() {
            assert!(start.elapsed() < Duration::from_secs(60), "{kind}");
            let mut body = [0_u8; 4];
            zmq_recv(next, body.as_mut_ptr().cast(), 4, 0);
        }
        assert_eq!(zmq_close(next), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

/// End the context on another thread, and tell when that is done.
fn term(ctx: *mut c_void) -> std::sync::mpsc::Receiver<()> {
    let ctx = ctx as usize;
    let (ended, end) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        assert_eq!(zmq_ctx_term(ctx as *mut c_void), 0);
        ended.send(()).unwrap();
    });

    end
}
