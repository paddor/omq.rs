//! Close a socket whose receive queue is full. What it sent still arrives.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_shutdown, zmq_ctx_term, zmq_getsockopt,
    zmq_recv, zmq_send, zmq_setsockopt, zmq_socket, zmq_socket_monitor,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_PUB: i32 = 1;
const ZMQ_REP: i32 = 4;
const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_STREAM: i32 = 11;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_ROUTING_ID: i32 = 5;
const ZMQ_EVENTS: i32 = 15;
const ZMQ_HEARTBEAT_IVL: i32 = 75;
const ZMQ_LINGER: i32 = 17;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_POLLIN: i32 = 1;
const ZMQ_EVENT_DISCONNECTED: i32 = 0x0200;

/// Two queues of these are more than the kernel buffers of a connection hold.
const BODY: usize = 1_000_000;
/// Over SHM, a received message of this size holds memory that the sender needs
/// for the next one.
#[cfg(target_os = "linux")]
const LEASED_BODY: usize = 1000;
const MINUTE: i32 = 60_000;

/// The queue behind the closing socket's connection.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Queue {
    /// The ring that the application reads already.
    Direct,
    /// A ring that the application has not come to yet. An earlier peer left a
    /// message in the one before.
    Pending,
    /// The queue that all other connections share.
    Pump,
    /// The lane that ZAP gives each connection.
    Zap,
}

const QUEUES: [Queue; 4] = [Queue::Direct, Queue::Pending, Queue::Pump, Queue::Zap];

/// Two DEALERs that have sent until nothing moved any more, each in its own
/// context.
struct Full {
    ctx: *mut c_void,
    peer_ctx: *mut c_void,
    closing: *mut c_void,
    peer: *mut c_void,
    /// Where `closing` is bound.
    endpoints: Vec<CString>,
    /// Messages from `closing` to `peer`.
    sent: u32,
}

fn dealer(ctx: *mut c_void, linger: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, ZMQ_DEALER);
    helpers::set_int_opt(socket, ZMQ_LINGER, linger);
    helpers::set_int_opt(socket, ZMQ_SNDHWM, 4);
    helpers::set_int_opt(socket, ZMQ_RCVHWM, 4);
    socket
}

fn send(socket: *mut c_void, number: u32) -> bool {
    send_sized(socket, number, BODY)
}

fn send_sized(socket: *mut c_void, number: u32, size: usize) -> bool {
    let mut body = vec![0_u8; size];
    body[..4].copy_from_slice(&number.to_le_bytes());
    zmq_send(socket, body.as_ptr().cast(), body.len(), 0) > 0
}

/// Send until the peer has taken nothing for a while.
fn fill(socket: *mut c_void, size: usize) -> u32 {
    helpers::set_sndtimeo(socket, 10_000);
    assert!(send_sized(socket, 0, size));
    helpers::set_sndtimeo(socket, 500);
    let mut sent = 1;
    while send_sized(socket, sent, size) {
        sent += 1;
    }
    sent
}

impl Full {
    /// `endpoint` makes a new one for each number.
    fn new(queue: Queue, endpoint: impl Fn(u32) -> CString, linger: i32) -> Self {
        Self::with_bodies(BODY, queue, endpoint, linger)
    }

    fn with_bodies(
        size: usize,
        queue: Queue,
        endpoint: impl Fn(u32) -> CString,
        linger: i32,
    ) -> Self {
        let (ctx, peer_ctx) = (zmq_ctx_new(), zmq_ctx_new());
        let closing = dealer(ctx, linger);
        let peer = dealer(peer_ctx, linger);
        if queue == Queue::Zap {
            spawn_zap_handler(ctx);
            zmq_setsockopt(closing, ZMQ_ZAP_DOMAIN, b"global".as_ptr().cast(), 6);
        }

        let bind = |number| {
            assert_eq!(zmq_bind(closing, endpoint(number).as_ptr()), 0);
            helpers::last_endpoint(closing)
        };
        let mut endpoints = vec![bind(0)];
        if queue == Queue::Pending {
            leave_one_message(ctx, closing, &endpoints[0]);
        }
        if queue == Queue::Pump {
            // Both sides read the first connection directly.
            endpoints.push(bind(1));
        }
        for endpoint in &endpoints {
            assert_eq!(zmq_connect(peer, endpoint.as_ptr()), 0);
        }

        fill(peer, size);
        let sent = fill(closing, size);
        Self {
            ctx,
            peer_ctx,
            closing,
            peer,
            endpoints,
            sent,
        }
    }

    /// Everything that `closing` sent, each message once.
    fn assert_all_arrive(self, what: &str) {
        helpers::set_rcvtimeo(self.peer, 20_000);
        let mut body = vec![0_u8; BODY];
        let mut numbers: Vec<_> = (0..self.sent)
            .map_while(|_| {
                let size = zmq_recv(self.peer, body.as_mut_ptr().cast(), BODY, 0);
                (size > 0).then(|| u32::from_le_bytes(body[..4].try_into().unwrap()))
            })
            .collect();
        numbers.sort_unstable();
        assert_eq!(numbers, (0..self.sent).collect::<Vec<_>>(), "{what}");

        helpers::set_int_opt(self.peer, ZMQ_LINGER, 0);
        assert_eq!(zmq_close(self.peer), 0);
        assert_eq!(zmq_ctx_term(self.peer_ctx), 0);
        assert_eq!(zmq_ctx_term(self.ctx), 0);
    }
}

/// Connect, send, and leave. `receiver` reads nothing.
fn leave_one_message(ctx: *mut c_void, receiver: *mut c_void, endpoint: &CStr) {
    let address = c"inproc://close-unread-monitor";
    let events = ZMQ_EVENT_DISCONNECTED;
    assert_eq!(zmq_socket_monitor(receiver, address.as_ptr(), events), 0);
    let monitor = zmq_socket(ctx, ZMQ_PAIR);
    helpers::set_rcvtimeo(monitor, 20_000);
    assert_eq!(zmq_connect(monitor, address.as_ptr()), 0);

    let sender = dealer(ctx, MINUTE);
    assert_eq!(zmq_connect(sender, endpoint.as_ptr()), 0);
    assert_eq!(zmq_send(sender, b"early".as_ptr().cast(), 5, 0), 5);
    assert_eq!(zmq_close(sender), 0);
    let mut event = [0_u8; 6];
    assert_eq!(zmq_recv(monitor, event.as_mut_ptr().cast(), 6, 0), 6);
    assert_eq!(zmq_close(monitor), 0);

    let (mut events, mut size) = (0_i32, size_of::<i32>());
    zmq_getsockopt(
        receiver,
        ZMQ_EVENTS,
        (&raw mut events).cast(),
        &raw mut size,
    );
    assert_ne!(events & ZMQ_POLLIN, 0, "the message waits");
}

/// Accept every peer until the context ends.
fn spawn_zap_handler(ctx: *mut c_void) {
    let handler = zmq_socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, c"inproc://zeromq.zap.01".as_ptr()), 0);
    let handler = handler as usize;

    std::thread::spawn(move || {
        let handler = handler as *mut c_void;
        let receive = || {
            let mut frame = [0_u8; 256];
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
    });
}

fn tcp(_: u32) -> CString {
    c"tcp://127.0.0.1:0".into()
}

#[cfg(target_os = "linux")]
fn local(scheme: &'static str, test: &'static str) -> impl Fn(u32) -> CString {
    move |number| {
        let name = format!(
            "{scheme}://@omq-{scheme}-{test}-{number}-{}",
            std::process::id()
        );
        CString::new(name).unwrap()
    }
}

/// The peer reads only after the close.
fn output_survives_a_close(scheme: &str, endpoint: impl Fn(u32) -> CString) {
    for queue in QUEUES {
        let full = Full::new(queue, &endpoint, MINUTE);
        assert_eq!(zmq_close(full.closing), 0);
        full.assert_all_arrive(&format!("{scheme} {queue:?}"));
    }
}

#[test]
fn a_close_with_a_full_receive_queue_delivers_its_output_over_tcp() {
    output_survives_a_close("tcp", tcp);
}

#[cfg(target_os = "linux")]
#[test]
fn a_close_with_a_full_receive_queue_delivers_its_output_over_ipc() {
    output_survives_a_close("ipc", local("ipc", "close-one"));
}

#[test]
fn a_close_after_a_context_shutdown_delivers_its_output() {
    for queue in QUEUES {
        let full = Full::new(queue, tcp, MINUTE);
        assert_eq!(zmq_ctx_shutdown(full.ctx), 0);
        assert_eq!(zmq_close(full.closing), 0);
        full.assert_all_arrive(&format!("{queue:?}"));
    }
}

/// Run `call` on another thread, and wait for it no longer than a minute.
fn ends(call: impl FnOnce() + Send + 'static) -> bool {
    let (ended, end) = mpsc::channel();
    std::thread::spawn(move || {
        call();
        let _ = ended.send(());
    });
    end.recv_timeout(Duration::from_secs(60)).is_ok()
}

fn term(ctx: *mut c_void) -> impl FnOnce() + Send + 'static {
    let ctx = ctx as usize;
    move || assert_eq!(zmq_ctx_term(ctx as *mut c_void), 0)
}

/// Neither side reads. The bound one ends at once, whatever its peer still has
/// for it. The other one may keep messages, and those are for the next socket
/// that binds.
fn two_closes_end(scheme: &str, size: usize, queues: &[Queue], endpoint: impl Fn(u32) -> CString) {
    for &queue in queues {
        let full = Full::with_bodies(size, queue, &endpoint, -1);
        assert_eq!(zmq_close(full.closing), 0);
        assert_eq!(zmq_close(full.peer), 0);
        assert!(ends(term(full.ctx)), "{scheme} {queue:?} waits for ever");

        let next_ctx = zmq_ctx_new();
        let next = dealer(next_ctx, 0);
        for endpoint in &full.endpoints {
            assert_eq!(zmq_bind(next, endpoint.as_ptr()), 0);
        }
        let reader = next as usize;
        let reading = std::thread::spawn(move || {
            let mut body = [0_u8; 4];
            while zmq_recv(reader as *mut c_void, body.as_mut_ptr().cast(), 4, 0) >= 0 {}
            zmq_close(reader as *mut c_void);
        });
        assert!(ends(term(full.peer_ctx)), "{scheme} {queue:?}: the peer");
        assert_eq!(zmq_ctx_shutdown(next_ctx), 0);
        reading.join().unwrap();
        assert_eq!(zmq_ctx_term(next_ctx), 0);
    }
}

#[test]
fn two_closes_with_full_receive_queues_end_over_tcp() {
    two_closes_end("tcp", BODY, &QUEUES, tcp);
}

#[cfg(target_os = "linux")]
#[test]
fn two_closes_with_full_receive_queues_end_over_ipc() {
    two_closes_end("ipc", BODY, &QUEUES, local("ipc", "close-both"));
}

#[cfg(target_os = "linux")]
#[test]
fn two_closes_with_full_receive_queues_end_over_shm() {
    // There is no ZAP over SHM.
    let queues = [Queue::Direct, Queue::Pending, Queue::Pump];
    for size in [LEASED_BODY, BODY] {
        two_closes_end("shm", size, &queues, local("shm", "close-both"));
    }
}

/// More than the kernel buffers of a connection and the peer's queue hold.
const OUTPUT: u32 = 30;

/// A socket that takes its messages from its connections one by one. It has a
/// full receive queue, and sends numbered messages that nobody reads yet.
fn routing_socket(kind: i32) -> (*mut c_void, *mut c_void, CString) {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, kind);
    helpers::set_int_opt(socket, ZMQ_LINGER, MINUTE);
    helpers::set_int_opt(socket, ZMQ_SNDHWM, 1000);
    helpers::set_int_opt(socket, ZMQ_RCVHWM, 4);
    helpers::set_rcvtimeo(socket, 20_000);
    assert_eq!(zmq_bind(socket, c"tcp://127.0.0.1:0".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(socket);
    (ctx, socket, endpoint)
}

fn send_output(socket: *mut c_void, to: Option<&[u8]>) {
    for number in 0..OUTPUT {
        if let Some(id) = to {
            let sent = zmq_send(socket, id.as_ptr().cast(), id.len(), ZMQ_SNDMORE);
            assert_eq!(usize::try_from(sent), Ok(id.len()));
        }
        assert!(send(socket, number));
    }
}

/// A ROUTER and an XPUB take messages from their peers one at a time. Closing
/// must not lose the output when one of those finds the receive queue closed.
#[test]
fn a_close_of_a_routing_socket_with_a_full_receive_queue_delivers_its_output() {
    for (kind, peer_kind) in [(ZMQ_ROUTER, ZMQ_DEALER), (ZMQ_XPUB, ZMQ_XSUB)] {
        let (ctx, socket, endpoint) = routing_socket(kind);
        let peer_ctx = zmq_ctx_new();
        let peer = zmq_socket(peer_ctx, peer_kind);
        helpers::set_int_opt(peer, ZMQ_LINGER, 0);
        helpers::set_rcvtimeo(peer, 20_000);
        zmq_setsockopt(peer, ZMQ_ROUTING_ID, b"P".as_ptr().cast(), 1);
        assert_eq!(zmq_connect(peer, endpoint.as_ptr()), 0);
        // The XSUB subscribes to everything, and then to many topics.
        assert_eq!(zmq_send(peer, b"\x01".as_ptr().cast(), 1, 0), 1);
        for topic in 0..2000_u32 {
            let message = [&[1], &topic.to_be_bytes()[..]].concat();
            assert_eq!(zmq_send(peer, message.as_ptr().cast(), 5, 0), 5);
        }

        let mut first = [0_u8; 8];
        assert!(zmq_recv(socket, first.as_mut_ptr().cast(), 8, 0) > 0);
        send_output(socket, (kind == ZMQ_ROUTER).then_some(b"P"));
        assert_eq!(zmq_close(socket), 0);

        let mut body = vec![0_u8; BODY];
        for number in 0..OUTPUT {
            let size = zmq_recv(peer, body.as_mut_ptr().cast(), BODY, 0);
            assert!(size > 0, "{kind}: {number} of {OUTPUT} arrived");
            assert_eq!(body[..4], number.to_le_bytes(), "{kind}");
        }
        assert_eq!(zmq_close(peer), 0);
        assert_eq!(zmq_ctx_term(peer_ctx), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

/// Subscribe to one topic after the other until `stop`. Returns the numbers of
/// the messages that arrive meanwhile.
fn subscribe_without_end(endpoint: &CStr, stop: &AtomicBool) -> Vec<u32> {
    let ctx = zmq_ctx_new();
    let peer = zmq_socket(ctx, ZMQ_XSUB);
    helpers::set_int_opt(peer, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(peer, endpoint.as_ptr()), 0);
    assert_eq!(zmq_send(peer, b"\x01".as_ptr().cast(), 1, 0), 1);

    let mut body = [0_u8; 4];
    let mut numbers = Vec::new();
    let mut topic = 0_u32;
    while !stop.load(Ordering::Relaxed) {
        for _ in 0..20 {
            let message = [&[1], &topic.to_be_bytes()[..]].concat();
            zmq_send(peer, message.as_ptr().cast(), 5, ZMQ_DONTWAIT);
            topic += 1;
        }
        if zmq_recv(peer, body.as_mut_ptr().cast(), 4, ZMQ_DONTWAIT) > 0 {
            numbers.push(u32::from_le_bytes(body));
        }
    }

    assert_eq!(zmq_close(peer), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
    numbers
}

/// The subscriptions concern nothing that the socket has accepted, and must
/// not hold up its close.
#[test]
fn a_close_ends_while_the_peers_subscribe_without_a_pause() {
    for kind in [ZMQ_PUB, ZMQ_XPUB] {
        let (ctx, socket, endpoint) = routing_socket(kind);
        helpers::set_int_opt(socket, ZMQ_LINGER, -1);
        let stop = Arc::new(AtomicBool::new(false));
        let peers = [(); 3].map(|()| {
            let (endpoint, stop) = (endpoint.clone(), stop.clone());
            std::thread::spawn(move || subscribe_without_end(&endpoint, &stop))
        });
        std::thread::sleep(Duration::from_secs(1));
        for number in 0..OUTPUT {
            let body = number.to_le_bytes();
            assert_eq!(zmq_send(socket, body.as_ptr().cast(), 4, 0), 4);
        }
        assert_eq!(zmq_close(socket), 0);

        assert!(ends(term(ctx)), "{kind} waits for ever");
        std::thread::sleep(Duration::from_secs(1));
        stop.store(true, Ordering::Relaxed);
        for peer in peers {
            let numbers = peer.join().unwrap();
            assert_eq!(numbers, (0..OUTPUT).collect::<Vec<_>>(), "{kind}");
        }
    }
}

#[test]
fn a_close_of_a_stream_socket_with_a_full_receive_queue_delivers_its_output() {
    let (ctx, socket, endpoint) = routing_socket(ZMQ_STREAM);
    let address = endpoint.to_str().unwrap().strip_prefix("tcp://").unwrap();
    let mut peer = std::net::TcpStream::connect(address).unwrap();
    peer.set_write_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    while peer.write(&[7_u8; 10_000]).is_ok() {}

    let mut id = [0_u8; 16];
    let size = zmq_recv(socket, id.as_mut_ptr().cast(), 16, 0);
    let id = &id[..usize::try_from(size).unwrap()];
    send_output(socket, Some(id));
    assert_eq!(zmq_close(socket), 0);

    peer.set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut received = vec![0_u8; BODY];
    for number in 0..OUTPUT {
        let outcome = peer.read_exact(&mut received);
        assert!(outcome.is_ok(), "{number} of {OUTPUT}: {outcome:?}");
        assert_eq!(received[..4], number.to_le_bytes());
    }
    drop(peer);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

/// The peer keeps its connection open, but reads nothing and sends no more. No
/// PING gets past the output that it doesn't take.
#[test]
fn a_close_with_heartbeats_gives_up_a_peer_that_hangs() {
    let ctx = zmq_ctx_new();
    let socket = dealer(ctx, -1);
    helpers::set_int_opt(socket, ZMQ_HEARTBEAT_IVL, 100);
    assert_eq!(zmq_bind(socket, c"tcp://127.0.0.1:0".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(socket);
    let address = endpoint.to_str().unwrap().strip_prefix("tcp://").unwrap();

    // The handshake of a DEALER, and more messages than the socket queues.
    let mut peer = std::net::TcpStream::connect(address).unwrap();
    let mut input = vec![0; 64];
    input[0] = 0xFF;
    input[9] = 0x7F;
    input[10..16].copy_from_slice(b"\x03\x01NULL");
    input.extend_from_slice(b"\x04\x1C\x05READY\x0BSocket-Type\0\0\0\x06DEALER");
    input.extend(b"\0\x02hi".repeat(100));
    peer.write_all(&input).unwrap();

    fill(socket, BODY);
    assert_eq!(zmq_close(socket), 0);
    assert!(ends(term(ctx)), "waits for ever");
    drop(peer);
}
