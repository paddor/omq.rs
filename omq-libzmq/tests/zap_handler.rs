//! The ZAP handler is an ordinary socket: others connect to it, it has more
//! endpoints, and it works in a proxy and with a monitor.

mod helpers;

use std::ffi::{CStr, c_void};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use omq_zmq::poll::ZmqPollItem;
use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_set, zmq_ctx_shutdown, zmq_ctx_term,
    zmq_errno, zmq_getsockopt, zmq_poll, zmq_proxy, zmq_recv, zmq_send, zmq_setsockopt, zmq_socket,
    zmq_socket_monitor, zmq_unbind,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_LINGER: i32 = 17;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_POLLIN: libc::c_short = 1;
const ZMQ_MAX_SOCKETS: i32 = 2;
const ZMQ_EVENT_LISTENING: u16 = 0x0008;
const ZMQ_EVENT_CLOSED: u16 = 0x0080;
const ZMQ_EVENT_MONITOR_STOPPED: u16 = 0x0400;
const ZMQ_EVENT_HANDSHAKE_FAILED_AUTH: i32 = 0x4000;
const ZMQ_EVENT_ALL: i32 = 0xFFFF;

const ZAP: &CStr = c"inproc://zeromq.zap.01";

/// A raw socket or context pointer that another thread takes over.
struct Handed(*mut c_void);
// SAFETY: only one thread at a time uses it.
unsafe impl Send for Handed {}

impl Handed {
    fn take(self) -> *mut c_void {
        self.0
    }
}

fn socket(ctx: *mut c_void, socket_type: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, socket_type);
    assert!(!socket.is_null());
    helpers::set_timeouts(socket, 5000);
    helpers::set_int_opt(socket, ZMQ_LINGER, 0);
    socket
}

fn set_bytes(sock: *mut c_void, option: i32, value: &[u8]) {
    let rc = zmq_setsockopt(sock, option, value.as_ptr().cast(), value.len());
    assert_eq!(rc, 0);
}

/// The frames of the next message. None on an error.
fn receive(sock: *mut c_void) -> Option<Vec<Vec<u8>>> {
    let mut frames = Vec::new();
    loop {
        let mut buf = [0u8; 256];
        let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        frames.push(buf[..usize::try_from(size).ok()?].to_vec());

        let mut more = 0i32;
        let mut len = size_of::<i32>();
        let rc = zmq_getsockopt(sock, ZMQ_RCVMORE, (&raw mut more).cast(), &raw mut len);
        assert_eq!(rc, 0);
        if more == 0 {
            return Some(frames);
        }
    }
}

fn send(sock: *mut c_void, frames: &[&[u8]]) {
    for (index, frame) in frames.iter().enumerate() {
        let more = index + 1 < frames.len();
        let flags = if more { ZMQ_SNDMORE } else { 0 };
        let sent = zmq_send(sock, frame.as_ptr().cast(), frame.len(), flags);
        assert_eq!(usize::try_from(sent).ok(), Some(frame.len()));
    }
}

fn wait_for_input(sock: *mut c_void) {
    let mut item = ZmqPollItem {
        socket: sock,
        fd: 0,
        events: ZMQ_POLLIN,
        revents: 0,
    };
    assert_eq!(zmq_poll(&raw mut item, 1, 5000), 1);
}

/// A PULL that asks the ZAP handler, and its address.
fn server(ctx: *mut c_void) -> (*mut c_void, std::ffi::CString) {
    let pull = socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    let endpoint = helpers::bind_random_tcp(pull);
    (pull, endpoint)
}

fn client(ctx: *mut c_void, endpoint: &CStr) -> *mut c_void {
    let push = socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    push
}

/// Whether a new client gets a message through.
fn is_admitted(ctx: *mut c_void, (server, endpoint): &(*mut c_void, std::ffi::CString)) -> bool {
    let push = client(ctx, endpoint);
    let sent = zmq_send(push, b"hi".as_ptr().cast(), 2, 0) == 2;
    let received = receive(*server);
    zmq_close(push);
    sent && received == Some(vec![b"hi".to_vec()])
}

/// Admits everybody until a one-frame message comes, and answers that with the
/// number of requests.
fn run_handler(handler: *mut c_void) -> JoinHandle<()> {
    let handler = Handed(handler);
    std::thread::spawn(move || {
        let handler = handler.take();
        let mut requests = 0u8;
        while let Some(request) = receive(handler) {
            if request.len() == 1 {
                send(handler, &[&[requests]]);
                break;
            }
            requests += 1;
            // Without a name and a password if the server has none.
            assert!(matches!(request.len(), 6 | 8));
            send(
                handler,
                &[b"1.0", &request[1], b"200", b"OK", b"alice", b""],
            );
        }
        zmq_close(handler);
    })
}

/// Ends the handler over a connection of the application. Returns how many
/// requests it answered.
fn stop_handler(ctx: *mut c_void, endpoint: &CStr) -> u8 {
    let req = socket(ctx, ZMQ_REQ);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);
    send(req, &[b"STOP"]);
    let reply = receive(req).expect("the handler did not answer");
    zmq_close(req);
    reply[0][0]
}

#[test]
fn a_socket_of_the_program_can_talk_to_the_handler() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let running = run_handler(handler);

    let server = server(ctx);
    assert!(is_admitted(ctx, &server));
    assert_eq!(stop_handler(ctx, ZAP), 1);
    running.join().unwrap();

    // Nobody gets in without the handler.
    helpers::set_rcvtimeo(server.0, 200);
    assert!(!is_admitted(ctx, &server));
    zmq_close(server.0);
    zmq_ctx_term(ctx);
}

#[test]
fn the_handler_has_other_endpoints_too() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    let tcp = helpers::bind_random_tcp(handler);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    assert_eq!(helpers::last_endpoint(handler).as_c_str(), ZAP);
    assert_eq!(zmq_bind(handler, c"inproc://zap-control".as_ptr()), 0);
    let running = run_handler(handler);

    let server = server(ctx);
    assert!(is_admitted(ctx, &server));
    let req = socket(ctx, ZMQ_REQ);
    assert_eq!(zmq_connect(req, tcp.as_ptr()), 0);
    send(req, &[b"", b"1", b"", b"", b"", b"", b"", b""]);
    assert_eq!(receive(req).map(|reply| reply.len()), Some(6));
    assert_eq!(stop_handler(ctx, c"inproc://zap-control"), 2);

    running.join().unwrap();
    zmq_close(req);
    zmq_close(server.0);
    zmq_ctx_term(ctx);
}

/// They have no meaning at that endpoint. The handler must not end up open to
/// the network without them.
#[test]
fn a_handler_with_security_options_keeps_them_for_its_other_endpoints() {
    for option in [ZMQ_ZAP_DOMAIN, ZMQ_PLAIN_SERVER] {
        for network_first in [false, true] {
            let ctx = zmq_ctx_new();
            let handler = socket(ctx, ZMQ_REP);
            if option == ZMQ_ZAP_DOMAIN {
                set_bytes(handler, option, b"global");
            } else {
                helpers::set_int_opt(handler, option, 1);
            }
            let mut endpoint = network_first.then(|| helpers::bind_random_tcp(handler));
            assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0, "errno {}", zmq_errno());
            let endpoint = endpoint.get_or_insert_with(|| helpers::bind_random_tcp(handler));
            assert_eq!(zmq_bind(handler, c"inproc://other".as_ptr()), -1);
            assert_eq!(zmq_errno(), libc::EINVAL);
            let running = run_handler(handler);

            let server = server(ctx);
            assert!(is_admitted(ctx, &server));

            // This handshake asks the handler too, which is also its server.
            let visitor = socket(ctx, ZMQ_REQ);
            if option == ZMQ_PLAIN_SERVER {
                set_bytes(visitor, ZMQ_PLAIN_USERNAME, b"alice");
                set_bytes(visitor, ZMQ_PLAIN_PASSWORD, b"secret");
            }
            assert_eq!(zmq_connect(visitor, endpoint.as_ptr()), 0);
            send(visitor, &[b"STOP"]);
            assert_eq!(receive(visitor), Some(vec![vec![2]]), "option {option}");

            running.join().unwrap();
            zmq_close(visitor);
            zmq_close(server.0);
            zmq_ctx_term(ctx);
        }
    }
}

#[test]
fn a_proxy_can_spread_the_requests_over_workers() {
    let ctx = zmq_ctx_new();
    let router = socket(ctx, ZMQ_ROUTER);
    assert_eq!(zmq_bind(router, ZAP.as_ptr()), 0);
    let dealer = socket(ctx, ZMQ_DEALER);
    assert_eq!(zmq_bind(dealer, c"inproc://zap-workers".as_ptr()), 0);
    let worker = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_connect(worker, c"inproc://zap-workers".as_ptr()), 0);
    let worker = run_handler(worker);

    let sides = (Handed(router), Handed(dealer));
    let proxy = std::thread::spawn(move || {
        let (router, dealer) = (sides.0.take(), sides.1.take());
        zmq_proxy(router, dealer, std::ptr::null_mut());
        zmq_close(router);
        zmq_close(dealer);
    });

    let server = server(ctx);
    assert!(is_admitted(ctx, &server));
    assert!(is_admitted(ctx, &server));

    zmq_close(server.0);
    zmq_ctx_shutdown(ctx);
    proxy.join().unwrap();
    worker.join().unwrap();
    zmq_ctx_term(ctx);
}

/// The servers ask over connections that the application did not make.
#[test]
fn the_requests_of_servers_neither_show_in_monitors_nor_count_as_sockets() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    let monitor = c"inproc://zap-monitor".as_ptr();
    assert_eq!(zmq_socket_monitor(handler, monitor, ZMQ_EVENT_ALL), 0);
    let events = socket(ctx, ZMQ_PAIR);
    assert_eq!(zmq_connect(events, monitor), 0);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let _ = helpers::bind_random_tcp(handler);

    // Handler, monitor, server, and client.
    assert_eq!(zmq_ctx_set(ctx, ZMQ_MAX_SOCKETS, 4), 0);
    let server = server(ctx);
    let push = client(ctx, &server.1);
    let request = receive(handler).unwrap();
    assert!(zmq_socket(ctx, ZMQ_PAIR).is_null());
    assert_eq!(zmq_ctx_set(ctx, ZMQ_MAX_SOCKETS, 5), 0);
    let fifth = zmq_socket(ctx, ZMQ_PAIR);
    assert!(!fifth.is_null());
    zmq_close(fifth);

    send(handler, &[b"1.0", &request[1], b"200", b"OK", b"", b""]);
    send(push, &[b"hi"]);
    assert!(receive(server.0).is_some());
    zmq_close(handler);

    let mut seen = Vec::new();
    while seen.last() != Some(&ZMQ_EVENT_MONITOR_STOPPED) {
        let event = receive(events).expect("the monitor did not stop");
        seen.push(u16::from_le_bytes([event[0][0], event[0][1]]));
    }
    // Of the TCP endpoint.
    let expected = [
        ZMQ_EVENT_LISTENING,
        ZMQ_EVENT_CLOSED,
        ZMQ_EVENT_MONITOR_STOPPED,
    ];
    assert_eq!(seen, expected);

    for socket in [events, push, server.0] {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

/// A server notices at once that the handler closed, whether that had taken the
/// request or not. It does not wait for the end of the handshake timeout.
#[test]
fn a_handler_that_closes_ends_the_open_requests() {
    for takes_request in [true, false] {
        let ctx = zmq_ctx_new();
        let handler = socket(ctx, ZMQ_ROUTER);
        assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
        let server = server(ctx);
        let monitor = c"inproc://server-monitor".as_ptr();
        let failures = ZMQ_EVENT_HANDSHAKE_FAILED_AUTH;
        assert_eq!(zmq_socket_monitor(server.0, monitor, failures), 0);
        let events = socket(ctx, ZMQ_PAIR);
        assert_eq!(zmq_connect(events, monitor), 0);
        let push = client(ctx, &server.1);
        if takes_request {
            assert_eq!(receive(handler).map(|request| request.len()), Some(10));
        } else {
            wait_for_input(handler);
        }

        let closed = Instant::now();
        zmq_close(handler);
        let event = receive(events).expect("the server waits for the handler");
        assert_eq!(event[0][2..], 300i32.to_le_bytes());
        assert!(closed.elapsed() < Duration::from_secs(4));

        for socket in [events, push, server.0] {
            zmq_close(socket);
        }
        zmq_ctx_term(ctx);
    }
}

/// The end of the context does not wait for a handler that keeps a request.
#[test]
fn the_context_ends_while_a_request_is_open() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let server = server(ctx);
    let push = client(ctx, &server.1);
    assert!(receive(handler).is_some());

    let start = Instant::now();
    for socket in [push, server.0, handler] {
        zmq_close(socket);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
    assert!(start.elapsed() < Duration::from_secs(4));
}

#[test]
fn only_one_socket_that_can_reply_is_the_handler() {
    let ctx = zmq_ctx_new();
    let push = socket(ctx, ZMQ_PUSH);
    assert_eq!(zmq_bind(push, ZAP.as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EINVAL);

    let first = socket(ctx, ZMQ_REP);
    let second = socket(ctx, ZMQ_ROUTER);
    assert_eq!(zmq_bind(first, ZAP.as_ptr()), 0);
    assert_eq!(zmq_bind(second, ZAP.as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EADDRINUSE);
    assert_eq!(zmq_unbind(first, ZAP.as_ptr()), 0);
    assert_eq!(zmq_bind(second, ZAP.as_ptr()), 0);

    for socket in [push, first, second] {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

/// Two PUSH sockets that restart while their messages wait in a PULL, which
/// dialed them. `late`: it asks the handler only since then.
fn receives_in_order_after_restarts(late: bool) {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let running = run_handler(handler);
    let pull = socket(ctx, ZMQ_PULL);
    if !late {
        set_bytes(pull, ZMQ_ZAP_DOMAIN, b"domain");
    }

    let send_ten = |push, sender: u8, first: u8| {
        for number in first..first + 10 {
            send(push, &[&[sender, number]]);
        }
    };
    let pushes = [0, 1].map(|sender| {
        let push = socket(ctx, ZMQ_PUSH);
        let endpoint = helpers::bind_random_tcp(push);
        assert_eq!(zmq_connect(pull, endpoint.as_ptr()), 0);
        send_ten(push, sender, 0);
        (push, endpoint)
    });
    // So that the messages arrive and wait there.
    std::thread::sleep(Duration::from_millis(200));
    if late {
        set_bytes(pull, ZMQ_ZAP_DOMAIN, b"domain");
        helpers::bind_random_tcp(pull);
    }

    let restarted = [0, 1].map(|sender| {
        let (push, endpoint) = &pushes[usize::from(sender)];
        zmq_close(*push);
        let push = socket(ctx, ZMQ_PUSH);
        let deadline = Instant::now() + Duration::from_secs(5);
        while zmq_bind(push, endpoint.as_ptr()) != 0 {
            assert!(Instant::now() < deadline, "errno {}", zmq_errno());
            std::thread::sleep(Duration::from_millis(5));
        }
        send_ten(push, sender, 10);
        push
    });
    std::thread::sleep(Duration::from_millis(300));

    let mut next = [0; 2];
    for _ in 0..40 {
        let message = receive(pull).expect("a message is missing");
        let sender = usize::from(message[0][0]);
        assert_eq!(message[0][1], next[sender], "sender {sender}, late: {late}");
        next[sender] += 1;
    }

    stop_handler(ctx, ZAP);
    running.join().unwrap();
    for socket in restarted.into_iter().chain([pull]) {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn messages_stay_in_order_when_their_sender_restarts() {
    receives_in_order_after_restarts(false);
    receives_in_order_after_restarts(true);
}

/// The proxy takes over in the middle of a message.
#[test]
fn a_proxy_forwards_the_rest_of_an_authenticated_message() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let running = run_handler(handler);

    let (pull, endpoint) = server(ctx);
    let source = client(ctx, &endpoint);
    let [push, sink] = [ZMQ_PUSH, ZMQ_PULL].map(|kind| socket(ctx, kind));
    let endpoint = helpers::bind_random_tcp(push);
    assert_eq!(zmq_connect(sink, endpoint.as_ptr()), 0);
    send(source, &[b"1", b"2", b"3"]);
    send(source, &[b"next"]);
    let mut first = [0; 8];
    assert_eq!(zmq_recv(pull, first.as_mut_ptr().cast(), first.len(), 0), 1);

    let sides = (Handed(pull), Handed(push));
    let proxy = std::thread::spawn(move || {
        let (pull, push) = (sides.0.take(), sides.1.take());
        zmq_proxy(pull, push, std::ptr::null_mut());
        zmq_close(pull);
        zmq_close(push);
    });
    assert_eq!(receive(sink), Some(vec![b"2".to_vec(), b"3".to_vec()]));
    assert_eq!(receive(sink), Some(vec![b"next".to_vec()]));

    zmq_close(source);
    zmq_close(sink);
    zmq_ctx_shutdown(ctx);
    proxy.join().unwrap();
    running.join().unwrap();
    zmq_ctx_term(ctx);
}
