//! A REP answers a request before it receives the next one, as in libzmq.
//! Otherwise its reply goes to another client, and the first one waits for ever.

mod helpers;

use std::ffi::{CStr, c_long, c_void};
use std::time::Duration;

use omq_zmq::poll::ZmqPollItem;
use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_getsockopt,
    zmq_poll, zmq_recv, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_EVENTS: i32 = 15;
const ZMQ_LINGER: i32 = 17;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_POLLIN: i16 = 1;
const ZMQ_POLLOUT: i16 = 2;
const EFSM: i32 = 156_384_763;

const ZAP: &CStr = c"inproc://zeromq.zap.01";

fn socket(ctx: *mut c_void, socket_type: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, socket_type);
    assert!(!socket.is_null());
    helpers::set_timeouts(socket, 5000);
    helpers::set_int_opt(socket, ZMQ_LINGER, 0);
    socket
}

fn send(sock: *mut c_void, body: &[u8], flags: i32) {
    let sent = zmq_send(sock, body.as_ptr().cast(), body.len(), flags);
    assert_eq!(usize::try_from(sent).ok(), Some(body.len()));
}

fn receive(sock: *mut c_void, flags: i32) -> Result<Vec<u8>, i32> {
    let mut buf = [0u8; 256];
    let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), flags);
    let size = usize::try_from(size).map_err(|_| zmq_errno())?;
    Ok(buf[..size].to_vec())
}

fn poll(sock: *mut c_void, events: i16, timeout_ms: c_long) -> i16 {
    let mut item = ZmqPollItem {
        socket: sock,
        fd: 0,
        events,
        revents: 0,
    };
    assert!(zmq_poll(&raw mut item, 1, timeout_ms) >= 0);
    item.revents
}

fn events(sock: *mut c_void) -> i32 {
    let mut value = 0i32;
    let mut len = size_of::<i32>();
    let rc = zmq_getsockopt(sock, ZMQ_EVENTS, (&raw mut value).cast(), &raw mut len);
    assert_eq!(rc, 0);
    value
}

#[cfg(unix)]
fn is_readable(sock: *mut c_void) -> bool {
    events(sock) & i32::from(ZMQ_POLLIN) != 0
}

/// Connects a REQ and sends `body` as its request.
fn request(ctx: *mut c_void, endpoint: &CStr, login: bool, body: &[u8]) -> *mut c_void {
    let req = socket(ctx, ZMQ_REQ);
    if login {
        for option in [ZMQ_PLAIN_USERNAME, ZMQ_PLAIN_PASSWORD] {
            assert_eq!(zmq_setsockopt(req, option, b"x".as_ptr().cast(), 1), 0);
        }
    }
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);
    send(req, body, 0);
    req
}

fn answers_in_turn(ctx: *mut c_void, rep: *mut c_void, endpoint: &CStr, login: bool) {
    let first = request(ctx, endpoint, login, b"one");
    assert_eq!(receive(rep, 0), Ok(b"one".to_vec()));
    let second = request(ctx, endpoint, login, b"two");
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(events(rep), i32::from(ZMQ_POLLOUT));
    assert_eq!(poll(rep, ZMQ_POLLIN, 50), 0);
    assert_eq!(receive(rep, ZMQ_DONTWAIT), Err(EFSM));
    assert_eq!(receive(rep, 0), Err(EFSM));

    send(rep, b"reply to one", 0);
    assert_eq!(receive(first, 0), Ok(b"reply to one".to_vec()));
    assert_eq!(poll(rep, ZMQ_POLLIN | ZMQ_POLLOUT, 5000), ZMQ_POLLIN);
    assert_eq!(receive(rep, 0), Ok(b"two".to_vec()));
    send(rep, b"reply to two", 0);
    assert_eq!(receive(second, 0), Ok(b"reply to two".to_vec()));

    for sock in [first, second, rep] {
        zmq_close(sock);
    }
}

#[test]
fn a_rep_answers_before_it_receives_the_next_request() {
    let ctx = zmq_ctx_new();
    let rep = socket(ctx, ZMQ_REP);
    let endpoint = helpers::bind_random_tcp(rep);
    answers_in_turn(ctx, rep, &endpoint, false);

    let rep = socket(ctx, ZMQ_REP);
    let endpoint = c"inproc://turns";
    assert_eq!(zmq_bind(rep, endpoint.as_ptr()), 0);
    answers_in_turn(ctx, rep, endpoint, false);
    zmq_ctx_term(ctx);
}

#[test]
fn a_rep_with_a_zap_handler_does_too() {
    let ctx = zmq_ctx_new();
    let handler = socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(handler, ZAP.as_ptr()), 0);
    let handler_address = handler as usize;
    let handler_thread = std::thread::spawn(move || {
        let handler = handler_address as *mut c_void;
        for _ in 0..2 {
            // Version, id, domain, address, identity, mechanism, name, password.
            let request: Vec<_> = (0..8).map(|_| receive(handler, 0).unwrap()).collect();
            for frame in [b"1.0", request[1].as_slice(), b"200", b"OK", b"user"] {
                send(handler, frame, ZMQ_SNDMORE);
            }
            send(handler, b"", 0);
        }
        zmq_close(handler);
    });

    let rep = socket(ctx, ZMQ_REP);
    helpers::set_int_opt(rep, ZMQ_PLAIN_SERVER, 1);
    let endpoint = helpers::bind_random_tcp(rep);
    answers_in_turn(ctx, rep, &endpoint, true);
    handler_thread.join().unwrap();
    zmq_ctx_term(ctx);
}

/// `ZMQ_FD` stays quiet for the request that waits, and tells of it after the
/// reply, whatever sends that.
#[cfg(unix)]
#[test]
fn the_descriptor_tells_of_the_next_request_after_the_reply() {
    const ZMQ_FD: i32 = 14;
    fn fd_readable(fd: i32, timeout_ms: i32) -> bool {
        let mut item = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd.
        unsafe { libc::poll(&raw mut item, 1, timeout_ms) == 1 }
    }

    let ctx = zmq_ctx_new();
    let rep = socket(ctx, ZMQ_REP);
    let endpoint = helpers::bind_random_tcp(rep);
    let mut fd = 0i32;
    let mut len = size_of::<i32>();
    let rc = zmq_getsockopt(rep, ZMQ_FD, (&raw mut fd).cast(), &raw mut len);
    assert_eq!(rc, 0);

    let mut clients = vec![request(ctx, &endpoint, false, b"0")];
    for turn in 0..4u8 {
        while !is_readable(rep) {
            assert!(fd_readable(fd, 5000), "nothing told of request {turn}");
        }
        assert_eq!(receive(rep, 0), Ok(vec![b'0' + turn]));
        clients.push(request(ctx, &endpoint, false, &[b'1' + turn]));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!is_readable(rep));
        assert!(!fd_readable(fd, 20), "a busy loop before the reply");

        if turn % 2 == 0 {
            send(rep, b"reply", 0);
        } else {
            reply_async(rep, b"reply");
        }
        assert_eq!(
            receive(clients[usize::from(turn)], 0),
            Ok(b"reply".to_vec())
        );
    }

    for sock in clients.into_iter().chain([rep]) {
        zmq_close(sock);
    }
    zmq_ctx_term(ctx);
}

#[cfg(unix)]
fn reply_async(rep: *mut c_void, body: &[u8]) {
    let mut encoded = 1u64.to_le_bytes().to_vec();
    encoded.extend((body.len() as u64).to_le_bytes());
    encoded.extend(body);
    let task = omq_zmq::omq_socket_send_async(
        rep,
        encoded.as_ptr(),
        encoded.len(),
        None,
        std::ptr::null_mut(),
    );
    assert!(!task.is_null());
    omq_zmq::omq_async_task_free(task);
}

/// No send is possible while parts of the last message are left, so a poll
/// says so. It must not spin either.
#[test]
fn a_message_has_to_be_read_to_its_end_before_a_send() {
    let ctx = zmq_ctx_new();
    let rep = socket(ctx, ZMQ_REP);
    let endpoint = helpers::bind_random_tcp(rep);
    let req = socket(ctx, ZMQ_REQ);
    assert_eq!(zmq_connect(req, endpoint.as_ptr()), 0);

    for (from, to) in [(req, rep), (rep, req)] {
        send(from, b"a", ZMQ_SNDMORE);
        send(from, b"b", 0);
        assert_eq!(receive(to, 0), Ok(b"a".to_vec()));
        assert_eq!(events(to), i32::from(ZMQ_POLLIN));
        assert_eq!(poll(to, ZMQ_POLLOUT, 50), 0);
        for flags in [ZMQ_SNDMORE, 0] {
            assert_eq!(zmq_send(to, b"x".as_ptr().cast(), 1, flags), -1);
            assert_eq!(zmq_errno(), EFSM);
        }
        assert_eq!(receive(to, 0), Ok(b"b".to_vec()));
        assert_eq!(events(to), i32::from(ZMQ_POLLOUT));
    }

    zmq_close(req);
    zmq_close(rep);
    zmq_ctx_term(ctx);
}
