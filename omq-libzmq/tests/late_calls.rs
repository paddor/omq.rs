//! Calls on a thread without thread-local storage. `exit()` destroys it
//! before it runs the exit handlers of the application, and a thread before it
//! runs the destructors of its pthread keys. libzmq allows any call there.
#![cfg(unix)]

mod helpers;

use std::ffi::c_void;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

use omq_zmq::{
    zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_disconnect, zmq_errno, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_SUBSCRIBE: i32 = 6;

static KEY: OnceLock<libc::pthread_key_t> = OnceLock::new();
static SOCKETS: [AtomicPtr<c_void>; 3] = [const { AtomicPtr::new(std::ptr::null_mut()) }; 3];
static DONE: AtomicBool = AtomicBool::new(false);

fn set_key(value: usize) {
    // SAFETY: the test creates the key before any thread starts.
    let set = unsafe { libc::pthread_setspecific(*KEY.get().unwrap(), value as *const c_void) };
    assert_eq!(set, 0);
}

fn send(socket: *mut c_void, body: &[u8]) {
    let sent = zmq_send(socket, body.as_ptr().cast(), body.len(), 0);
    assert_eq!(sent, 4, "errno {}", zmq_errno());
}

fn receive(socket: *mut c_void, body: &[u8]) {
    let mut buffer = [0; 8];
    let size = zmq_recv(socket, buffer.as_mut_ptr().cast(), buffer.len(), 0);
    assert_eq!(size, 4, "errno {}", zmq_errno());
    assert_eq!(&buffer[..4], body);
}

fn socket(ctx: *mut c_void, kind: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, kind);
    helpers::set_timeouts(socket, 5000);
    socket
}

fn request(client: *mut c_void, server: *mut c_void) {
    send(client, b"ping");
    receive(server, b"ping");
    send(server, b"pong");
    receive(client, b"pong");
}

/// Two subscribers, so that the publisher shares one encoded message.
fn publish(ctx: *mut c_void) {
    let publisher = socket(ctx, ZMQ_PUB);
    let endpoint = helpers::bind_random_tcp(publisher);
    let subscribers = [(); 2].map(|()| socket(ctx, ZMQ_SUB));
    for subscriber in subscribers {
        let set = zmq_setsockopt(subscriber, ZMQ_SUBSCRIBE, c"".as_ptr().cast(), 0);
        assert_eq!(set, 0);
        assert_eq!(zmq_connect(subscriber, endpoint.as_ptr()), 0);
    }

    std::thread::sleep(std::time::Duration::from_millis(300));
    send(publisher, b"news");
    for subscriber in subscribers {
        receive(subscriber, b"news");
        assert_eq!(zmq_disconnect(subscriber, endpoint.as_ptr()), 0);
        assert_eq!(zmq_close(subscriber), 0);
    }
    assert_eq!(zmq_close(publisher), 0);
}

/// Runs twice: the thread-local storage of every system is gone by then.
extern "C" fn late(round: *mut c_void) {
    if round as usize == 1 {
        return set_key(2);
    }

    let [ctx, client, server] = [0, 1, 2].map(|index| SOCKETS[index].load(Ordering::Relaxed));
    request(client, server);
    publish(ctx);
    for socket in [client, server] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
    DONE.store(true, Ordering::Relaxed);
}

#[test]
fn sockets_outlive_thread_local_storage() {
    let mut key = 0;
    // SAFETY: `key` outlives the call.
    let created = unsafe { libc::pthread_key_create(&raw mut key, Some(late)) };
    assert_eq!(created, 0);
    KEY.set(key).unwrap();

    std::thread::spawn(|| {
        set_key(1);
        let ctx = zmq_ctx_new();
        let (client, server) = (socket(ctx, ZMQ_REQ), socket(ctx, ZMQ_REP));
        let endpoint = helpers::bind_random_tcp(server);
        assert_eq!(zmq_connect(client, endpoint.as_ptr()), 0);
        request(client, server);
        publish(ctx);

        for (slot, pointer) in SOCKETS.iter().zip([ctx, client, server]) {
            slot.store(pointer, Ordering::Relaxed);
        }
    })
    .join()
    .unwrap();

    assert!(DONE.load(Ordering::Relaxed));
}
