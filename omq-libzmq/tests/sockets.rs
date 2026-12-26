//! Sockets of one context, and short forms of the calls that tests repeat.
#![allow(dead_code)]

use std::ffi::{CString, c_void};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_disconnect, zmq_errno,
    zmq_getsockopt, zmq_recv, zmq_send, zmq_socket, zmq_socket_monitor,
};

use crate::helpers::{last_endpoint, set_int_opt, set_timeouts};

const ZMQ_SNDMORE: i32 = 2;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_LINGER: i32 = 17;

/// A context and its sockets, closed in the right order.
pub(crate) struct Sockets {
    ctx: *mut c_void,
    open: Vec<*mut c_void>,
}

impl Sockets {
    pub(crate) fn new() -> Self {
        Self {
            ctx: zmq_ctx_new(),
            open: Vec::new(),
        }
    }

    pub(crate) fn open(&mut self, socket_type: i32) -> *mut c_void {
        let sock = zmq_socket(self.ctx, socket_type);
        assert!(!sock.is_null());
        set_int_opt(sock, ZMQ_LINGER, 0);
        set_timeouts(sock, 5000);
        self.open.push(sock);
        sock
    }

    /// A socket that receives one message for each such event of `sock`.
    pub(crate) fn monitor(&mut self, sock: *mut c_void, events: i32) -> *mut c_void {
        const ZMQ_PAIR: i32 = 0;

        let endpoint = c"inproc://monitor";
        assert_eq!(zmq_socket_monitor(sock, endpoint.as_ptr(), events), 0);
        let monitor = self.open(ZMQ_PAIR);
        connect(monitor, endpoint.to_str().unwrap());
        monitor
    }

    /// Close `sock` once its messages are sent.
    pub(crate) fn close(&mut self, sock: *mut c_void) {
        self.open.retain(|open| *open != sock);
        set_int_opt(sock, ZMQ_LINGER, -1);
        assert_eq!(zmq_close(sock), 0);
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        for sock in self.open.drain(..) {
            zmq_close(sock);
        }
        zmq_ctx_term(self.ctx);
    }
}

/// Returns the endpoint to connect to.
pub(crate) fn bind(sock: *mut c_void, endpoint: &str) -> String {
    let endpoint = CString::new(endpoint).unwrap();
    assert_eq!(zmq_bind(sock, endpoint.as_ptr()), 0, "{}", zmq_errno());
    last_endpoint(sock).into_string().unwrap()
}

pub(crate) fn connect(sock: *mut c_void, endpoint: &str) {
    assert_eq!(try_connect(sock, endpoint), Ok(()));
}

/// Connect, or fail with the errno.
pub(crate) fn try_connect(sock: *mut c_void, endpoint: &str) -> Result<(), i32> {
    let endpoint = CString::new(endpoint).unwrap();
    match zmq_connect(sock, endpoint.as_ptr()) {
        0 => Ok(()),
        _ => Err(zmq_errno()),
    }
}

pub(crate) fn disconnect(sock: *mut c_void, endpoint: &str) {
    let endpoint = CString::new(endpoint).unwrap();
    assert_eq!(
        zmq_disconnect(sock, endpoint.as_ptr()),
        0,
        "{}",
        zmq_errno()
    );
}

/// Send one message.
pub(crate) fn send(sock: *mut c_void, frames: &[impl AsRef<[u8]>]) {
    for (index, frame) in frames.iter().map(AsRef::as_ref).enumerate() {
        let more = index + 1 < frames.len();
        let flags = if more { ZMQ_SNDMORE } else { 0 };
        let sent = zmq_send(sock, frame.as_ptr().cast(), frame.len(), flags);
        assert_eq!(sent, i32::try_from(frame.len()).unwrap(), "{}", zmq_errno());
    }
}

/// Receive one message, or fail with the errno.
pub(crate) fn recv(sock: *mut c_void) -> Result<Vec<String>, i32> {
    let text = |frame: &Vec<u8>| String::from_utf8_lossy(frame).into_owned();
    try_recv(sock).map(|frames| frames.iter().map(text).collect())
}

pub(crate) fn recv_bytes(sock: *mut c_void) -> Vec<Vec<u8>> {
    try_recv(sock).unwrap()
}

fn try_recv(sock: *mut c_void) -> Result<Vec<Vec<u8>>, i32> {
    let mut frames = Vec::new();
    loop {
        let mut buf = [0u8; 256];
        let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        let Ok(size) = usize::try_from(size) else {
            return Err(zmq_errno());
        };
        frames.push(buf[..size].to_vec());

        let mut more = 0i32;
        let mut len = size_of::<i32>();
        let more_ptr = (&raw mut more).cast();
        assert_eq!(zmq_getsockopt(sock, ZMQ_RCVMORE, more_ptr, &raw mut len), 0);
        if more == 0 {
            return Ok(frames);
        }
    }
}
