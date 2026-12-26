#![allow(dead_code)]

use std::ffi::{CStr, CString, c_void};

use omq_zmq::{zmq_bind, zmq_getsockopt, zmq_setsockopt};

const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_SNDTIMEO: i32 = 28;
const ZMQ_LAST_ENDPOINT: i32 = 32;

pub(crate) fn bind_random_tcp(sock: *mut c_void) -> CString {
    bind_random(sock, "tcp://127.0.0.1:0")
}

pub(crate) fn bind_random_lz4_tcp(sock: *mut c_void) -> CString {
    bind_random(sock, "lz4+tcp://127.0.0.1:0")
}

pub(crate) fn bind_random_zstd_tcp(sock: *mut c_void) -> CString {
    bind_random(sock, "zstd+tcp://127.0.0.1:0")
}

fn bind_random(sock: *mut c_void, endpoint: &str) -> CString {
    let bind_addr = CString::new(endpoint).unwrap();
    assert_eq!(
        zmq_bind(sock, bind_addr.as_ptr()),
        0,
        "bind {endpoint} failed, errno={}",
        omq_zmq::zmq_errno(),
    );

    last_endpoint(sock)
}

pub(crate) fn last_endpoint(sock: *mut c_void) -> CString {
    let mut buf = [0u8; 256];
    let mut len = buf.len();

    assert_eq!(
        zmq_getsockopt(
            sock,
            ZMQ_LAST_ENDPOINT,
            buf.as_mut_ptr().cast(),
            &raw mut len,
        ),
        0,
        "ZMQ_LAST_ENDPOINT failed, errno={}",
        omq_zmq::zmq_errno(),
    );

    CStr::from_bytes_until_nul(&buf[..len]).unwrap().to_owned()
}

/// Sets the `i32` socket option `opt` to `value`.
pub(crate) fn set_int_opt(sock: *mut c_void, opt: i32, value: i32) {
    assert_eq!(
        zmq_setsockopt(sock, opt, (&raw const value).cast(), size_of::<i32>()),
        0,
        "setsockopt {opt} failed, errno={}",
        omq_zmq::zmq_errno(),
    );
}

/// Reads an `i32` socket option, or the errno of the failure.
pub(crate) fn get_int_opt(sock: *mut c_void, opt: i32) -> Result<i32, i32> {
    let mut value = -1i32;
    let mut len = size_of::<i32>();
    match zmq_getsockopt(sock, opt, (&raw mut value).cast(), &raw mut len) {
        0 => Ok(value),
        _ => Err(omq_zmq::zmq_errno()),
    }
}

/// Sets a socket option that takes bytes. Fails with the errno.
pub(crate) fn set_bytes_opt(sock: *mut c_void, opt: i32, value: &[u8]) -> Result<(), i32> {
    match zmq_setsockopt(sock, opt, value.as_ptr().cast(), value.len()) {
        0 => Ok(()),
        _ => Err(omq_zmq::zmq_errno()),
    }
}

/// Sets both `ZMQ_RCVTIMEO` and `ZMQ_SNDTIMEO` to `ms`.
pub(crate) fn set_timeouts(sock: *mut c_void, ms: i32) {
    set_int_opt(sock, ZMQ_RCVTIMEO, ms);
    set_int_opt(sock, ZMQ_SNDTIMEO, ms);
}

/// Sets `ZMQ_RCVTIMEO` to `ms`.
pub(crate) fn set_rcvtimeo(sock: *mut c_void, ms: i32) {
    set_int_opt(sock, ZMQ_RCVTIMEO, ms);
}

/// Sets `ZMQ_SNDTIMEO` to `ms`.
pub(crate) fn set_sndtimeo(sock: *mut c_void, ms: i32) {
    set_int_opt(sock, ZMQ_SNDTIMEO, ms);
}

/// Install a handler for SIGUSR1 that does nothing but return.
#[cfg(unix)]
pub(crate) fn install_returning_signal_handler() {
    extern "C" fn on_signal(_signal: libc::c_int) {}
    // SAFETY: the handler does nothing, which is async-signal-safe.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = on_signal as extern "C" fn(libc::c_int) as usize;
        libc::sigemptyset(&raw mut action.sa_mask);
        assert_eq!(
            libc::sigaction(libc::SIGUSR1, &raw const action, std::ptr::null_mut()),
            0
        );
    }
}
