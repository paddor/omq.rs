//! Thread-local errno and error code definitions.

use std::cell::Cell;
use std::ffi::c_int;

thread_local! {
    static ERRNO: Cell<c_int> = const { Cell::new(0) };
}

pub(crate) fn set_errno(e: c_int) {
    ERRNO.with(|c| c.set(e));
    set_c_errno(e);
}

/// Store `e` in the C `errno` too. C callers test `errno` itself after a
/// failed call, as libzmq documents. `zmq_errno` keeps its own copy, which
/// later library calls on this thread cannot overwrite.
#[cfg(target_os = "linux")]
fn set_c_errno(e: c_int) {
    // SAFETY: `__errno_location` returns this thread's errno slot, which is
    // valid for the thread's lifetime.
    unsafe { *libc::__errno_location() = e };
}

#[cfg(target_os = "android")]
fn set_c_errno(e: c_int) {
    // SAFETY: `__errno` returns this thread's errno slot, which is valid
    // for the thread's lifetime.
    unsafe { *libc::__errno() = e };
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
fn set_c_errno(e: c_int) {
    // SAFETY: `__error` returns this thread's errno slot, which is valid
    // for the thread's lifetime.
    unsafe { *libc::__error() = e };
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd"
)))]
const fn set_c_errno(_: c_int) {}

pub(crate) fn fail(e: c_int) -> c_int {
    set_errno(e);
    -1
}

/// Unwrap a `Result<T, errno>`, or set errno and return -1 from the
/// enclosing C entry point.
macro_rules! c_try {
    ($result:expr) => {
        match $result {
            Ok(value) => value,
            Err(errno) => return $crate::error::fail(errno),
        }
    };
}

pub(crate) use c_try;

/// Codes that POSIX defines keep their system value, as in libzmq:
/// `zmq.h` defines a HAUSNUMERO fallback only where `<errno.h>` lacks one.
#[cfg(unix)]
mod posix {
    use std::ffi::c_int;

    pub(crate) const ENOTSUP: c_int = libc::ENOTSUP;
    pub(crate) const EPROTONOSUPPORT: c_int = libc::EPROTONOSUPPORT;
    pub(crate) const ENOBUFS: c_int = libc::ENOBUFS;
    pub(crate) const ENETDOWN: c_int = libc::ENETDOWN;
    pub(crate) const EADDRINUSE: c_int = libc::EADDRINUSE;
    pub(crate) const EADDRNOTAVAIL: c_int = libc::EADDRNOTAVAIL;
    pub(crate) const ECONNREFUSED: c_int = libc::ECONNREFUSED;
    pub(crate) const EINPROGRESS: c_int = libc::EINPROGRESS;
    pub(crate) const ENOTSOCK: c_int = libc::ENOTSOCK;
    pub(crate) const EMSGSIZE: c_int = libc::EMSGSIZE;
}

/// HAUSNUMERO fallbacks (base 156384712).
#[cfg(not(unix))]
mod posix {
    use std::ffi::c_int;

    pub(crate) const ENOTSUP: c_int = 156_384_713;
    pub(crate) const EPROTONOSUPPORT: c_int = 156_384_714;
    pub(crate) const ENOBUFS: c_int = 156_384_715;
    pub(crate) const ENETDOWN: c_int = 156_384_716;
    pub(crate) const EADDRINUSE: c_int = 156_384_717;
    pub(crate) const EADDRNOTAVAIL: c_int = 156_384_718;
    pub(crate) const ECONNREFUSED: c_int = 156_384_719;
    pub(crate) const EINPROGRESS: c_int = 156_384_720;
    pub(crate) const ENOTSOCK: c_int = 156_384_721;
    pub(crate) const EMSGSIZE: c_int = 156_384_722;
}

pub(crate) use posix::{
    EADDRINUSE, EADDRNOTAVAIL, ECONNREFUSED, EINPROGRESS, EMSGSIZE, ENETDOWN, ENOBUFS, ENOTSOCK,
    ENOTSUP, EPROTONOSUPPORT,
};

// ZMQ-specific error codes (HAUSNUMERO = 156384712).
pub(crate) const ETERM: c_int = 156_384_765;
pub(crate) const EFSM: c_int = 156_384_763;
pub(crate) const ENOCOMPATPROTO: c_int = 156_384_764;

/// Return the calling thread's last compatibility API error number.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_errno() -> c_int {
    ERRNO.with(std::cell::Cell::get)
}

/// Return a borrowed null-terminated description of an error number.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_strerror(errnum: c_int) -> *const libc::c_char {
    match errnum {
        ETERM => c"Context was terminated".as_ptr(),
        ENOTSUP => c"Operation not supported".as_ptr(),
        EFSM => c"Operation cannot be accomplished in current state".as_ptr(),
        ENOCOMPATPROTO => c"The protocol is not compatible with the socket type".as_ptr(),
        ENOTSOCK => c"Not a socket".as_ptr(),
        EMSGSIZE => c"Message too large".as_ptr(),
        EADDRINUSE => c"Address already in use".as_ptr(),
        EADDRNOTAVAIL => c"Address not available".as_ptr(),
        ECONNREFUSED => c"Connection refused".as_ptr(),
        EINPROGRESS => c"Operation in progress".as_ptr(),
        ENOBUFS => c"No buffer space available".as_ptr(),
        ENETDOWN => c"Network is down".as_ptr(),
        EPROTONOSUPPORT => c"Protocol not supported".as_ptr(),
        // SAFETY: libc::strerror is safe for any c_int; returns a static string.
        _ => unsafe { libc::strerror(errnum) },
    }
}

pub(crate) fn map_io_err(e: &std::io::Error) -> c_int {
    if let Some(raw) = e.raw_os_error() {
        return raw;
    }

    match e.kind() {
        std::io::ErrorKind::AddrInUse => EADDRINUSE,
        std::io::ErrorKind::ConnectionRefused => ECONNREFUSED,
        std::io::ErrorKind::TimedOut => libc::ETIMEDOUT,
        std::io::ErrorKind::WouldBlock => libc::EAGAIN,
        _ => libc::EIO,
    }
}

pub(crate) fn map_omq_err(e: &omq_tokio::error::Error) -> c_int {
    use omq_tokio::error::Error;
    match e {
        Error::WouldBlock | Error::Timeout => libc::EAGAIN,
        Error::Closed => ETERM,
        Error::InvalidEndpoint(_) | Error::Config(_) => libc::EINVAL,
        Error::UnsupportedScheme(_)
        | Error::HandshakeFailed(_)
        | Error::HandshakeRefused(_)
        | Error::Protocol(_) => EPROTONOSUPPORT,
        Error::AuthenticationFailed { .. } => libc::EACCES,
        Error::Unroutable => libc::EHOSTUNREACH,
        Error::MessageTooLarge { .. } => EMSGSIZE,
        Error::Io(io_e) => map_io_err(io_e),
        _ => libc::EIO,
    }
}
