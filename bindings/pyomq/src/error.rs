//! ZMQError exception class + Error → errno mapping.

use omq_proto::error::Error;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

create_exception!(
    _native,
    ZMQBaseError,
    PyException,
    "Root of all ZMQ errors."
);
create_exception!(_native, ZMQError, ZMQBaseError, "ZMQ error with errno.");

// libzmq's ETERM constant. POSIX errno 156 isn't standard so libzmq
// picks a value in the range that doesn't collide on supported OSes.
pub const ETERM: i32 = 156;

// Python's Windows socket errno constants use Winsock codes, not CRT codes.
#[cfg(windows)]
const EADDRINUSE: i32 = windows::Win32::Networking::WinSock::WSAEADDRINUSE.0;
#[cfg(not(windows))]
const EADDRINUSE: i32 = libc::EADDRINUSE;

/// Map an `omq_proto::Error` to a `PyErr` carrying the right errno.
pub fn map_err(e: Error) -> PyErr {
    let (errno, msg) = match e {
        Error::Closed => (ETERM, "context terminated".to_string()),
        Error::WouldBlock => (libc::EAGAIN, "operation would block".into()),
        Error::Timeout => (libc::EAGAIN, "operation timed out".into()),
        Error::AuthenticationFailed { reason, .. } => (libc::EACCES, reason),
        Error::HandshakeFailed(m) => (libc::EPROTO, m),
        Error::HandshakeRefused(refusal) => (libc::EPROTO, refusal.to_string()),
        Error::Unroutable => (libc::EHOSTUNREACH, "host unreachable".into()),
        Error::Protocol(m) => (libc::EPROTO, m),
        Error::UnsupportedScheme(m) => (libc::EINVAL, m),
        Error::UnsupportedZmtpVersion { major, minor } => (
            libc::EPROTO,
            format!("unsupported ZMTP version {major}.{minor}"),
        ),
        Error::MessageTooLarge { size, max } => (libc::EMSGSIZE, format!("message {size} > {max}")),
        Error::InvalidEndpoint(m) => (libc::EINVAL, m),
        Error::Config(m) => (libc::EINVAL, m),
        Error::Io(io) => (
            io.raw_os_error().unwrap_or_else(|| match io.kind() {
                std::io::ErrorKind::AddrInUse => EADDRINUSE,
                std::io::ErrorKind::ResourceBusy => libc::EBUSY,
                _ => libc::EIO,
            }),
            io.to_string(),
        ),
        _ => (libc::EIO, "internal error".into()),
    };
    let py_err = ZMQError::new_err(msg);
    Python::attach(|py| {
        let inst = py_err.value(py);
        let _ = inst.setattr("errno", errno);
    });
    py_err
}

pub fn timeout_err() -> PyErr {
    let e = ZMQError::new_err("operation would block");
    Python::attach(|py| {
        let inst = e.value(py);
        let _ = inst.setattr("errno", libc::EAGAIN);
    });
    e
}

pub fn not_implemented(name: &str) -> PyErr {
    let e = ZMQError::new_err(format!("option {name} is not implemented in pyomq v0.1"));
    Python::attach(|py| {
        let inst = e.value(py);
        let _ = inst.setattr("errno", libc::ENOSYS);
    });
    e
}

pub fn register(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("ZMQBaseError", py.get_type::<ZMQBaseError>())?;
    m.add("ZMQError", py.get_type::<ZMQError>())?;
    Ok(())
}
