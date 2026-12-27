//! ZMQError exception class + Error → errno mapping.

use omq_proto::error::Error;
use omq_proto::proto::SocketType;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyType};

create_exception!(
    _native,
    ZMQBaseError,
    PyException,
    "Root of all ZMQ errors."
);
create_exception!(_native, ZMQError, ZMQBaseError, "ZMQ error with errno.");

// Errors that only libzmq has, with its numbers.
const EFSM: i32 = 156_384_763;
const ETERM: i32 = 156_384_765;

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
    with_errno(errno, msg)
}

/// The error of a send. pyzmq tells a wrong state from a wrong socket type.
pub fn send_err(socket_type: SocketType, e: Error) -> PyErr {
    match (socket_type, e) {
        (SocketType::Req | SocketType::Rep, Error::Protocol(m)) => with_errno(EFSM, m),
        (
            SocketType::Pull | SocketType::Sub | SocketType::Dish | SocketType::Gather,
            Error::Protocol(m),
        ) => with_errno(libc::ENOTSUP, m),
        (_, e) => map_err(e),
    }
}

pub fn cannot_recv_err() -> PyErr {
    with_errno(
        libc::ENOTSUP,
        "this socket type does not receive".to_string(),
    )
}

pub fn no_request_err() -> PyErr {
    with_errno(
        EFSM,
        "REQ socket must send a request before receiving".to_string(),
    )
}

pub fn no_reply_err() -> PyErr {
    with_errno(
        EFSM,
        "REP socket must send its reply before receiving".to_string(),
    )
}

pub fn timeout_err() -> PyErr {
    with_errno(libc::EAGAIN, "operation would block".into())
}

pub fn not_implemented(name: &str) -> PyErr {
    with_errno(
        libc::ENOSYS,
        format!("option {name} is not implemented in pyomq v0.1"),
    )
}

fn with_errno(errno: i32, msg: String) -> PyErr {
    Python::attach(|py| {
        let err = PyErr::from_type(class_of(py, errno), msg);
        let _ = err.value(py).setattr("errno", errno);
        err
    })
}

/// The subclass of `ZMQError` for `errno`, such as `Again`.
fn class_of(py: Python<'_>, errno: i32) -> Bound<'_, PyType> {
    static BY_ERRNO: PyOnceLock<Py<PyDict>> = PyOnceLock::new();
    let class = || -> PyResult<Bound<'_, PyType>> {
        let classes = BY_ERRNO.get_or_try_init(py, || -> PyResult<_> {
            let classes = py.import("pyomq.error")?.getattr("_BY_ERRNO")?;
            Ok(classes.cast_into::<PyDict>()?.unbind())
        })?;
        let class = classes.bind(py).as_any().get_item(errno)?;
        Ok(class.cast_into::<PyType>()?)
    };
    class().unwrap_or_else(|_| py.get_type::<ZMQError>())
}

pub fn register(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("ZMQBaseError", py.get_type::<ZMQBaseError>())?;
    m.add("ZMQError", py.get_type::<ZMQError>())?;
    Ok(())
}
