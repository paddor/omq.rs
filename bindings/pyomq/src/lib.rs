//! pyomq native module. The Python-facing surface is in `python/pyomq/`;
//! this module exposes the native classes that re-export it imports.

mod auth;
mod callback;
mod constants;
mod context;
mod conversions;
mod dispatch;
mod error;
mod fd;
mod frame;
mod interrupt;
mod linger;
mod notify;
mod options;
mod outbound;
mod peer_info;
mod poll;
mod poll_cancel;
mod recv;
mod runtime;
mod send;
mod slot;
mod socket;
mod socket_async;
mod topics;
mod tracker;

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use omq_proto::endpoint::Endpoint;
use omq_proto::error::Error as PError;
use pyo3::prelude::*;
#[cfg(feature = "curve")]
use pyo3::types::PyBytes;

/// Extractor that accepts either a sync `Socket` or an `AsyncSocket`,
/// yielding the shared `SocketInner`.
struct AnySocket {
    inner: Arc<socket::SocketInner>,
    asyncio: bool,
}

impl AnySocket {
    /// What wakes a wait. Without one, `poll()` only looks.
    fn build(&self) -> PyResult<()> {
        if self.asyncio && self.inner.blocking_socket_in_use().is_none() {
            self.inner.materialize()
        } else {
            self.inner.materialize_blocking()
        }
    }
}

impl<'py> FromPyObject<'_, 'py> for AnySocket {
    type Error = PyErr;

    fn extract(obj: pyo3::Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(s) = obj.cast::<socket::Socket>() {
            return Ok(Self {
                inner: s.borrow().inner.clone(),
                asyncio: false,
            });
        }
        if let Ok(s) = obj.cast::<socket_async::AsyncSocket>() {
            return Ok(Self {
                inner: s.borrow().inner.clone(),
                asyncio: true,
            });
        }
        Err(pyo3::exceptions::PyTypeError::new_err(
            "expected a Socket or AsyncSocket",
        ))
    }
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    socket::register_atfork();
    constants::register(m)?;
    error::register(py, m)?;
    m.add_class::<context::Context>()?;
    m.add_class::<context::AsyncContext>()?;
    m.add_class::<frame::Frame>()?;
    m.add_class::<socket::Monitor>()?;
    m.add_class::<socket::Socket>()?;
    m.add_class::<socket_async::AsyncSocket>()?;
    m.add_class::<socket_async::PendingSend>()?;
    m.add_class::<poll_cancel::PollCancel>()?;
    m.add_class::<tracker::ReleaseToken>()?;
    m.add_function(wrap_pyfunction!(backend_name, m)?)?;
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(wait_any, m)?)?;
    m.add_function(wrap_pyfunction!(wait_ready, m)?)?;
    m.add_function(wrap_pyfunction!(native_proxy, m)?)?;
    m.add_function(wrap_pyfunction!(callback::end_callbacks, m)?)?;
    m.add_function(wrap_pyfunction!(has_feature, m)?)?;
    m.add_function(wrap_pyfunction!(rust_thread_send_via_share_key, m)?)?;
    m.add_class::<peer_info::PeerInfo>()?;
    m.add_class::<peer_info::Identity>()?;
    m.add_class::<peer_info::PeerAuthentication>()?;
    m.add_class::<peer_info::PeerDiagnostics>()?;
    #[cfg(feature = "curve")]
    {
        m.add_function(wrap_pyfunction!(curve_keypair, m)?)?;
        m.add_function(wrap_pyfunction!(curve_public, m)?)?;
    }
    Ok(())
}

#[pyfunction]
fn rust_thread_send_via_share_key(
    py: Python<'_>,
    share_key: u128,
    endpoint: &str,
    payload: &[u8],
) -> PyResult<()> {
    let endpoint = Endpoint::from_str(endpoint).map_err(error::map_err)?;
    let payload = Bytes::copy_from_slice(payload);
    py.detach(move || {
        std::thread::spawn(move || -> omq_proto::error::Result<()> {
            let ctx = omq_tokio::Context::from_share_key(share_key)
                .ok_or(omq_proto::error::Error::Closed)?;
            let push =
                ctx.blocking_socket(omq_tokio::SocketType::Push, omq_tokio::Options::default());
            push.connect(endpoint)?;
            push.send(omq_tokio::Message::single(payload))
        })
        .join()
        .map_err(|_| omq_proto::error::Error::Protocol("rust helper thread panicked".into()))
        .and_then(std::convert::identity)
    })
    .map_err(error::map_err)
}

#[pyfunction]
#[pyo3(signature = (sockets, timeout_ms=None))]
fn wait_any(
    py: Python<'_>,
    sockets: Vec<AnySocket>,
    timeout_ms: Option<u64>,
) -> PyResult<Vec<i64>> {
    let ready = wait_ready(py, sockets, vec![], timeout_ms, None, vec![])?;
    Ok(ready.into_iter().map(|(id, _)| id).collect())
}

/// Wait until a socket in `pollin` can receive or one in `pollout` can send,
/// or until one of the `(descriptor, events)` pairs in `fds` has an event.
/// Returns `(socket id, events)` pairs with `POLLIN`/`POLLOUT` bits, and
/// `(!descriptor, events)`. `cancel` lets another thread end the wait.
#[pyfunction]
#[pyo3(signature = (pollin, pollout, timeout_ms=None, cancel=None, fds=vec![]))]
#[expect(
    clippy::too_many_arguments,
    reason = "signature of the Python function"
)]
fn wait_ready(
    py: Python<'_>,
    pollin: Vec<AnySocket>,
    pollout: Vec<AnySocket>,
    timeout_ms: Option<u64>,
    cancel: Option<&Bound<'_, poll_cancel::PollCancel>>,
    fds: Vec<(i32, i32)>,
) -> PyResult<Vec<(i64, i32)>> {
    if timeout_ms != Some(0) {
        pollin
            .iter()
            .chain(&pollout)
            .try_for_each(AnySocket::build)?;
    }
    let inner = |sockets: Vec<AnySocket>| sockets.into_iter().map(|socket| socket.inner).collect();
    let set = poll::PollSet {
        pollin: inner(pollin),
        pollout: inner(pollout),
        fds: poll::Fds::new(&fds)?,
    };
    let cancel = cancel.map(Bound::get);
    let canceled = || cancel.is_some_and(poll_cancel::PollCancel::is_canceled);
    let ready = interrupt::wait(py, timeout_ms.map(Duration::from_millis), |timeout| {
        let ready = poll::wait_ready(&set, timeout, cancel);
        if canceled() {
            Some(ready)
        } else {
            finished(ready)
        }
    })?;
    ready.unwrap_or(Ok(vec![])).map_err(error::map_err)
}

/// `None` if a wait found nothing and can go on.
fn finished<T>(ready: Result<Vec<T>, PError>) -> Option<Result<Vec<T>, PError>> {
    (!ready.as_ref().is_ok_and(Vec::is_empty)).then_some(ready)
}

#[pyfunction]
#[pyo3(signature = (frontend, backend, capture=None, control=None))]
fn native_proxy(
    py: Python<'_>,
    frontend: &Bound<'_, socket::Socket>,
    backend: &Bound<'_, socket::Socket>,
    capture: Option<&Bound<'_, socket::Socket>>,
    control: Option<&Bound<'_, socket::Socket>>,
) -> PyResult<()> {
    let fe = frontend.borrow().inner.clone();
    let be = backend.borrow().inner.clone();
    let cap = capture.map(|c| c.borrow().inner.clone());
    let ctrl = control.map(|c| c.borrow().inner.clone());
    let fe_sock = fe.ensure_blocking_socket()?;
    let be_sock = be.ensure_blocking_socket()?;
    let cap_sock = cap
        .as_ref()
        .map(|inner| inner.ensure_blocking_socket())
        .transpose()?;
    let ctrl_sock = ctrl
        .as_ref()
        .map(|inner| inner.ensure_blocking_socket())
        .transpose()?;
    let ctx = fe.ctx.clone();
    runtime::proxy_handles(py, &ctx, [fe_sock, be_sock], cap_sock, ctrl_sock)
}

#[cfg(feature = "curve")]
#[pyfunction]
fn curve_keypair(py: Python<'_>) -> PyResult<(Bound<'_, PyBytes>, Bound<'_, PyBytes>)> {
    let kp = omq_proto::CurveKeypair::generate();
    let pub_z85 = kp.public.to_z85();
    let sec_z85 = kp.secret.to_z85();
    let pub_bytes = PyBytes::new(py, pub_z85.as_bytes());
    let sec_bytes = PyBytes::new(py, sec_z85.as_bytes());
    Ok((pub_bytes, sec_bytes))
}

#[cfg(feature = "curve")]
#[pyfunction]
fn curve_public<'py>(py: Python<'py>, secret_z85: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let secret_str = std::str::from_utf8(secret_z85).map_err(|_| {
        pyo3::exceptions::PyValueError::new_err("secret key must be valid UTF-8 Z85")
    })?;
    let sk = omq_proto::CurveSecretKey::from_z85(secret_str)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let pk = sk.derive_public();
    let pub_z85 = pk.to_z85();
    Ok(PyBytes::new(py, pub_z85.as_bytes()))
}

#[pyfunction]
fn has_feature(name: &str) -> bool {
    match name {
        "ipc" | "inproc" => true,
        #[cfg(feature = "curve")]
        "curve" => true,
        #[cfg(feature = "plain")]
        "plain" => true,
        #[cfg(feature = "lz4")]
        "lz4" => true,
        #[cfg(feature = "zstd")]
        "zstd" => true,
        #[cfg(feature = "quic")]
        "quic" => true,
        #[cfg(feature = "dart")]
        "dart" => true,
        _ => false,
    }
}

#[pyfunction]
fn backend_name() -> &'static str {
    "tokio"
}

#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
