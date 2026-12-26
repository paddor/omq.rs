//! pyomq native module. The Python-facing surface is in `python/pyomq/`;
//! this module exposes the native classes that re-export it imports.

mod auth;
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
struct AnySocket(Arc<socket::SocketInner>);

impl<'py> FromPyObject<'py, 'py> for AnySocket {
    type Error = PyErr;

    fn extract(obj: pyo3::Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(s) = obj.cast::<socket::Socket>() {
            return Ok(Self(s.borrow().inner.clone()));
        }
        if let Ok(s) = obj.cast::<socket_async::AsyncSocket>() {
            return Ok(Self(s.borrow().inner.clone()));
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
    sockets: &Bound<'_, pyo3::types::PySequence>,
    timeout_ms: Option<u64>,
) -> PyResult<Vec<u64>> {
    let mut entries = Vec::with_capacity(sockets.len()?);
    for item in sockets.try_iter()? {
        let s = item?.extract::<AnySocket>()?;
        let id = s.0.ensure_id()?;
        entries.push((id, s.0.clone()));
    }
    let ready = interrupt::wait(py, timeout_ms.map(Duration::from_millis), |timeout| {
        finished(poll::wait_any(&entries, timeout))
    })?;
    ready.unwrap_or(Ok(vec![])).map_err(error::map_err)
}

/// Wait until a socket in `pollin` can receive or one in `pollout` can send.
/// Returns `(socket id, events)` pairs with `POLLIN`/`POLLOUT` bits. `cancel`
/// lets another thread end the wait.
#[pyfunction]
#[pyo3(signature = (pollin, pollout, timeout_ms=None, cancel=None))]
fn wait_ready(
    py: Python<'_>,
    pollin: &Bound<'_, pyo3::types::PySequence>,
    pollout: &Bound<'_, pyo3::types::PySequence>,
    timeout_ms: Option<u64>,
    cancel: Option<&Bound<'_, poll_cancel::PollCancel>>,
) -> PyResult<Vec<(u64, i32)>> {
    let entries = |sockets: &Bound<'_, pyo3::types::PySequence>| -> PyResult<Vec<_>> {
        let mut entries = Vec::with_capacity(sockets.len()?);
        for item in sockets.try_iter()? {
            let s = item?.extract::<AnySocket>()?;
            let id = s.0.ensure_id()?;
            entries.push((id, s.0.clone()));
        }
        Ok(entries)
    };
    let (pollin, pollout) = (entries(pollin)?, entries(pollout)?);
    let cancel = cancel.map(Bound::get);
    let canceled = || cancel.is_some_and(poll_cancel::PollCancel::is_canceled);
    let ready = interrupt::wait(py, timeout_ms.map(Duration::from_millis), |timeout| {
        let ready = poll::wait_ready(&pollin, &pollout, timeout, cancel);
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
    fe.ensure_blocking_id()?;
    be.ensure_blocking_id()?;
    let cap = match capture {
        Some(c) => {
            let inner = c.borrow().inner.clone();
            inner.ensure_blocking_id()?;
            Some(inner)
        }
        None => None,
    };
    let ctrl = match control {
        Some(c) => {
            let inner = c.borrow().inner.clone();
            inner.ensure_blocking_id()?;
            Some(inner)
        }
        None => None,
    };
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
