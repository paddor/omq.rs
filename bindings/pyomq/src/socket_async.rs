//! Async (`asyncio`) Socket wrapper.
//!
//! The Python-side `pyomq.asyncio.Socket` drives send/recv through
//! direct methods that never leave the calling thread:
//!
//! - **Send**: native try_send when eligible, with a bounded eager fallback
//!   and an in-flight FIFO barrier. Full fallback retains converted values.
//! - **Recv**: fairly drain direct and fallback receive rings, then admit
//!   REQ/REP at application receive. Unix readiness uses an fd; Windows
//!   dispatches Python hooks from notification tasks outside producer locks.
//!
//! Control-plane ops (bind, connect, subscribe, ...) use the sync
//! dispatch helpers (block on a tokio oneshot).

use std::sync::Arc;
use std::sync::Mutex;

use bytes::Bytes;
use omq_proto::error::Error as PError;
use omq_proto::proto::Command;

use crate::error::timeout_err;
use crate::outbound::{self, Outbound, SendArgs};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyType};

use crate::conversions;
use crate::dispatch;
use crate::error::{map_err, send_err};
use crate::frame::Frame;
use crate::runtime::ContextInner;
use crate::socket::{SocketInner, split_dish_message};

#[pyclass(module = "pyomq._native")]
pub struct AsyncSocket {
    pub(crate) inner: Arc<SocketInner>,
}

/// Allocated only after queue backpressure. Owns the fully converted message.
pub(crate) type PendingMessage = Mutex<Option<omq_tokio::Message>>;

#[pyclass(module = "pyomq._native")]
pub(crate) struct PendingSend {
    inner: Arc<SocketInner>,
    message: Arc<PendingMessage>,
    tracker: Option<Py<PyAny>>,
}

#[pymethods]
impl PendingSend {
    fn retry(&mut self) -> PyResult<Option<Py<PyAny>>> {
        self.inner.materialize()?;
        let (socket, queue) = {
            let guard = self.inner.materialized.read();
            let state = guard.as_ref().ok_or_else(|| map_err(PError::Closed))?;
            (state.socket.clone(), state.send_queue.clone())
        };
        let message =
            self.message.lock().unwrap().take().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("send already completed")
            })?;
        match queue.try_send(&socket, message) {
            Ok(()) => Ok(self.tracker.take()),
            Err(omq_tokio::TrySendError::Full(message)) => {
                *self.message.lock().unwrap() = Some(message);
                Err(timeout_err())
            }
            Err(omq_tokio::TrySendError::Closed) => Err(map_err(PError::Closed)),
            Err(omq_tokio::TrySendError::Error(error)) => {
                Err(send_err(self.inner.socket_type, error))
            }
        }
    }

    /// Drop the message. `restage` keeps the frames before the final one for
    /// a caller that retries that frame.
    #[pyo3(signature = (restage = false))]
    fn cancel(&mut self, restage: bool) {
        let message = self.message.lock().unwrap().take();
        self.tracker.take();
        if let Some(message) = message.as_ref().filter(|_| restage) {
            self.inner.restage(message);
        }
        // Releasing a Python exporter can close the socket and revisit this
        // pending entry, so the message lock must already be released.
        drop(message);
    }
}

fn submit(
    py: Python<'_>,
    inner: &Arc<SocketInner>,
    message: omq_proto::Message,
    tracker: Option<Py<PyAny>>,
) -> PyResult<Option<Py<PyAny>>> {
    inner.materialize()?;
    if matches!(
        inner.socket_type,
        omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
    ) && !inner.rxbuf.lock().unwrap().is_empty()
    {
        let error = PError::Protocol("receive remaining multipart frames before sending".into());
        return Err(send_err(inner.socket_type, error));
    }
    let (socket, queue) = {
        let guard = inner.materialized.read();
        let state = guard.as_ref().ok_or_else(|| map_err(PError::Closed))?;
        (state.socket.clone(), state.send_queue.clone())
    };
    match queue.try_send(&socket, message) {
        Ok(()) => Ok(tracker),
        Err(omq_tokio::TrySendError::Full(message)) => {
            let message = Arc::new(Mutex::new(Some(message)));
            let mut pending_sends = inner.pending_sends.lock().unwrap();
            if pending_sends.len() == pending_sends.capacity() {
                pending_sends.retain(|pending| pending.strong_count() != 0);
                // Leave room for another live set. Sweeping on every insert,
                // or reclaiming only one slot at a time, makes bursts quadratic.
                let live = pending_sends.len();
                pending_sends.reserve(live);
            }
            pending_sends.push(Arc::downgrade(&message));
            drop(pending_sends);
            let pending = Py::new(
                py,
                PendingSend {
                    inner: inner.clone(),
                    message,
                    tracker,
                },
            )?;
            let error = timeout_err();
            error.value(py).setattr("_pending_send", pending)?;
            Err(error)
        }
        Err(omq_tokio::TrySendError::Closed) => Err(map_err(PError::Closed)),
        Err(omq_tokio::TrySendError::Error(error)) => Err(send_err(inner.socket_type, error)),
    }
}

impl AsyncSocket {
    pub(crate) fn new(ctx: Arc<ContextInner>, socket_type: omq_tokio::SocketType) -> Self {
        Self {
            inner: SocketInner::new(ctx, socket_type),
        }
    }

    pub fn socket_type(&self) -> omq_tokio::SocketType {
        self.inner.socket_type
    }
}

impl AsyncSocket {
    /// Queue a built message, if complete, and return its tracker.
    fn submit_outbound(
        &self,
        py: Python<'_>,
        (message, tracker): Outbound,
    ) -> PyResult<Option<Py<PyAny>>> {
        match message {
            Some(message) => submit(py, &self.inner, message, tracker),
            None => Ok(tracker),
        }
    }
}

#[pymethods]
impl AsyncSocket {
    fn socket_id(&self) -> u64 {
        self.inner.id
    }

    fn bind(&self, py: Python<'_>, endpoint: &str) -> PyResult<String> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        dispatch::sync_string(&self.inner, py, |s| async move {
            s.bind(ep).await.map(|bound| bound.to_string())
        })
    }

    fn connect(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        let dialed = ep.clone();
        dispatch::sync_unit(&self.inner, py, |s| async move { s.connect(ep).await })?;
        self.inner.dialed.lock().unwrap().push(dialed);
        Ok(())
    }

    fn unbind(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        dispatch::sync_unit(&self.inner, py, |s| async move { s.unbind(ep).await })
    }

    fn disconnect(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        let left = ep.clone();
        dispatch::sync_unit(&self.inner, py, |s| async move { s.disconnect(ep).await })?;
        self.inner.dialed.lock().unwrap().retain(|to| *to != left);
        Ok(())
    }

    // ── Send (sync push into yring) ─────────────────────────────────

    /// Blocking sends only: give `Again` at the first `SNDMORE` frame.
    fn _admit_first_frame(&self, py: Python<'_>, flags: i32) -> PyResult<()> {
        self.inner
            .admit_first_frame(py, flags, SocketInner::materialize)
    }

    #[pyo3(signature = (payload, flags = 0, copy = true, track = false))]
    fn send(
        &self,
        payload: &Bound<'_, PyAny>,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::frame(&self.inner, payload, args)?;
        self.submit_outbound(payload.py(), message)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (payload, group, flags = 0, copy = true, track = false))]
    fn _send_with_group(
        &self,
        payload: &Bound<'_, PyAny>,
        group: String,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::group_frame(&self.inner, payload, group, args)?;
        self.submit_outbound(payload.py(), message)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (payload, routing_id, flags = 0, copy = true, track = false))]
    fn _send_with_routing(
        &self,
        payload: &Bound<'_, PyAny>,
        routing_id: u32,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::routed_frame(&self.inner, payload, routing_id, args)?;
        self.submit_outbound(payload.py(), message)
    }

    #[pyo3(signature = (parts, flags = 0, copy = true, track = false))]
    fn send_multipart(
        &self,
        parts: &Bound<'_, PyAny>,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::multipart(&self.inner, parts, args)?;
        self.submit_outbound(parts.py(), message)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (parts, group, flags = 0, copy = true, track = false))]
    fn _send_multipart_with_group(
        &self,
        parts: &Bound<'_, PyAny>,
        group: String,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::group_multipart(&self.inner, parts, group, args)?;
        self.submit_outbound(parts.py(), message)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (parts, routing_id, flags = 0, copy = true, track = false))]
    fn _send_multipart_with_routing(
        &self,
        parts: &Bound<'_, PyAny>,
        routing_id: u32,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let args = SendArgs { flags, copy, track };
        let message = outbound::routed_multipart(parts, routing_id, args)?;
        self.submit_outbound(parts.py(), message)
    }

    // ── Recv (try-poll + readiness fd for async notification) ────────

    #[pyo3(name = "_try_recv")]
    fn try_recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let dish = matches!(self.inner.socket_type, omq_tokio::SocketType::Dish);
        if let Some(head) = self.inner.pop_rxbuf_head() {
            return Ok(PyBytes::new(py, head.as_slice()).into_any());
        }
        if let Some(msg) = self.inner.try_external_recv()? {
            if dish {
                let (_, body) = split_dish_message(msg)?;
                return Ok(PyBytes::new(py, body.as_slice()).into_any());
            }
            let (head, _) = self.inner.split_head(msg);
            Ok(PyBytes::new(py, head.as_slice()).into_any())
        } else {
            Ok(py.None().bind(py).clone())
        }
    }

    #[pyo3(name = "_try_recv_frame")]
    fn try_recv_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let dish = matches!(self.inner.socket_type, omq_tokio::SocketType::Dish);
        if let Some((head, more)) = self.inner.pop_rxbuf_head_with_more() {
            return Ok(Bound::new(py, Frame::from_payload_more(head, more))?.into_any());
        }
        if let Some(msg) = self.inner.try_external_recv()? {
            if dish {
                let (group, body) = split_dish_message(msg)?;
                return Ok(Bound::new(
                    py,
                    Frame::from_payload_more_routing_group(body, false, 0, group),
                )?
                .into_any());
            }
            let routing_id = msg.routing_id().unwrap_or(0);
            let (head, more) = self.inner.split_head(msg);
            Ok(
                Bound::new(py, Frame::from_payload_more_routing(head, more, routing_id))?
                    .into_any(),
            )
        } else {
            Ok(py.None().bind(py).clone())
        }
    }

    #[pyo3(name = "_try_recv_from", signature = (copy = true))]
    fn try_recv_from<'py>(
        &self,
        py: Python<'py>,
        copy: bool,
    ) -> PyResult<Option<(crate::peer_info::Identity, Bound<'py, PyList>)>> {
        self.inner.check_recv_from()?;
        self.inner
            .try_external_recv()?
            .map(|msg| crate::peer_info::received_from(py, msg, copy))
            .transpose()
    }

    #[pyo3(name = "_try_recv_multipart")]
    fn try_recv_multipart<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let dish = matches!(self.inner.socket_type, omq_tokio::SocketType::Dish);
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return Ok(
                PyList::new(py, leftover.iter().map(|b| PyBytes::new(py, b.as_slice())))?
                    .into_any(),
            );
        }
        if let Some(msg) = self.inner.try_external_recv()? {
            if dish {
                let (_, body) = split_dish_message(msg)?;
                return Ok(PyList::new(py, [PyBytes::new(py, body.as_slice())])?.into_any());
            }
            Ok(conversions::parts_to_pylist(py, msg)?.into_any())
        } else {
            Ok(py.None().bind(py).clone())
        }
    }

    #[pyo3(name = "_try_recv_multipart_frames")]
    fn try_recv_multipart_frames<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let dish = matches!(self.inner.socket_type, omq_tokio::SocketType::Dish);
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return Ok(conversions::frames_to_pylist(py, leftover)?.into_any());
        }
        if let Some(msg) = self.inner.try_external_recv()? {
            if dish {
                let (group, body) = split_dish_message(msg)?;
                let frame = Bound::new(
                    py,
                    Frame::from_payload_more_routing_group(body, false, 0, group),
                )?;
                return Ok(PyList::new(py, [frame])?.into_any());
            }
            Ok(conversions::message_to_frame_list(py, msg)?.into_any())
        } else {
            Ok(py.None().bind(py).clone())
        }
    }

    #[cfg(unix)]
    #[pyo3(name = "_recv_fd")]
    fn recv_fd(&self) -> PyResult<i32> {
        self.inner.materialize()?;
        let materialized_guard = self.inner.materialized.read();
        let materialized = materialized_guard
            .as_ref()
            .ok_or_else(|| crate::error::map_err(PError::Closed))?;
        let recv_ready = materialized.recv_ready.clone();
        let owned_fd = recv_ready
            .dup_fd()
            .map_err(|e| crate::error::map_err(PError::Io(e)))?;
        recv_ready.park_begin();
        use std::os::fd::IntoRawFd;
        Ok(owned_fd.into_raw_fd())
    }

    #[cfg(not(unix))]
    #[pyo3(name = "_recv_fd")]
    fn recv_fd(&self) -> PyResult<i32> {
        Err(crate::error::map_err(omq_proto::error::Error::Protocol(
            "_recv_fd() is only available on Unix platforms".to_string(),
        )))
    }

    /// Whether another receive would not wait: there is a message, or the
    /// socket is closed.
    #[pyo3(name = "_recv_left")]
    fn recv_left(&self) -> bool {
        self.inner.is_closed() || crate::poll::recv_ready(&self.inner)
    }

    #[cfg(unix)]
    #[pyo3(name = "_send_fd")]
    fn send_fd(&self) -> PyResult<i32> {
        self.inner.materialize()?;
        let materialized_guard = self.inner.materialized.read();
        let materialized = materialized_guard
            .as_ref()
            .ok_or_else(|| crate::error::map_err(PError::Closed))?;
        let send_ready = materialized.send_ready.clone();
        let owned_fd = send_ready
            .dup_fd()
            .map_err(|e| crate::error::map_err(PError::Io(e)))?;
        send_ready.park_begin();
        use std::os::fd::IntoRawFd;
        Ok(owned_fd.into_raw_fd())
    }

    #[cfg(not(unix))]
    #[pyo3(name = "_send_fd")]
    fn send_fd(&self) -> PyResult<i32> {
        Err(crate::error::map_err(omq_proto::error::Error::Protocol(
            "_send_fd() is only available on Unix platforms".to_string(),
        )))
    }

    #[cfg(windows)]
    #[pyo3(name = "_set_wakeup_hooks")]
    #[pyo3(signature = (recv_async = None, recv_event = None, send_async = None, send_event = None))]
    fn set_wakeup_hooks(
        &self,
        recv_async: Option<&Bound<'_, PyAny>>,
        recv_event: Option<&Bound<'_, PyAny>>,
        send_async: Option<&Bound<'_, PyAny>>,
        send_event: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        self.inner.materialize()?;
        self.inner.set_wakeup_hooks(
            recv_async.map(|cb| cb.clone().unbind()),
            recv_event.map(|event| event.clone().unbind()),
            send_async.map(|cb| cb.clone().unbind()),
            send_event.map(|event| event.clone().unbind()),
        );
        Ok(())
    }

    #[cfg(windows)]
    #[pyo3(name = "_set_wakeup_modes")]
    #[pyo3(signature = (recv_mode = None, send_mode = None))]
    fn set_wakeup_modes(&self, recv_mode: Option<u32>, send_mode: Option<u32>) -> PyResult<()> {
        self.inner.materialize()?;
        self.inner.set_wakeup_modes(recv_mode, send_mode);
        Ok(())
    }

    #[cfg(windows)]
    #[pyo3(name = "_clear_wakeup_modes")]
    #[pyo3(signature = (recv_mode = None, send_mode = None))]
    fn clear_wakeup_modes(&self, recv_mode: Option<u32>, send_mode: Option<u32>) -> PyResult<()> {
        self.inner.clear_wakeup_modes(recv_mode, send_mode);
        Ok(())
    }

    #[cfg(windows)]
    #[pyo3(name = "_mark_recv_drain_complete")]
    fn mark_recv_drain_complete(&self) -> PyResult<()> {
        self.inner.mark_recv_wakeup_drain_complete();
        Ok(())
    }

    #[cfg(windows)]
    #[pyo3(name = "_mark_send_drain_complete")]
    fn mark_send_drain_complete(&self) -> PyResult<()> {
        self.inner.mark_send_wakeup_drain_complete();
        Ok(())
    }

    // ── Subscriptions / groups (sync) ───────────────────────────────

    fn subscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let prefix = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        self.inner.change_topics(py, Command::Subscribe(prefix))
    }

    fn unsubscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let prefix = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        self.inner.change_topics(py, Command::Cancel(prefix))
    }

    fn join(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let group = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        self.inner.change_topics(py, Command::Join(group))
    }

    fn leave(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let group = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        self.inner.change_topics(py, Command::Leave(group))
    }

    // ── Introspection (sync) ────────────────────────────────────────

    fn connections<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let sock = self.inner.ensure_socket()?;
        let ctx = self.inner.ctx.clone();
        let statuses: Vec<omq_tokio::ConnectionStatus> = py
            .detach(|| ctx.with_socket(&sock, |s| async move { s.connections().await }))
            .unwrap_or_default();
        // Temporary allocation to be able to propagate errors
        let temp = statuses
            .iter()
            .map(|cs| crate::socket::connection_status_to_dict(py, cs))
            .collect::<PyResult<Vec<Bound<'py, PyDict>>>>()?;
        PyList::new(py, temp)
    }

    fn connection_info<'py>(
        &self,
        py: Python<'py>,
        connection_id: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sock = self.inner.ensure_socket()?;
        let ctx = self.inner.ctx.clone();
        let status: Option<omq_tokio::ConnectionStatus> = py
            .detach(|| {
                ctx.with_socket(&sock, move |s| async move {
                    s.connection_info(connection_id).await
                })
            })
            .ok()
            .flatten();
        match status {
            Some(cs) => crate::socket::connection_status_to_dict(py, &cs).map(|d| d.into_any()),
            None => Ok(py.None().bind(py).clone()),
        }
    }

    fn monitor(&self, py: Python<'_>) -> PyResult<crate::socket::Monitor> {
        let sock = self.inner.ensure_socket()?;
        let ctx = self.inner.ctx.clone();
        let stream = py
            .detach(|| ctx.with_socket(&sock, |s| async move { Ok(s.monitor()) }))
            .map_err(map_err)?;
        crate::socket::Monitor::from_stream(&self.inner.ctx, stream)
    }

    // ── Options ─────────────────────────────────────────────────────

    fn setsockopt(&self, py: Python<'_>, option: i32, value: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::options::setsockopt(self.inner.as_ref(), py, option, value)
    }

    fn getsockopt<'py>(&self, py: Python<'py>, option: i32) -> PyResult<Bound<'py, PyAny>> {
        crate::options::getsockopt(self.inner.as_ref(), py, option)
    }

    #[cfg(feature = "curve")]
    fn set_curve_auth(&self, auth: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::auth::set_curve_auth_impl(&self.inner, auth)
    }

    /// Admit only these remote IP addresses on later TCP, QUIC, DART, and
    /// UDP binds. `None` admits every peer; an empty iterable admits none.
    fn set_ip_allowlist(
        &self,
        py: Python<'_>,
        addresses: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let allowlist = crate::options::parse_ip_allowlist(addresses)?;
        self.inner.set_ip_allowlist(py, allowlist)
    }

    #[cfg(feature = "plain")]
    /// Configure PLAIN server admission before first socket use.
    ///
    /// Pass an iterable of exact `(username, password)` pairs or a callable
    /// receiving `PeerInfo`. An empty iterable rejects every client. PLAIN
    /// authenticates clients but does not encrypt traffic.
    fn set_plain_auth(&self, auth: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::auth::set_plain_auth_impl(&self.inner, auth)
    }

    /// Private hook for `pyomq.auth`: a context authenticator called as
    /// `callback(mechanism, domain, peer)` before first socket use.
    fn _set_zap_auth(&self, callback: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::auth::set_zap_auth_impl(&self.inner, callback)
    }

    // ── Lifecycle ───────────────────────────────────────────────────

    #[pyo3(signature = (linger=None))]
    fn close(&self, py: Python<'_>, linger: Option<i64>) -> PyResult<()> {
        let linger = self.inner.close_linger(linger);
        let m = self.inner.take_materialized();
        let Some(m) = m else {
            return Ok(());
        };
        let ctx = self.inner.ctx.clone();
        let dials = self.inner.dials();
        py.detach(|| ctx.destroy_socket(m, dials, linger));
        Ok(())
    }

    fn __enter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    #[pyo3(signature = (exc_type=None, exc_val=None, exc_tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<Bound<'_, PyType>>,
        exc_val: Option<Bound<'_, PyAny>>,
        exc_tb: Option<Bound<'_, PyAny>>,
    ) -> bool {
        let (_, _, _) = (exc_type, exc_val, exc_tb);
        let _ = self.close(py, None);
        false
    }

    fn __aenter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    #[pyo3(signature = (exc_type=None, exc_val=None, exc_tb=None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<Bound<'_, PyType>>,
        exc_val: Option<Bound<'_, PyAny>>,
        exc_tb: Option<Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let (_, _, _) = (exc_type, exc_val, exc_tb);
        self.close(py, None)
    }
}
