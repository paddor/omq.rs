//! Sync `Socket` Python class and the shared inner state used by both
//! the sync and async wrappers.
//!
//! The synchronous wrapper uses `omq_tokio::blocking::Socket` directly.
//! The asyncio wrapper retains its yring relay and readiness adapter.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use omq_proto::TrySendError;
use omq_proto::error::Error as PError;
use omq_tokio::MonitorEvent;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyType};
use tokio::task::JoinHandle;

use crate::conversions;
use crate::dispatch;
use crate::error::{map_err, timeout_err};
use crate::frame::Frame;
use crate::notify::ReadinessSignal;
use crate::options;
use crate::runtime::ContextInner;

/// Per-socket scratchpad for SNDMORE-style multipart construction.
#[derive(Default)]
pub(crate) struct SendBuffer {
    pub parts: Vec<Bytes>,
}

use std::sync::atomic::AtomicU32;

static FORK_GEN: AtomicU32 = AtomicU32::new(0);
#[cfg(unix)]
static ATFORK_REGISTERED: std::sync::Once = std::sync::Once::new();

pub(crate) fn split_dish_message(msg: omq_tokio::Message) -> PyResult<(String, Bytes)> {
    let mut parts = msg.iter();
    let group = parts
        .next()
        .ok_or_else(|| PyValueError::new_err("DISH received a message without a group"))?;
    let body = parts
        .next()
        .ok_or_else(|| PyValueError::new_err("DISH received a message without a body"))?;
    if parts.next().is_some() {
        return Err(PyValueError::new_err(
            "DISH received a multipart group message",
        ));
    }
    let group = String::from_utf8(group.to_vec())
        .map_err(|_| PyValueError::new_err("DISH received a non-UTF-8 group"))?;
    Ok((group, body))
}

#[cfg(unix)]
extern "C" fn atfork_child() {
    FORK_GEN.fetch_add(1, Ordering::Relaxed);
}

#[cfg(unix)]
pub(crate) fn register_atfork() {
    ATFORK_REGISTERED.call_once(|| unsafe {
        libc::pthread_atfork(None, None, Some(atfork_child));
    });
}

#[cfg(not(unix))]
pub(crate) fn register_atfork() {
    // No-op on non-Unix platforms
}

/// State that exists once the underlying omq Socket is materialized.
/// Held inside `Mutex<Option<...>>` so close() can drop it from `&self`.
pub(crate) struct Materialized {
    pub id: u64,
    fork_gen: u32,
    pub socket: Arc<omq_tokio::Socket>,
    pub send_queue: Arc<crate::send::SendQueue>,
    pub send_pump: JoinHandle<()>,
    pub recv_cons: Arc<Mutex<crate::recv::RecvConsumers>>,
    pub recv_config: Option<Arc<omq_tokio::engine::RecvSinkConfig>>,
    pub recv_wakeup: Option<JoinHandle<()>>,
    pub send_wakeup: Option<JoinHandle<()>>,
    pub recv_ready: Arc<ReadinessSignal>,
    pub send_ready: Arc<ReadinessSignal>,
    pub recv_space: Arc<omq_tokio::engine::StateSignal>,
    pub recv_pump: JoinHandle<()>,
}

pub(crate) struct BlockingMaterialized {
    pub id: u64,
    fork_gen: u32,
    pub socket: omq_tokio::blocking::Socket,
}

/// Shared state for sync (`Socket`) and async (`AsyncSocket`) wrappers.
/// Both pyclasses hold an `Arc<SocketInner>` and route I/O through the
/// helpers below.
pub(crate) struct SocketInner {
    pub ctx: Arc<ContextInner>,
    pub socket_type: omq_tokio::SocketType,
    pub overlay: Mutex<options::Overlay>,
    pub subscriptions: Mutex<Vec<Bytes>>,
    pub endpoints: Mutex<Vec<(omq_tokio::Endpoint, bool)>>,
    pub sndbuf: Mutex<SendBuffer>,
    pub rxbuf: Mutex<Vec<Bytes>>,
    pub rxmsgs: Mutex<Vec<omq_tokio::Message>>,
    pub pending_sends: Mutex<Vec<std::sync::Weak<crate::socket_async::PendingMessage>>>,
    pub materialized: std::sync::RwLock<Option<Materialized>>,
    pub blocking_materialized: std::sync::RwLock<Option<BlockingMaterialized>>,
    /// Serializes `set_ip_allowlist` calls.
    ip_allowlist_setter: Mutex<()>,
    closed: AtomicBool,
}

impl SocketInner {
    pub fn new(ctx: Arc<ContextInner>, socket_type: omq_tokio::SocketType) -> Arc<Self> {
        let overlay = options::Overlay::from_options(&options::socket_defaults());
        Arc::new(Self {
            ctx,
            socket_type,
            overlay: Mutex::new(overlay),
            subscriptions: Mutex::new(Vec::new()),
            endpoints: Mutex::new(Vec::new()),
            sndbuf: Mutex::new(SendBuffer::default()),
            rxbuf: Mutex::new(Vec::new()),
            rxmsgs: Mutex::new(Vec::new()),
            pending_sends: Mutex::new(Vec::new()),
            materialized: std::sync::RwLock::new(None),
            blocking_materialized: std::sync::RwLock::new(None),
            ip_allowlist_setter: Mutex::new(()),
            closed: AtomicBool::new(false),
        })
    }

    pub fn parse_endpoint(s: &str) -> PyResult<omq_tokio::Endpoint> {
        omq_tokio::Endpoint::from_str(s).map_err(map_err)
    }

    /// Build the underlying omq Socket + queues + pumps on first I/O.
    /// After fork, the parent's pump tasks and runtime are dead in the
    /// child. The `pthread_atfork` child handler increments `FORK_GEN`;
    /// we detect the mismatch here and re-materialize.
    pub fn materialize(&self) -> PyResult<()> {
        if self.closed.load(Ordering::Relaxed) || self.ctx.is_terminated() {
            return Err(map_err(omq_proto::error::Error::Closed));
        }
        let fork_gen = FORK_GEN.load(Ordering::Relaxed);
        {
            let slot = self.materialized.read().unwrap();
            if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
                return Ok(());
            }
        }
        let mut slot = self.materialized.write().unwrap();
        if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
            return Ok(());
        }
        // Inherited tasks/queue locks may belong to vanished parent threads.
        // Match the blocking materialization's fork recovery contract.
        if let Some(inherited) = slot.take() {
            std::mem::forget(inherited);
        }
        let opts = self.overlay.lock().unwrap().to_options()?;
        let recv_cap = opts.recv_queue_capacity();
        let (recv_prod, pump_cons) = omq_tokio::engine::queue_ring(recv_cap);
        let (fast_prod, fast_cons) = omq_tokio::engine::queue_ring(recv_cap);
        let recv_ready = Arc::new(ReadinessSignal::new());
        let send_ready = Arc::new(ReadinessSignal::new());
        let send_signal = send_ready.clone();
        let (send_callback, send_wakeup) = crate::notify::native_callback(
            Arc::new(move || send_signal.signal()),
            &self.ctx.runtime_handle()?,
        );
        let (send_queue, send_cons) =
            crate::send::SendQueue::new(opts.send_queue_capacity(), send_callback);
        let recv_space = Arc::new(omq_tokio::engine::StateSignal::new());
        let (callback, recv_wakeup) = crate::notify::receive_callback(
            recv_ready.clone(),
            crate::runtime::global_recv_signal(),
            &self.ctx.runtime_handle()?,
        );
        let latency = matches!(
            self.socket_type,
            omq_tokio::SocketType::Req
                | omq_tokio::SocketType::Rep
                | omq_tokio::SocketType::Pair
                | omq_tokio::SocketType::Channel
        );
        let recv_config = (!opts.conflate && (latency || recv_cap >= 256)).then(|| {
            let signal = callback.clone();
            Arc::new(omq_tokio::engine::RecvSinkConfig::new(
                omq_tokio::engine::RecvSink::Yring(omq_tokio::engine::YringSink {
                    producer: fast_prod,
                    signal: Box::new(move || signal()),
                    space: recv_space.clone(),
                }),
                callback,
                recv_space.clone(),
                recv_cap,
            ))
        });
        let socket_type = self.socket_type;
        let send = crate::runtime::SendPlumbing {
            queue: send_queue.clone(),
            pump_cons: send_cons,
            ready: send_ready.clone(),
        };
        let recv = crate::runtime::RecvPlumbing {
            sink_config: recv_config.clone(),
            pump_prod: recv_prod,
            ready: recv_ready.clone(),
            space: recv_space.clone(),
        };
        let (id, socket, send_pump, recv_pump) =
            self.ctx.materialize(socket_type, opts, send, recv)?;
        *slot = Some(Materialized {
            id,
            fork_gen,
            socket,
            send_queue,
            send_pump,
            recv_cons: Arc::new(Mutex::new(crate::recv::RecvConsumers::new(
                fast_cons, pump_cons,
            ))),
            recv_config,
            recv_wakeup,
            send_wakeup,
            recv_ready,
            send_ready,
            recv_space,
            recv_pump,
        });
        Ok(())
    }

    /// Take transport items under queue locks; admit and drop them outside
    /// those locks, since Python buffer exporters can reenter on release.
    pub(crate) fn try_external_recv(&self) -> PyResult<Option<omq_tokio::Message>> {
        self.materialize()?;
        let mut bytes = 0;
        for _ in 0..256 {
            let (popped, protocol_socket) = {
                let guard = self.materialized.read().unwrap();
                let state = guard.as_ref().ok_or_else(|| map_err(PError::Closed))?;
                let request_reply = matches!(
                    self.socket_type,
                    omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
                );
                if request_reply && state.send_queue.protocol_pending.load(Ordering::Acquire) {
                    return Ok(None);
                }
                let popped = {
                    let mut consumers = state.recv_cons.lock().unwrap();
                    consumers.refresh(state.recv_config.as_ref());
                    consumers.try_pop()
                };
                if popped.as_ref().is_some_and(|(_, was_full)| *was_full) {
                    state.recv_space.notify_changed();
                }
                (popped, request_reply.then(|| state.socket.clone()))
            };
            let Some((message, _)) = popped else {
                return Ok(None);
            };
            let Some(socket) = protocol_socket else {
                return Ok(Some(message));
            };
            bytes += message.byte_len();
            if let Some(message) = socket.prepare_external_recv(message) {
                return Ok(Some(message));
            }
            if bytes >= 1024 * 1024 {
                break;
            }
        }
        let ready = self
            .materialized
            .read()
            .unwrap()
            .as_ref()
            .map(|state| state.recv_ready.clone());
        // A bounded malformed scan must retain readiness for the next poll.
        if let Some(ready) = ready {
            ready.force_wake();
        }
        Ok(None)
    }

    pub fn ensure_id(&self) -> PyResult<u64> {
        let fork_gen = FORK_GEN.load(Ordering::Relaxed);
        if let Some(m) = self.blocking_materialized.read().unwrap().as_ref()
            && m.fork_gen == fork_gen
        {
            return Ok(m.id);
        }
        self.materialize()?;
        Ok(self.materialized.read().unwrap().as_ref().unwrap().id)
    }

    pub fn materialize_blocking(&self) -> PyResult<()> {
        if self.closed.load(Ordering::Relaxed) || self.ctx.is_terminated() {
            return Err(map_err(omq_proto::error::Error::Closed));
        }
        let fork_gen = FORK_GEN.load(Ordering::Relaxed);
        if self
            .blocking_materialized
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|m| m.fork_gen == fork_gen)
        {
            return Ok(());
        }
        let mut slot = self.blocking_materialized.write().unwrap();
        if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
            return Ok(());
        }
        // The inherited blocking socket owns the parent's runtime. Dropping
        // it after fork would try to join threads that do not exist here.
        if let Some(stale) = slot.take() {
            std::mem::forget(stale);
        }
        let opts = self.overlay.lock().unwrap().to_options()?;
        let (id, socket) = self.ctx.materialize_blocking(self.socket_type, opts)?;
        // Subscribe before the endpoints, so no peer misses a prefix.
        for prefix in self.subscriptions.lock().unwrap().clone() {
            socket.subscribe(prefix).map_err(map_err)?;
        }
        for (endpoint, is_bind) in self.endpoints.lock().unwrap().clone() {
            if is_bind {
                socket.bind(endpoint).map_err(map_err)?;
            } else {
                socket.connect(endpoint).map_err(map_err)?;
            }
        }
        *slot = Some(BlockingMaterialized {
            id,
            fork_gen,
            socket,
        });
        Ok(())
    }

    /// Apply `allowlist` to live backend sockets, then to later
    /// materializations. Each backend refuses the change while it has an IP
    /// listener; the overlay changes only if every live backend accepted.
    pub fn set_ip_allowlist(
        &self,
        py: Python<'_>,
        allowlist: Option<omq_proto::IpAllowlist>,
    ) -> PyResult<()> {
        if self.closed.load(Ordering::Relaxed) || self.ctx.is_terminated() {
            return Err(map_err(PError::Closed));
        }

        py.detach(|| {
            // Lock order: setter, async slot, blocking slot, overlay, as in
            // materialization and set_plain_auth. Held slots keep a new
            // backend from taking the overlay before it changes. Nothing here
            // may take the GIL: close() and first use wait on these slots
            // while holding it.
            let _setter = self.ip_allowlist_setter.lock().unwrap();
            let fork_gen = FORK_GEN.load(Ordering::Relaxed);
            let materialized = self.materialized.read().unwrap();
            let blocking = self.blocking_materialized.read().unwrap();

            if let Some(live) = materialized.as_ref().filter(|m| m.fork_gen == fork_gen) {
                let socket = live.socket.clone();
                let list = allowlist.clone();
                self.ctx
                    .run_detached(async move { socket.set_ip_allowlist(list).await })?;
            }

            if let Some(live) = blocking.as_ref().filter(|m| m.fork_gen == fork_gen) {
                live.socket.set_ip_allowlist(allowlist.clone())?;
            }

            self.overlay.lock().unwrap().ip_allowlist = allowlist;
            Ok(())
        })
        // map_err takes the GIL, so it runs after the locks are released.
        .map_err(map_err)
    }

    pub fn ensure_blocking_socket(&self) -> PyResult<omq_tokio::blocking::Socket> {
        self.materialize_blocking()?;
        Ok(self
            .blocking_materialized
            .read()
            .unwrap()
            .as_ref()
            .unwrap()
            .socket
            .clone_shared())
    }

    pub fn ensure_blocking_id(&self) -> PyResult<u64> {
        self.materialize_blocking()?;
        Ok(self
            .blocking_materialized
            .read()
            .unwrap()
            .as_ref()
            .unwrap()
            .id)
    }

    /// Return the Arc<Socket> after materializing. Used by dispatch.
    pub fn ensure_socket(&self) -> PyResult<Arc<omq_tokio::Socket>> {
        self.materialize()?;
        Ok(self
            .materialized
            .read()
            .unwrap()
            .as_ref()
            .unwrap()
            .socket
            .clone())
    }

    /// Push `bytes` onto the SNDMORE buffer. Returns `Some(msg)` if the
    /// caller flushes (non-SNDMORE flag), `None` if buffered.
    pub fn build_or_buffer(&self, bytes: Bytes, flags: i32) -> Option<omq_tokio::Message> {
        if flags & crate::constants::SNDMORE != 0 {
            self.sndbuf.lock().unwrap().parts.push(bytes);
            return None;
        }
        let mut buf = self.sndbuf.lock().unwrap();
        if buf.parts.is_empty() {
            Some(omq_tokio::Message::single(bytes))
        } else {
            let parts: Vec<Bytes> = buf.parts.drain(..).chain(std::iter::once(bytes)).collect();
            Some(omq_tokio::Message::multipart(parts))
        }
    }

    /// Pop the head of any leftover RCVMORE frames; `Some` when one
    /// exists and the caller should return it instead of pulling from
    /// the recv channel.
    pub fn pop_rxbuf_head(&self) -> Option<Bytes> {
        let mut rx = self.rxbuf.lock().unwrap();
        if rx.is_empty() {
            None
        } else {
            Some(rx.remove(0))
        }
    }

    pub fn pop_rxbuf_head_with_more(&self) -> Option<(Bytes, bool)> {
        let mut rx = self.rxbuf.lock().unwrap();
        if rx.is_empty() {
            None
        } else {
            let head = rx.remove(0);
            Some((head, !rx.is_empty()))
        }
    }

    /// Take all leftover RCVMORE frames at once (used by recv_multipart).
    pub(crate) fn check_recv_from(&self) -> PyResult<()> {
        if !matches!(
            self.socket_type,
            omq_tokio::SocketType::Router | omq_tokio::SocketType::Peer
        ) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "recv_from requires ROUTER or PEER",
            ));
        }
        if !self.rxbuf.lock().unwrap().is_empty() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "finish the current multipart receive before recv_from",
            ));
        }
        Ok(())
    }

    pub fn take_rxbuf(&self) -> Vec<Bytes> {
        let mut rx = self.rxbuf.lock().unwrap();
        std::mem::take(&mut *rx)
    }

    pub fn store_rxbuf(&self, parts: Vec<Bytes>) {
        *self.rxbuf.lock().unwrap() = parts;
    }

    /// Drop the materialized state on close. Pumps see Disconnected on
    /// the next op and exit; the registry entry is removed separately.
    pub fn take_materialized(&self) -> Option<Materialized> {
        self.closed.store(true, Ordering::Relaxed);
        let materialized = self.materialized.write().unwrap().take();
        let fork_gen = FORK_GEN.load(Ordering::Relaxed);
        if materialized
            .as_ref()
            .is_some_and(|state| state.fork_gen != fork_gen)
        {
            std::mem::forget(materialized);
            return None;
        }
        if let Some(ref state) = materialized {
            state.recv_ready.force_wake();
            state.send_ready.force_wake();
        }
        self.clear_buffers();
        materialized
    }

    pub fn take_blocking_materialized(&self) -> Option<BlockingMaterialized> {
        self.closed.store(true, Ordering::Relaxed);
        let materialized = self.blocking_materialized.write().unwrap().take();
        if materialized
            .as_ref()
            .is_some_and(|state| state.fork_gen != FORK_GEN.load(Ordering::Relaxed))
        {
            std::mem::forget(materialized);
            return None;
        }
        self.clear_buffers();
        materialized
    }

    fn clear_buffers(&self) {
        // Python buffer-release callbacks may reenter the socket. Move owners
        // out of every lock before dropping them.
        let parts = std::mem::take(&mut self.sndbuf.lock().unwrap().parts);
        let received = std::mem::take(&mut *self.rxbuf.lock().unwrap());
        let messages = std::mem::take(&mut *self.rxmsgs.lock().unwrap());
        let pending_sends = std::mem::take(&mut *self.pending_sends.lock().unwrap());
        for pending in pending_sends {
            if let Some(pending) = pending.upgrade() {
                let message = pending.lock().unwrap().take();
                drop(message);
            }
        }
        drop((parts, received, messages));
    }

    pub fn close_linger(&self, linger: Option<i64>) -> Option<Duration> {
        linger.map_or_else(
            || self.overlay.lock().unwrap().linger,
            options::duration_from_millis,
        )
    }

    #[cfg(windows)]
    fn wakeup_signals(&self) -> Option<(Arc<ReadinessSignal>, Arc<ReadinessSignal>)> {
        self.materialized
            .read()
            .unwrap()
            .as_ref()
            .map(|state| (state.recv_ready.clone(), state.send_ready.clone()))
    }

    #[cfg(windows)]
    pub fn set_wakeup_hooks(
        &self,
        recv_async: Option<Py<PyAny>>,
        recv_event: Option<Py<PyAny>>,
        send_async: Option<Py<PyAny>>,
        send_event: Option<Py<PyAny>>,
    ) {
        if let Some((recv, send)) = self.wakeup_signals() {
            recv.set_wakeup_hooks(recv_async, recv_event);
            send.set_wakeup_hooks(send_async, send_event);
        }
    }

    #[cfg(windows)]
    pub fn set_wakeup_modes(&self, recv_mode: Option<u32>, send_mode: Option<u32>) {
        if let Some((recv, send)) = self.wakeup_signals() {
            if let Some(mode) = recv_mode {
                recv.set_wakeup_mode(mode);
            }
            if let Some(mode) = send_mode {
                send.set_wakeup_mode(mode);
            }
        }
    }

    #[cfg(windows)]
    pub fn clear_wakeup_modes(&self, recv_mode: Option<u32>, send_mode: Option<u32>) {
        if let Some((recv, send)) = self.wakeup_signals() {
            if let Some(mode) = recv_mode {
                recv.clear_wakeup_mode(mode);
            }
            if let Some(mode) = send_mode {
                send.clear_wakeup_mode(mode);
            }
        }
    }

    #[cfg(windows)]
    pub fn mark_recv_wakeup_drain_complete(&self) {
        if let Some((recv, _)) = self.wakeup_signals() {
            recv.mark_drain_complete();
        }
    }

    #[cfg(windows)]
    pub fn mark_send_wakeup_drain_complete(&self) {
        if let Some((_, send)) = self.wakeup_signals() {
            send.mark_drain_complete();
        }
    }
}

/// Monitor event stream returned by `Socket.monitor()`. Delivers
/// `MonitorEvent` dicts (or raises on lag / close). Thread-safe:
/// the underlying flume channel is `Send + Sync`, so `Monitor` can
/// be passed between Python threads.
#[pyclass(module = "pyomq._native")]
pub struct Monitor {
    rx: flume::Receiver<MonitorEvent>,
    lagged: Arc<AtomicU64>,
}

impl Monitor {
    pub(crate) fn from_stream(
        ctx: &Arc<ContextInner>,
        mut stream: omq_tokio::MonitorStream,
    ) -> Self {
        let (tx, rx) = flume::unbounded();
        let lagged = Arc::new(AtomicU64::new(0));
        let lagged2 = lagged.clone();
        ctx.runtime_handle()
            .expect("pyomq: context terminated")
            .spawn(async move {
                loop {
                    match stream.recv().await {
                        Ok(ev) => {
                            if tx.send(ev).is_err() {
                                break;
                            }
                        }
                        Err(omq_tokio::MonitorRecvError::Lagged(n)) => {
                            lagged2.fetch_add(n, Ordering::Relaxed);
                        }
                        Err(_) => break,
                    }
                }
            });
        Self { rx, lagged }
    }
}

fn monitor_event_to_dict<'py>(py: Python<'py>, ev: &MonitorEvent) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    match ev {
        MonitorEvent::Listening { endpoint } => {
            d.set_item("event", "listening")?;
            d.set_item("endpoint", endpoint.to_string())?;
        }
        MonitorEvent::Accepted {
            endpoint,
            connection_id,
            ..
        } => {
            d.set_item("event", "accepted")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("connection_id", connection_id)?;
        }
        MonitorEvent::Connected {
            endpoint,
            connection_id,
            ..
        } => {
            d.set_item("event", "connected")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("connection_id", connection_id)?;
        }
        MonitorEvent::HandshakeSucceeded { endpoint, peer } => {
            d.set_item("event", "handshake_succeeded")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("connection_id", peer.connection_id)?;
            if let Some(id) = &peer.peer_identity {
                d.set_item("peer_identity", PyBytes::new(py, id))?
            }
        }
        MonitorEvent::HandshakeFailed {
            endpoint, reason, ..
        } => {
            d.set_item("event", "handshake_failed")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("reason", reason.as_str())?;
        }
        MonitorEvent::ConnectDelayed {
            endpoint, attempt, ..
        } => {
            d.set_item("event", "connect_delayed")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("attempt", attempt)?;
        }
        MonitorEvent::ConnectStopped { endpoint, reason } => {
            d.set_item("event", "connect_stopped")?;
            d.set_item("endpoint", endpoint.to_string())?;
            if let omq_tokio::DisconnectReason::HandshakeRefused(refusal) = reason {
                d.set_item("reason", "handshake_refused")?;
                d.set_item(
                    "mechanism",
                    refusal.mechanism.as_str().unwrap_or("<invalid>"),
                )?;
                d.set_item("refusal_reason", refusal.reason.as_str())?;
                d.set_item("status_code", refusal.status_code())?;
            }
        }
        MonitorEvent::Disconnected { endpoint, peer, .. } => {
            d.set_item("event", "disconnected")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("connection_id", peer.connection_id)?;
        }
        MonitorEvent::PeerCommand { endpoint, peer, .. } => {
            d.set_item("event", "peer_command")?;
            d.set_item("endpoint", endpoint.to_string())?;
            d.set_item("connection_id", peer.connection_id)?;
        }
        MonitorEvent::Closed => {
            d.set_item("event", "closed")?;
        }
        _ => {
            d.set_item("event", "unknown")?;
        }
    }
    Ok(d)
}

#[pymethods]
impl Monitor {
    /// Receive the next monitor event. Blocks until an event arrives.
    ///
    /// Raises `zmq.Again` on timeout (if `timeout_ms >= 0`).
    /// Returns a dict with at minimum `{"event": "<name>"}` plus
    /// event-specific keys (`endpoint`, `connection_id`, etc.).
    #[pyo3(signature = (timeout_ms = -1))]
    fn recv<'py>(&self, py: Python<'py>, timeout_ms: i64) -> PyResult<Bound<'py, PyDict>> {
        let n = self.lagged.swap(0, Ordering::Relaxed);
        if n > 0 {
            let d = PyDict::new(py);
            d.set_item("event", "lagged")?;
            d.set_item("count", n)?;
            return Ok(d);
        }
        let ev = py.detach(|| {
            if timeout_ms < 0 {
                self.rx.recv().map_err(|_| ())
            } else {
                self.rx
                    .recv_timeout(Duration::from_millis(timeout_ms as u64))
                    .map_err(|_| ())
            }
        });
        match ev {
            Ok(ev) => monitor_event_to_dict(py, &ev),
            Err(()) => Err(timeout_err()),
        }
    }

    /// Try to receive without blocking. Raises `zmq.Again` if no event
    /// is available.
    fn recv_nowait<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let n = self.lagged.swap(0, Ordering::Relaxed);
        if n > 0 {
            let d = PyDict::new(py);
            d.set_item("event", "lagged")?;
            d.set_item("count", n)?;
            return Ok(d);
        }
        match self.rx.try_recv() {
            Ok(ev) => monitor_event_to_dict(py, &ev),
            Err(_) => Err(timeout_err()),
        }
    }
}

pub(crate) fn connection_status_to_dict<'py>(
    py: Python<'py>,
    cs: &omq_tokio::ConnectionStatus,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("connection_id", cs.connection_id)?;
    d.set_item("endpoint", cs.endpoint.to_string())?;
    d.set_item("identity", PyBytes::new(py, &cs.identity))?;
    Ok(d)
}

#[pyclass(module = "pyomq._native")]
pub struct Socket {
    pub(crate) inner: Arc<SocketInner>,
}

impl Socket {
    pub(crate) fn new(ctx: Arc<ContextInner>, socket_type: omq_tokio::SocketType) -> Self {
        Self {
            inner: SocketInner::new(ctx, socket_type),
        }
    }

    pub fn socket_type(&self) -> omq_tokio::SocketType {
        self.inner.socket_type
    }
}

#[pymethods]
impl Socket {
    fn socket_id(&self) -> PyResult<u64> {
        self.inner.ensure_blocking_id()
    }

    fn bind(&self, py: Python<'_>, endpoint: &str) -> PyResult<String> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        let bound = dispatch::blocking_string(&self.inner, py, move |s| {
            let bound = s.bind(ep.clone())?;
            Ok(bound.to_string())
        })?;
        if let Ok(endpoint) = SocketInner::parse_endpoint(&bound) {
            self.inner.endpoints.lock().unwrap().push((endpoint, true));
        }
        Ok(bound)
    }

    fn connect(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        let recorded_ep = ep.clone();
        dispatch::blocking_unit(&self.inner, py, move |s| s.connect(ep))?;
        self.inner
            .endpoints
            .lock()
            .unwrap()
            .push((recorded_ep, false));
        Ok(())
    }

    fn unbind(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        dispatch::blocking_unit(&self.inner, py, move |s| s.unbind(ep))
    }

    fn disconnect(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        dispatch::blocking_unit(&self.inner, py, move |s| s.disconnect(ep))
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (payload, flags = 0, copy = true, track = false))]
    fn send(
        &self,
        py: Python<'_>,
        payload: &Bound<'_, PyAny>,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Radio) {
            let Some(group) = conversions::group_from_pyany(payload) else {
                return Err(PyValueError::new_err(
                    "RADIO requires a group; pass group= or set Frame.group",
                ));
            };
            if flags & crate::constants::SNDMORE != 0 {
                return Err(PyValueError::new_err("RADIO group send cannot use SNDMORE"));
            }
            let (bytes, tracker) = conversions::payload_with_tracker(payload, copy, track)?;
            self.send_message(py, omq_tokio::Message::with_group(group, bytes), flags)?;
            return Ok(tracker);
        }
        let routing_id = conversions::routing_id_from_pyany(payload);
        if routing_id != 0 && flags & crate::constants::SNDMORE != 0 {
            return Err(PyValueError::new_err("routing_id send cannot use SNDMORE"));
        }
        let (bytes, tracker) = conversions::payload_with_tracker(payload, copy, track)?;
        let Some(mut msg) = self.inner.build_or_buffer(bytes, flags) else {
            return Ok(tracker);
        };
        if routing_id != 0 {
            msg = msg.with_routing_id(routing_id);
        }
        self.send_message(py, msg, flags)?;
        Ok(tracker)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (payload, group, flags = 0, copy = true, track = false))]
    fn _send_with_group(
        &self,
        py: Python<'_>,
        payload: &Bound<'_, PyAny>,
        group: String,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        if !matches!(self.inner.socket_type, omq_tokio::SocketType::Radio) {
            return Err(PyValueError::new_err(
                "group is only valid on RADIO sockets",
            ));
        }
        if flags & crate::constants::SNDMORE != 0 {
            return Err(PyValueError::new_err("RADIO group send cannot use SNDMORE"));
        }
        let (bytes, tracker) = conversions::payload_with_tracker(payload, copy, track)?;
        self.send_message(py, omq_tokio::Message::with_group(group, bytes), flags)?;
        Ok(tracker)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (payload, routing_id, flags = 0, copy = true, track = false))]
    fn _send_with_routing(
        &self,
        py: Python<'_>,
        payload: &Bound<'_, PyAny>,
        routing_id: u32,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        if flags & crate::constants::SNDMORE != 0 {
            return Err(PyValueError::new_err("routing_id send cannot use SNDMORE"));
        }
        let (bytes, tracker) = conversions::payload_with_tracker(payload, copy, track)?;
        let Some(mut msg) = self.inner.build_or_buffer(bytes, flags) else {
            return Ok(tracker);
        };
        if routing_id != 0 {
            msg = msg.with_routing_id(routing_id);
        }
        self.send_message(py, msg, flags)?;
        Ok(tracker)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (parts, flags = 0, copy = true, track = false))]
    fn send_multipart(
        &self,
        py: Python<'_>,
        parts: &Bound<'_, PyAny>,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Radio) {
            if flags & crate::constants::SNDMORE != 0 {
                return Err(PyValueError::new_err("RADIO group send cannot use SNDMORE"));
            }
            let (msg, tracker) = conversions::radio_message_from_pyiterable(parts, copy, track)?;
            self.send_message(py, msg, flags)?;
            return Ok(tracker);
        }
        let (msg, tracker) = conversions::message_from_pyiterable(parts, copy, track)?;
        self.send_message(py, msg, flags)?;
        Ok(tracker)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (parts, group, flags = 0, copy = true, track = false))]
    fn _send_multipart_with_group(
        &self,
        py: Python<'_>,
        parts: &Bound<'_, PyAny>,
        group: String,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        if !matches!(self.inner.socket_type, omq_tokio::SocketType::Radio) {
            return Err(PyValueError::new_err(
                "group is only valid on RADIO sockets",
            ));
        }
        if flags & crate::constants::SNDMORE != 0 {
            return Err(PyValueError::new_err("RADIO group send cannot use SNDMORE"));
        }
        let (msg, tracker) = conversions::message_from_pyiterable(parts, copy, track)?;
        if msg.len() != 1 {
            return Err(PyValueError::new_err(
                "RADIO group send requires exactly one message part",
            ));
        }
        let body = msg.part_bytes(0).expect("one-part message has a body");
        self.send_message(py, omq_tokio::Message::with_group(group, body), flags)?;
        Ok(tracker)
    }

    #[expect(clippy::too_many_arguments, reason = "Python signature mirrors pyzmq")]
    #[pyo3(signature = (parts, routing_id, flags = 0, copy = true, track = false))]
    fn _send_multipart_with_routing(
        &self,
        py: Python<'_>,
        parts: &Bound<'_, PyAny>,
        routing_id: u32,
        flags: i32,
        copy: bool,
        track: bool,
    ) -> PyResult<Option<Py<PyAny>>> {
        let (msg, tracker) = conversions::message_from_pyiterable(parts, copy, track)?;
        self.send_message(py, msg.with_routing_id(routing_id), flags)?;
        Ok(tracker)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, PyBytes>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            let (_, body) = split_dish_message(msg)?;
            return Ok(PyBytes::new(py, &body));
        }
        if let Some(head) = self.inner.pop_rxbuf_head() {
            return Ok(PyBytes::new(py, &head));
        }
        let msg = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()?
        } else {
            self.recv_message(py)?
        };
        let mut parts: Vec<Bytes> = msg.iter().collect();
        let head = if parts.is_empty() {
            Bytes::new()
        } else {
            parts.remove(0)
        };
        if !parts.is_empty() {
            self.inner.store_rxbuf(parts);
        }
        Ok(PyBytes::new(py, &head))
    }

    #[pyo3(signature = (buffer, nbytes = 0, flags = 0))]
    fn recv_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        nbytes: usize,
        flags: i32,
    ) -> PyResult<usize> {
        let data = if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            split_dish_message(msg)?.1
        } else if let Some(head) = self.inner.pop_rxbuf_head() {
            head
        } else {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            let mut parts = msg.iter();
            let head = parts.next().unwrap_or_default();
            let remainder: Vec<_> = parts.collect();
            if !remainder.is_empty() {
                self.inner.store_rxbuf(remainder);
            }
            head
        };
        conversions::copy_into_pybuffer(buffer, &data, nbytes)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_frame<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, Frame>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            let (group, body) = split_dish_message(msg)?;
            return Bound::new(
                py,
                Frame::from_bytes_more_routing_group(body, false, 0, group),
            );
        }
        if let Some((head, more)) = self.inner.pop_rxbuf_head_with_more() {
            return Bound::new(py, Frame::from_bytes_more(head, more));
        }
        let msg = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()?
        } else {
            self.recv_message(py)?
        };
        let routing_id = msg.routing_id().unwrap_or(0);
        let mut parts: Vec<Bytes> = msg.iter().collect();
        let head = if parts.is_empty() {
            Bytes::new()
        } else {
            parts.remove(0)
        };
        let more = !parts.is_empty();
        if more {
            self.inner.store_rxbuf(parts);
        }
        Bound::new(py, Frame::from_bytes_more_routing(head, more, routing_id))
    }

    /// Receive an owning sender identity and every body frame atomically.
    #[pyo3(signature = (flags = 0, copy = true))]
    fn recv_from<'py>(
        &self,
        py: Python<'py>,
        flags: i32,
        copy: bool,
    ) -> PyResult<(crate::peer_info::Identity, Bound<'py, PyList>)> {
        self.inner.check_recv_from()?;
        let msg = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()?
        } else {
            self.recv_message(py)?
        };
        crate::peer_info::received_from(py, msg, copy)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_multipart<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, PyList>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            let (_, body) = split_dish_message(msg)?;
            return PyList::new(py, [PyBytes::new(py, &body)]);
        }
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return PyList::new(py, leftover.into_iter().map(|b| PyBytes::new(py, &b)));
        }
        let msg = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()?
        } else {
            self.recv_message(py)?
        };
        conversions::parts_to_pylist(py, msg)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_multipart_frames<'py>(
        &self,
        py: Python<'py>,
        flags: i32,
    ) -> PyResult<Bound<'py, PyList>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = if flags & crate::constants::NOBLOCK != 0 {
                self.try_recv_message()?
            } else {
                self.recv_message(py)?
            };
            let (group, body) = split_dish_message(msg)?;
            let frame = Bound::new(
                py,
                Frame::from_bytes_more_routing_group(body, false, 0, group),
            )?;
            return PyList::new(py, [frame]);
        }
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return conversions::frames_to_pylist(py, leftover);
        }
        let msg = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()?
        } else {
            self.recv_message(py)?
        };
        conversions::message_to_frame_list(py, msg)
    }

    /// Subscribe the blocking socket, then record the prefix. Building the
    /// socket replays the recorded ones, also after a fork.
    fn subscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let bytes = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        let recorded = bytes.clone();
        dispatch::blocking_unit(&self.inner, py, move |s| s.subscribe(bytes))?;
        self.inner.subscriptions.lock().unwrap().push(recorded);
        Ok(())
    }

    fn unsubscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let bytes = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        let recorded = bytes.clone();
        dispatch::blocking_unit(&self.inner, py, move |s| s.unsubscribe(bytes))?;
        let mut subscriptions = self.inner.subscriptions.lock().unwrap();
        if let Some(index) = subscriptions.iter().position(|p| *p == recorded) {
            subscriptions.remove(index);
        }
        Ok(())
    }

    fn join(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let bytes = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        dispatch::blocking_unit(&self.inner, py, move |s| s.join(bytes))
    }

    fn leave(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let bytes = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        dispatch::blocking_unit(&self.inner, py, move |s| s.leave(bytes))
    }

    /// Return a list of dicts describing every live peer connection.
    fn connections<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let statuses: Vec<omq_tokio::ConnectionStatus> = py.detach(|| {
            self.inner
                .ensure_blocking_socket()
                .map(|s| s.connections().unwrap_or_default())
        })?;
        // Temporary allocation to be able to propagate errors
        let temp = statuses
            .iter()
            .map(|cs| crate::socket::connection_status_to_dict(py, cs))
            .collect::<PyResult<Vec<Bound<'py, PyDict>>>>()?;
        PyList::new(py, temp)
    }

    /// Return a dict for the peer with the given `connection_id`, or
    /// `None` if no such peer is currently connected.
    fn connection_info<'py>(
        &self,
        py: Python<'py>,
        connection_id: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let status: Option<omq_tokio::ConnectionStatus> = py.detach(|| {
            self.inner
                .ensure_blocking_socket()
                .ok()
                .and_then(|s| s.connection_info(connection_id).ok().flatten())
        });
        match status {
            Some(cs) => connection_status_to_dict(py, &cs).map(|d| d.into_any()),
            None => Ok(py.None().bind(py).clone()),
        }
    }

    /// Return a `Monitor` that delivers connection-lifecycle events for
    /// this socket. Multiple monitors can be active simultaneously.
    fn monitor(&self, _py: Python<'_>) -> PyResult<Monitor> {
        let sock = self.inner.ensure_blocking_socket()?;
        let stream = sock.monitor();
        Ok(Monitor::from_stream(&self.inner.ctx, stream))
    }

    fn setsockopt(&self, py: Python<'_>, option: i32, value: &Bound<'_, PyAny>) -> PyResult<()> {
        // Subscriptions go to the blocking socket, which bind and connect use.
        match option {
            crate::constants::SUBSCRIBE => self.subscribe(py, value),
            crate::constants::UNSUBSCRIBE => self.unsubscribe(py, value),
            _ => options::setsockopt(self.inner.as_ref(), py, option, value),
        }
    }

    fn getsockopt<'py>(&self, py: Python<'py>, option: i32) -> PyResult<Bound<'py, PyAny>> {
        options::getsockopt(self.inner.as_ref(), py, option)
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
        let allowlist = options::parse_ip_allowlist(addresses)?;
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

    #[pyo3(signature = (linger=None))]
    fn close(&self, py: Python<'_>, linger: Option<i64>) -> PyResult<()> {
        let linger = self.inner.close_linger(linger);
        if let Some(m) = self.inner.take_blocking_materialized()
            && self.inner.ctx.can_drive_runtime()
        {
            py.detach(|| m.socket.close_with_linger(linger))
                .map_err(map_err)?;
        }
        if let Some(m) = self.inner.take_materialized() {
            let ctx = self.inner.ctx.clone();
            py.detach(|| ctx.destroy_socket(m, linger));
        }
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
}

impl Socket {
    fn send_message(&self, py: Python<'_>, msg: omq_tokio::Message, flags: i32) -> PyResult<()> {
        if matches!(
            self.inner.socket_type,
            omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
        ) && !self.inner.rxbuf.lock().unwrap().is_empty()
        {
            return Err(map_err(PError::Protocol(
                "receive remaining multipart frames before sending".into(),
            )));
        }
        let no_block = flags & crate::constants::NOBLOCK != 0;
        let sock = self.inner.ensure_blocking_socket()?;
        let timeout = self.inner.overlay.lock().unwrap().sndtimeo;
        match sock.try_send(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Closed) => Err(map_err(PError::Closed)),
            Err(TrySendError::Error(e)) => Err(map_err(e)),
            Err(TrySendError::Full(_)) if no_block => Err(timeout_err()),
            Err(TrySendError::Full(msg)) => py.detach(|| match timeout {
                None => sock.send(msg).map_err(map_err),
                Some(timeout) => sock.send_timeout(msg, timeout).map_err(map_err),
            }),
        }
    }

    fn recv_message(&self, py: Python<'_>) -> PyResult<omq_tokio::Message> {
        let cached = {
            let mut msgs = self.inner.rxmsgs.lock().unwrap();
            if msgs.is_empty() {
                None
            } else {
                Some(msgs.remove(0))
            }
        };
        if let Some(msg) = cached
            && let Some(msg) = self
                .inner
                .ensure_blocking_socket()?
                .into_async()
                .prepare_external_recv(msg)
        {
            return Ok(msg);
        }
        let sock = self.inner.ensure_blocking_socket()?;
        let timeout = self.inner.overlay.lock().unwrap().rcvtimeo;
        // Probe the backend pipe while holding the GIL. This is safe for
        // sockets with any mix of inproc, ipc, and tcp endpoints.
        match sock.try_recv() {
            Ok(msg) => return Ok(msg),
            Err(omq_proto::error::Error::Closed) => {
                return Err(map_err(omq_proto::error::Error::Closed));
            }
            Err(_) => {}
        }
        py.detach(|| match timeout {
            None => sock.recv(),
            Some(timeout) => sock.recv_timeout(timeout),
        })
        .map_err(map_err)
    }

    fn try_recv_message(&self) -> PyResult<omq_tokio::Message> {
        let cached = {
            let mut msgs = self.inner.rxmsgs.lock().unwrap();
            if msgs.is_empty() {
                None
            } else {
                Some(msgs.remove(0))
            }
        };
        if let Some(msg) = cached
            && let Some(msg) = self
                .inner
                .ensure_blocking_socket()?
                .into_async()
                .prepare_external_recv(msg)
        {
            return Ok(msg);
        }
        let sock = self.inner.ensure_blocking_socket()?;
        sock.try_recv().map_err(map_err)
    }
}
