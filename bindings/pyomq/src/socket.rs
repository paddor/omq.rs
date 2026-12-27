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
use omq_proto::proto::Command;
use omq_tokio::{MonitorEvent, Payload};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyType};
use tokio::task::JoinHandle;

use crate::conversions;
use crate::dispatch;
use crate::error::{cannot_recv_err, map_err, no_reply_err, no_request_err, send_err, timeout_err};
use crate::fd::{self, SocketFd};
use crate::frame::Frame;
use crate::interrupt;
use crate::notify::ReadinessSignal;
use crate::options;
use crate::outbound::{self, Outbound, SendArgs};
use crate::poll::{self, PollSet};
use crate::runtime::ContextInner;
use crate::slot::{Slot, detached};
use crate::topics::Topics;

/// Per-socket scratchpad for SNDMORE-style multipart construction.
#[derive(Default)]
pub(crate) struct SendBuffer {
    pub parts: Vec<Bytes>,
    /// The final frame of `parts` gave `Again`. The caller may retry that
    /// frame or restart the message.
    retry: bool,
}

use std::sync::atomic::AtomicU32;

static FORK_GEN: AtomicU32 = AtomicU32::new(0);
#[cfg(unix)]
static ATFORK_REGISTERED: std::sync::Once = std::sync::Once::new();

pub(crate) fn split_dish_message(msg: omq_tokio::Message) -> PyResult<(String, Payload)> {
    let mut parts = msg.into_payloads();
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
    let group = String::from_utf8(group.as_slice().to_vec())
        .map_err(|_| PyValueError::new_err("DISH received a non-UTF-8 group"))?;
    Ok((group, body))
}

#[cfg(unix)]
extern "C" fn atfork_child() {
    FORK_GEN.fetch_add(1, Ordering::Relaxed);
    crate::callback::forget_after_fork();
}

/// How many forks lie between this process and the first one.
pub(crate) fn fork_gen() -> u32 {
    FORK_GEN.load(Ordering::Relaxed)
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
    pub(crate) fork_gen: u32,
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
    /// `None` with `CONFLATE`.
    pub recv_pump: Option<JoinHandle<()>>,
}

pub(crate) struct BlockingMaterialized {
    pub(crate) fork_gen: u32,
    pub socket: omq_tokio::blocking::Socket,
}

impl Materialized {
    /// Whether this process built it. A forked child cannot use it.
    pub(crate) fn is_current(&self) -> bool {
        self.fork_gen == fork_gen()
    }

    /// For a send without the lock around this: a Python buffer that it frees
    /// can close the socket.
    pub(crate) fn sender(&self) -> crate::send::Sender {
        let input = sends_and_receives_in_turn(self.socket_type()).then(|| crate::send::Input {
            consumers: self.recv_cons.clone(),
            config: self.recv_config.clone(),
            ready: self.recv_ready.clone(),
        });
        crate::send::Sender {
            socket: self.socket.clone(),
            queue: self.send_queue.clone(),
            input,
        }
    }

    fn socket_type(&self) -> omq_tokio::SocketType {
        self.socket.socket_type()
    }
}

/// Shared state for sync (`Socket`) and async (`AsyncSocket`) wrappers.
/// Both pyclasses hold an `Arc<SocketInner>` and route I/O through the
/// helpers below.
pub(crate) struct SocketInner {
    pub id: u64,
    pub ctx: Arc<ContextInner>,
    pub socket_type: omq_tokio::SocketType,
    pub overlay: Mutex<options::Overlay>,
    /// What to receive, for the backends that the first use or a fork builds.
    pub topics: Mutex<Topics>,
    pub endpoints: Mutex<Vec<(omq_tokio::Endpoint, bool)>>,
    /// What an asyncio socket is connected to.
    pub dialed: Mutex<Vec<omq_tokio::Endpoint>>,
    pub sndbuf: Mutex<SendBuffer>,
    pub rxbuf: Mutex<Vec<Payload>>,
    pub rxmsgs: Mutex<Vec<omq_tokio::Message>>,
    pub pending_sends: Mutex<Vec<std::sync::Weak<crate::socket_async::PendingMessage>>>,
    pub materialized: Slot<Materialized>,
    pub blocking_materialized: Slot<BlockingMaterialized>,
    /// Set when `FD` is read, under the write lock of the blocking socket.
    fd: Mutex<Option<Arc<SocketFd>>>,
    /// Serializes `set_ip_allowlist` calls.
    ip_allowlist_setter: Mutex<()>,
    closed: AtomicBool,
}

impl SocketInner {
    pub fn new(ctx: Arc<ContextInner>, socket_type: omq_tokio::SocketType) -> Arc<Self> {
        let overlay = options::Overlay::from_options(&options::socket_defaults(socket_type));
        Arc::new(Self {
            id: crate::runtime::next_id(),
            ctx,
            socket_type,
            overlay: Mutex::new(overlay),
            topics: Mutex::new(Topics::default()),
            endpoints: Mutex::new(Vec::new()),
            dialed: Mutex::new(Vec::new()),
            sndbuf: Mutex::new(SendBuffer::default()),
            rxbuf: Mutex::new(Vec::new()),
            rxmsgs: Mutex::new(Vec::new()),
            pending_sends: Mutex::new(Vec::new()),
            materialized: Slot::new(),
            blocking_materialized: Slot::new(),
            fd: Mutex::new(None),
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
        if self.is_closed() {
            return Err(map_err(omq_proto::error::Error::Closed));
        }
        let fork_gen = fork_gen();
        {
            let slot = self.materialized.read();
            if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
                return Ok(());
            }
        }
        let mut slot = self.materialized.write();
        if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
            return Ok(());
        }
        // close() came first, and nobody would close another backend.
        if self.is_closed() {
            return Err(map_err(PError::Closed));
        }
        // Inherited tasks/queue locks may belong to vanished parent threads.
        // Match the blocking materialization's fork recovery contract.
        if let Some(inherited) = slot.take() {
            std::mem::forget(inherited);
        }
        let opts = self.backend_options()?;
        let recv_cap = opts.recv_queue_capacity();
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
        let signal_latest = callback.clone();
        let rings = omq_tokio::engine::PeerRings::new(fast_cons, callback.clone());
        let pump = rings.open_ring(recv_cap);
        let recv_config = (latency || recv_cap >= 256).then(|| {
            let signal = callback.clone();
            let config = omq_tokio::engine::RecvSinkConfig::new(
                omq_tokio::engine::RecvSink::Yring(omq_tokio::engine::YringSink {
                    producer: fast_prod,
                    signal: Box::new(move || signal()),
                    space: recv_space.clone(),
                }),
                callback,
                recv_space.clone(),
                recv_cap,
            );
            Arc::new(config.with_peer_rings(&rings))
        });
        let socket_type = self.socket_type;
        let send = crate::runtime::SendPlumbing {
            queue: send_queue.clone(),
            pump_cons: send_cons,
            ready: send_ready.clone(),
        };
        let recv = crate::runtime::RecvPlumbing {
            sink_config: recv_config.clone(),
            pump,
            ready: recv_ready.clone(),
        };
        let (socket, send_pump, recv_pump) = self.ctx.materialize(socket_type, opts, send, recv)?;
        self.apply_rules(&socket);
        let latest = socket.latest_receiver(signal_latest);
        let topics = self.topics.lock().unwrap().clone();
        let replayed = if topics.is_empty() {
            Ok(())
        } else {
            detached(|| self.ctx.with_socket(&socket, |s| topics.replay(s)))
        };
        *slot = Some(Materialized {
            fork_gen,
            socket,
            send_queue,
            send_pump,
            recv_cons: Arc::new(Mutex::new(crate::recv::RecvConsumers::new(rings, latest))),
            recv_config,
            recv_wakeup,
            send_wakeup,
            recv_ready,
            send_ready,
            recv_space,
            recv_pump,
        });
        replayed.map_err(map_err)
    }

    /// Takes the GIL before the lock, as every other user of the overlay. A
    /// callback in it needs the GIL.
    fn backend_options(&self) -> PyResult<omq_tokio::Options> {
        Python::attach(|_| self.overlay.lock().unwrap().to_options())
    }

    /// Set the options that `omq_tokio::Options` does not have. As in libzmq,
    /// they count at any time, `IMMEDIATE` for the endpoints that follow.
    fn apply_rules(&self, socket: &omq_tokio::Socket) {
        let (immediate, relaxed, correlate) = Python::attach(|_| {
            let overlay = self.overlay.lock().unwrap();
            (
                overlay.immediate,
                overlay.req_relaxed,
                overlay.req_correlate,
            )
        });
        socket.queue_only_for_connections(immediate);
        if self.socket_type == omq_tokio::SocketType::Req {
            socket.set_req_rules(relaxed, correlate);
        }
    }

    pub(crate) fn apply_rules_to_backends(&self) {
        let fork_gen = fork_gen();
        if let Some(live) = self.materialized.read().as_ref()
            && live.fork_gen == fork_gen
        {
            self.apply_rules(&live.socket);
        }
        if let Some(live) = self.blocking_materialized.read().as_ref()
            && live.fork_gen == fork_gen
        {
            self.apply_rules(live.socket.as_ref());
        }
    }

    /// Take transport items under queue locks; admit and drop them outside
    /// those locks, since Python buffer exporters can reenter on release.
    pub(crate) fn try_external_recv(&self) -> PyResult<Option<omq_tokio::Message>> {
        self.materialize()?;
        let mut bytes = 0;
        for _ in 0..256 {
            let (popped, protocol_socket) = {
                let guard = self.materialized.read();
                let state = guard.as_ref().ok_or_else(|| map_err(PError::Closed))?;
                let request_reply = matches!(
                    self.socket_type,
                    omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
                );
                if request_reply {
                    if state.send_queue.protocol_pending.load(Ordering::Acquire) {
                        return Ok(None);
                    }
                    check_receivable(self.socket_type, Some(&state.socket))?;
                }
                let (popped, wake) = {
                    let mut consumers = state.recv_cons.lock().unwrap();
                    consumers.refresh(state.recv_config.as_ref());
                    consumers.try_pop()
                };
                if wake {
                    state.recv_space.notify_changed();
                }
                (popped, request_reply.then(|| state.socket.clone()))
            };
            let Some(message) = popped else {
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
            .as_ref()
            .map(|state| state.recv_ready.clone());
        // A bounded malformed scan must retain readiness for the next poll.
        if let Some(ready) = ready {
            ready.force_wake();
        }
        Ok(None)
    }

    /// Whether a REQ or REP has to read the rest of a message before it sends. A
    /// relaxed REQ drops it, as in libzmq.
    pub(crate) fn has_parts_to_read(&self) -> bool {
        sends_and_receives_in_turn(self.socket_type)
            && !self.rxbuf.lock().unwrap().is_empty()
            && !self.overlay.lock().unwrap().req_relaxed
    }

    /// Drop what a REQ has taken out of its queues: nothing of it is the reply
    /// to the request that it sends now.
    pub(crate) fn drop_taken_replies(&self) {
        if self.socket_type != omq_tokio::SocketType::Req {
            return;
        }
        // Freed without the locks, as the buffers can belong to Python.
        let parts = std::mem::take(&mut *self.rxbuf.lock().unwrap());
        let messages = std::mem::take(&mut *self.rxmsgs.lock().unwrap());
        drop((parts, messages));
    }

    /// Whether a REQ or REP has to send before it receives.
    pub(crate) fn sends_next(&self) -> bool {
        if !sends_and_receives_in_turn(self.socket_type) {
            return false;
        }
        if let Some(state) = self.materialized.read().as_ref().filter(|m| m.is_current()) {
            return sends_next(&state.socket);
        }
        let socket = self.blocking_socket_in_use();
        socket.is_some_and(|socket| sends_next(socket.as_ref()))
    }

    /// The blocking socket if there is something to poll: it is built, or a
    /// forked child has to build it again. A poll that looked and did not wait
    /// would otherwise fix the options before the first bind or connect.
    pub(crate) fn blocking_socket_in_use(&self) -> Option<omq_tokio::blocking::Socket> {
        let fork_gen = fork_gen();
        if let Some(built) = self.blocking_materialized.read().as_ref()
            && built.fork_gen == fork_gen
        {
            return Some(built.socket.clone_shared());
        }
        if self.endpoints.lock().unwrap().is_empty() {
            return None;
        }
        self.ensure_blocking_socket().ok()
    }

    pub fn materialize_blocking(&self) -> PyResult<()> {
        if self.is_closed() {
            return Err(map_err(omq_proto::error::Error::Closed));
        }
        let fork_gen = fork_gen();
        if self
            .blocking_materialized
            .read()
            .as_ref()
            .is_some_and(|m| m.fork_gen == fork_gen)
        {
            return Ok(());
        }
        let mut slot = self.blocking_materialized.write();
        if slot.as_ref().is_some_and(|m| m.fork_gen == fork_gen) {
            return Ok(());
        }
        // close() came first, and nobody would close another backend.
        if self.is_closed() {
            return Err(map_err(PError::Closed));
        }
        // The inherited blocking socket owns the parent's runtime. Dropping
        // it after fork would try to join threads that do not exist here.
        if let Some(stale) = slot.take() {
            std::mem::forget(stale);
        }
        let opts = self.backend_options()?;
        let socket = self.ctx.materialize_blocking(self.socket_type, opts)?;
        self.apply_rules(socket.as_ref());
        if let Some(fd) = self.blocking_fd() {
            fd.attach(&socket);
        }
        // Subscribe before the endpoints, so no peer misses a prefix.
        let topics = self.topics.lock().unwrap().clone();
        let endpoints = self.endpoints.lock().unwrap().clone();
        detached(|| {
            topics.replay_blocking(&socket)?;
            for (endpoint, is_bind) in endpoints {
                if is_bind {
                    socket.bind(endpoint)?;
                } else {
                    socket.connect(endpoint)?;
                }
            }
            Ok(())
        })
        .map_err(map_err)?;
        *slot = Some(BlockingMaterialized { fork_gen, socket });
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
        if self.is_closed() {
            return Err(map_err(PError::Closed));
        }

        py.detach(|| {
            // Lock order: setter, async slot, blocking slot, overlay, as in
            // materialization and set_plain_auth. Held slots keep a new
            // backend from taking the overlay before it changes.
            let _setter = self.ip_allowlist_setter.lock().unwrap();
            let fork_gen = fork_gen();
            let materialized = self.materialized.read();
            let blocking = self.blocking_materialized.read();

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
        // Another thread may close the socket at any time.
        let slot = self.blocking_materialized.read();
        let built = slot.as_ref().ok_or_else(|| map_err(PError::Closed))?;
        Ok(built.socket.clone_shared())
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed) || self.ctx.is_terminated()
    }

    /// Whether an open socket has no backend yet, so nothing can be queued.
    pub fn is_unbuilt(&self) -> bool {
        self.blocking_materialized.read().is_none() && !self.is_closed()
    }

    /// The state behind `FD`, once the option was read. A forked child has
    /// its own: the parent still waits on the inherited one.
    pub fn blocking_fd(&self) -> Option<Arc<SocketFd>> {
        let fork_gen = fork_gen();
        let fd = self.fd.lock().unwrap();
        fd.as_ref().filter(|fd| fd.fork_gen == fork_gen).cloned()
    }

    /// The state behind `FD`, and whether this call attached it to a socket.
    /// Does not build the socket: options set after `FD` was read still count.
    pub fn open_blocking_fd(&self) -> PyResult<(Arc<SocketFd>, bool)> {
        // Keeps another thread from building the socket meanwhile.
        let slot = self.blocking_materialized.write();
        if self.is_closed() {
            return Err(map_err(PError::Closed));
        }
        if let Some(fd) = self.blocking_fd() {
            return Ok((fd, false));
        }
        let fork_gen = fork_gen();
        let fd = Arc::new(SocketFd::new(fork_gen));
        let built = slot.as_ref().filter(|m| m.fork_gen == fork_gen);
        if let Some(state) = built {
            fd.attach(&state.socket);
        }
        // Only a fork leaves one here. It belongs to the parent's runtime.
        std::mem::forget(self.fd.lock().unwrap().replace(fd.clone()));
        Ok((fd, built.is_some()))
    }

    /// Whether a change can wait for the first use: this process has not built
    /// the backend whose fork generation is `built`.
    pub(crate) fn unused(&self, built: Option<u32>) -> bool {
        built != Some(fork_gen()) && !self.is_closed()
    }

    /// Return the Arc<Socket> after materializing. Used by dispatch.
    pub fn ensure_socket(&self) -> PyResult<Arc<omq_tokio::Socket>> {
        self.materialize()?;
        let slot = self.materialized.read();
        let built = slot.as_ref().ok_or_else(|| map_err(PError::Closed))?;
        Ok(built.socket.clone())
    }

    /// Push `bytes` onto the SNDMORE buffer. Returns `Some(msg)` if the
    /// caller flushes (non-SNDMORE flag), `None` if buffered.
    pub fn build_or_buffer(&self, bytes: Bytes, flags: i32) -> Option<omq_tokio::Message> {
        let mut buf = self.sndbuf.lock().unwrap();
        let retry = std::mem::take(&mut buf.retry);
        if flags & crate::constants::SNDMORE != 0 {
            let restarted = retry.then(|| std::mem::take(&mut buf.parts));
            buf.parts.push(bytes);
            // Releasing a Python exporter can reenter the socket.
            drop(buf);
            drop(restarted);
            return None;
        }
        if buf.parts.is_empty() {
            Some(omq_tokio::Message::single(bytes))
        } else {
            let parts: Vec<Bytes> = buf.parts.drain(..).chain(std::iter::once(bytes)).collect();
            Some(omq_tokio::Message::multipart(parts))
        }
    }

    /// Give the frames before the final one back to the `SNDMORE` buffer
    /// after `Again`, so that a retry sends the whole message.
    pub fn restage(&self, message: &omq_tokio::Message) {
        // The first frame of a RADIO message is its group.
        if message.len() < 2 || self.socket_type == omq_tokio::SocketType::Radio {
            return;
        }
        let parts = (0..message.len() - 1).filter_map(|index| message.part_bytes(index));
        *self.sndbuf.lock().unwrap() = SendBuffer {
            parts: parts.collect(),
            retry: true,
        };
    }

    /// libzmq applies the high water mark at the first frame of a message, so
    /// `Again` never splits one. Give `Again` here, unless there is space
    /// within `SNDTIMEO`. Call it for `SNDMORE` frames. `build` makes the
    /// socket if there is none yet.
    pub fn admit_first_frame(
        self: &Arc<Self>,
        py: Python<'_>,
        flags: i32,
        build: fn(&Self) -> PyResult<()>,
    ) -> PyResult<()> {
        if !self.starts_message() {
            return Ok(());
        }
        let timeout = if flags & crate::constants::NOBLOCK != 0 {
            Some(Duration::ZERO)
        } else {
            self.overlay.lock().unwrap().sndtimeo
        };
        // Without a timeout the final frame waits as long as it takes.
        let Some(timeout) = timeout else {
            return Ok(());
        };
        build(self)?;
        if poll::send_ready(self) {
            return Ok(());
        }
        let set = PollSet {
            pollout: vec![self.clone()],
            ..PollSet::default()
        };
        interrupt::wait(py, Some(timeout), |timeout| {
            match poll::wait_ready(&set, timeout, None) {
                Ok(ready) if ready.is_empty() => None,
                ready => Some(ready),
            }
        })?
        .ok_or_else(timeout_err)?
        .map(drop)
        .map_err(map_err)
    }

    /// Whether the next frame is the first one, on a socket type that can
    /// only lack space. REQ and REP report a wrong state at the final frame,
    /// and readiness does not tell the two apart.
    fn starts_message(&self) -> bool {
        use omq_tokio::SocketType;
        let buf = self.sndbuf.lock().unwrap();
        (buf.parts.is_empty() || buf.retry)
            && matches!(
                self.socket_type,
                SocketType::Push | SocketType::Dealer | SocketType::Pair
            )
    }

    /// Pop the head of any leftover RCVMORE frames; `Some` when one
    /// exists and the caller should return it instead of pulling from
    /// the recv channel.
    pub fn pop_rxbuf_head(&self) -> Option<Payload> {
        let mut rx = self.rxbuf.lock().unwrap();
        if rx.is_empty() {
            None
        } else {
            Some(rx.remove(0))
        }
    }

    pub fn pop_rxbuf_head_with_more(&self) -> Option<(Payload, bool)> {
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

    pub fn take_rxbuf(&self) -> Vec<Payload> {
        let mut rx = self.rxbuf.lock().unwrap();
        std::mem::take(&mut *rx)
    }

    /// The message's first part. Later parts wait for RCVMORE receives.
    pub fn split_head(&self, msg: omq_tokio::Message) -> (Payload, bool) {
        let mut parts = msg.into_payloads();
        let head = parts.next().unwrap_or_default();
        let rest: Vec<Payload> = parts.collect();
        let more = !rest.is_empty();
        if more {
            *self.rxbuf.lock().unwrap() = rest;
        }
        (head, more)
    }

    /// Drop the materialized state on close. Pumps see Disconnected on
    /// the next op and exit; the registry entry is removed separately.
    pub fn take_materialized(&self) -> Option<Materialized> {
        self.closed.store(true, Ordering::Relaxed);
        let materialized = self.materialized.write().take();
        let fork_gen = fork_gen();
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
        let materialized = self.blocking_materialized.write().take();
        let fork_gen = fork_gen();
        let fd = self.fd.lock().unwrap().take();
        // As the inherited socket, an inherited descriptor stays the parent's.
        std::mem::forget(fd.filter(|fd| fd.fork_gen != fork_gen));
        if materialized
            .as_ref()
            .is_some_and(|state| state.fork_gen != fork_gen)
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

    /// A forked child does not take up an endpoint that the socket has left.
    fn forget_endpoint(&self, left: &omq_tokio::Endpoint, is_bind: bool) {
        let mut endpoints = self.endpoints.lock().unwrap();
        endpoints.retain(|(endpoint, bound)| *bound != is_bind || endpoint != left);
    }

    /// Whether an asyncio socket dials an endpoint.
    pub fn dials(&self) -> bool {
        !self.dialed.lock().unwrap().is_empty()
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
    ) -> PyResult<Self> {
        let (tx, rx) = flume::unbounded();
        let lagged = Arc::new(AtomicU64::new(0));
        let lagged2 = lagged.clone();
        ctx.runtime_handle()?.spawn(async move {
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
        Ok(Self { rx, lagged })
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
        let timeout = u64::try_from(timeout_ms).ok().map(Duration::from_millis);
        let event = interrupt::receive(py, &self.rx, timeout)?;
        match event.flatten() {
            Some(event) => monitor_event_to_dict(py, &event),
            None => Err(timeout_err()),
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
    fn socket_id(&self) -> u64 {
        self.inner.id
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
        let left = ep.clone();
        dispatch::blocking_unit(&self.inner, py, move |s| s.unbind(ep))?;
        self.inner.forget_endpoint(&left, true);
        Ok(())
    }

    fn disconnect(&self, py: Python<'_>, endpoint: &str) -> PyResult<()> {
        let ep = SocketInner::parse_endpoint(endpoint)?;
        let left = ep.clone();
        dispatch::blocking_unit(&self.inner, py, move |s| s.disconnect(ep))?;
        self.inner.forget_endpoint(&left, false);
        Ok(())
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
        let args = SendArgs { flags, copy, track };
        if flags & crate::constants::SNDMORE != 0 {
            self.admit_first_frame(py, flags)?;
        }
        let (message, tracker) = outbound::frame(&self.inner, payload, args)?;
        let Some(message) = message else {
            return Ok(tracker);
        };
        self.send_message(py, message, flags).map_err(|unsent| {
            if let Some(message) = unsent.message {
                self.inner.restage(&message);
            }
            unsent.error
        })?;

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
        let args = SendArgs { flags, copy, track };
        let message = outbound::group_frame(&self.inner, payload, group, args)?;
        self.send_outbound(py, message, flags)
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
        let args = SendArgs { flags, copy, track };
        let message = outbound::routed_frame(&self.inner, payload, routing_id, args)?;
        self.send_outbound(py, message, flags)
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
        let args = SendArgs { flags, copy, track };
        let message = outbound::multipart(&self.inner, parts, args)?;
        self.send_outbound(py, message, flags)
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
        let args = SendArgs { flags, copy, track };
        let message = outbound::group_multipart(&self.inner, parts, group, args)?;
        self.send_outbound(py, message, flags)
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
        let args = SendArgs { flags, copy, track };
        let message = outbound::routed_multipart(parts, routing_id, args)?;
        self.send_outbound(py, message, flags)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, PyBytes>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = self.recv_flagged(py, flags)?;
            let (_, body) = split_dish_message(msg)?;
            return Ok(PyBytes::new(py, body.as_slice()));
        }
        if let Some(head) = self.inner.pop_rxbuf_head() {
            return Ok(PyBytes::new(py, head.as_slice()));
        }
        let msg = self.recv_flagged(py, flags)?;
        let (head, _) = self.inner.split_head(msg);
        Ok(PyBytes::new(py, head.as_slice()))
    }

    #[pyo3(signature = (buffer, nbytes = 0, flags = 0))]
    fn recv_into(
        &self,
        py: Python<'_>,
        buffer: &Bound<'_, PyAny>,
        nbytes: isize,
        flags: i32,
    ) -> PyResult<usize> {
        let target = conversions::RecvTarget::new(buffer, nbytes)?;
        let data = if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = self.recv_flagged(py, flags)?;
            split_dish_message(msg)?.1
        } else if let Some(head) = self.inner.pop_rxbuf_head() {
            head
        } else {
            let msg = self.recv_flagged(py, flags)?;
            self.inner.split_head(msg).0
        };
        target.fill(data.as_slice())
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_frame<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, Frame>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = self.recv_flagged(py, flags)?;
            let (group, body) = split_dish_message(msg)?;
            return Bound::new(
                py,
                Frame::from_payload_more_routing_group(body, false, 0, group),
            );
        }
        if let Some((head, more)) = self.inner.pop_rxbuf_head_with_more() {
            return Bound::new(py, Frame::from_payload_more(head, more));
        }
        let msg = self.recv_flagged(py, flags)?;
        let routing_id = msg.routing_id().unwrap_or(0);
        let (head, more) = self.inner.split_head(msg);
        Bound::new(py, Frame::from_payload_more_routing(head, more, routing_id))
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
        let msg = self.recv_flagged(py, flags)?;
        crate::peer_info::received_from(py, msg, copy)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_multipart<'py>(&self, py: Python<'py>, flags: i32) -> PyResult<Bound<'py, PyList>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = self.recv_flagged(py, flags)?;
            let (_, body) = split_dish_message(msg)?;
            return PyList::new(py, [PyBytes::new(py, body.as_slice())]);
        }
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return PyList::new(py, leftover.iter().map(|b| PyBytes::new(py, b.as_slice())));
        }
        let msg = self.recv_flagged(py, flags)?;
        conversions::parts_to_pylist(py, msg)
    }

    #[pyo3(signature = (flags = 0))]
    fn recv_multipart_frames<'py>(
        &self,
        py: Python<'py>,
        flags: i32,
    ) -> PyResult<Bound<'py, PyList>> {
        if matches!(self.inner.socket_type, omq_tokio::SocketType::Dish) {
            let msg = self.recv_flagged(py, flags)?;
            let (group, body) = split_dish_message(msg)?;
            let frame = Bound::new(
                py,
                Frame::from_payload_more_routing_group(body, false, 0, group),
            )?;
            return PyList::new(py, [frame]);
        }
        let leftover = self.inner.take_rxbuf();
        if !leftover.is_empty() {
            return conversions::frames_to_pylist(py, leftover);
        }
        let msg = self.recv_flagged(py, flags)?;
        conversions::message_to_frame_list(py, msg)
    }

    /// Subscribe the blocking socket, then record the prefix. Building the
    /// socket replays the recorded ones, also after a fork.
    fn subscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let prefix = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        self.inner
            .change_topics_blocking(py, Command::Subscribe(prefix))
    }

    fn unsubscribe(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<()> {
        let prefix = Bytes::copy_from_slice(prefix.extract::<&[u8]>()?);
        self.inner
            .change_topics_blocking(py, Command::Cancel(prefix))
    }

    fn join(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let group = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        self.inner.change_topics_blocking(py, Command::Join(group))
    }

    fn leave(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let group = Bytes::copy_from_slice(group.extract::<&[u8]>()?);
        self.inner.change_topics_blocking(py, Command::Leave(group))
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
        Monitor::from_stream(&self.inner.ctx, stream)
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
        // Both follow the blocking socket, as every other call here does.
        let value = match option {
            crate::constants::FD => fd::open(&self.inner)?,
            crate::constants::EVENTS => fd::events(&self.inner),
            _ => return options::getsockopt(self.inner.as_ref(), py, option),
        };
        Ok(options::int_to_bound(py, i64::from(value)))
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
        let ctx = &self.inner.ctx;
        if let Some(m) = self.inner.take_blocking_materialized() {
            py.detach(|| ctx.close_socket(m.socket.into_async(), None, linger));
        }
        if let Some(m) = self.inner.take_materialized() {
            let dials = self.inner.dials();
            py.detach(|| ctx.destroy_socket(m, dials, linger));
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

/// Why a message was not sent. `Again` hands it back.
struct Unsent {
    error: PyErr,
    message: Option<omq_tokio::Message>,
}

impl From<PyErr> for Unsent {
    fn from(error: PyErr) -> Self {
        Self {
            error,
            message: None,
        }
    }
}

impl From<Unsent> for PyErr {
    fn from(unsent: Unsent) -> Self {
        unsent.error
    }
}

pub(crate) fn sends_and_receives_in_turn(socket_type: omq_tokio::SocketType) -> bool {
    matches!(
        socket_type,
        omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
    )
}

/// Whether a REQ or REP has to send before it receives, as in libzmq.
pub(crate) fn sends_next(socket: &omq_tokio::Socket) -> bool {
    match socket.socket_type() {
        omq_tokio::SocketType::Req => !socket.req_expects_reply(),
        omq_tokio::SocketType::Rep => socket.send_ready(),
        _ => false,
    }
}

/// Fail as pyzmq does if no message can come.
pub(crate) fn check_receivable(
    socket_type: omq_tokio::SocketType,
    socket: Option<&omq_tokio::Socket>,
) -> PyResult<()> {
    use omq_tokio::SocketType;
    match socket_type {
        SocketType::Push | SocketType::Pub | SocketType::Radio | SocketType::Scatter => {
            Err(cannot_recv_err())
        }
        SocketType::Req if socket.is_none_or(sends_next) => Err(no_request_err()),
        SocketType::Rep if socket.is_some_and(sends_next) => Err(no_reply_err()),
        _ => Ok(()),
    }
}

/// Send `msg` once there is space for it. A caller that gives up gets it back.
fn wait_send(
    py: Python<'_>,
    sock: &omq_tokio::blocking::Socket,
    msg: omq_tokio::Message,
    timeout: Option<Duration>,
) -> Result<(), Unsent> {
    let waited = interrupt::wait(py, timeout, |timeout| {
        // A send that times out drops its message.
        let sent = match timeout {
            None => sock.send(msg.clone()),
            Some(timeout) => sock.send_timeout(msg.clone(), timeout),
        };
        (!matches!(sent, Err(PError::Timeout))).then_some(sent)
    });
    match waited {
        Ok(Some(sent)) => sent.map_err(|e| Unsent::from(send_err(sock.socket_type(), e))),
        Ok(None) => Err(Unsent {
            error: timeout_err(),
            message: Some(msg),
        }),
        Err(error) => Err(Unsent {
            error,
            message: Some(msg),
        }),
    }
}

impl Socket {
    fn admit_first_frame(&self, py: Python<'_>, flags: i32) -> PyResult<()> {
        self.inner
            .admit_first_frame(py, flags, SocketInner::materialize_blocking)
            .inspect_err(|_| fd::send_blocked(&self.inner))
    }

    /// Send a built message, if complete, and return its tracker.
    fn send_outbound(
        &self,
        py: Python<'_>,
        (message, tracker): Outbound,
        flags: i32,
    ) -> PyResult<Option<Py<PyAny>>> {
        if let Some(message) = message {
            self.send_message(py, message, flags)?;
        }

        Ok(tracker)
    }

    fn send_message(
        &self,
        py: Python<'_>,
        msg: omq_tokio::Message,
        flags: i32,
    ) -> Result<(), Unsent> {
        if self.inner.has_parts_to_read() {
            let error =
                PError::Protocol("receive remaining multipart frames before sending".into());
            return Err(Unsent::from(send_err(self.inner.socket_type, error)));
        }
        let no_block = flags & crate::constants::NOBLOCK != 0;
        let sock = self.inner.ensure_blocking_socket()?;
        let timeout = self.inner.overlay.lock().unwrap().sndtimeo;
        if sock.as_ref().req_admits_request() {
            self.inner.drop_taken_replies();
        }
        let result = match sock.try_send(msg) {
            Ok(()) => {
                fd::sent(&self.inner);
                return Ok(());
            }
            Err(TrySendError::Closed) => Err(Unsent::from(map_err(PError::Closed))),
            Err(TrySendError::Error(e)) => Err(Unsent::from(send_err(self.inner.socket_type, e))),
            Err(TrySendError::Full(msg)) if no_block => Err(Unsent {
                error: timeout_err(),
                message: Some(msg),
            }),
            Err(TrySendError::Full(msg)) => wait_send(py, &sock, msg, timeout),
        };
        if result.is_err() {
            fd::send_blocked(&self.inner);
        }
        result
    }

    /// The socket for a receive, unless it is a REP that owes a reply. The
    /// request that waits is for the receive after that.
    fn receiving_socket(&self) -> PyResult<omq_tokio::blocking::Socket> {
        let sock = self.inner.ensure_blocking_socket()?;
        if sock.socket_type() == omq_tokio::SocketType::Rep && sends_next(sock.as_ref()) {
            return Err(no_reply_err());
        }
        Ok(sock)
    }

    /// The next message staged by an earlier poll, if it is still valid.
    fn take_staged(&self, sock: &omq_tokio::Socket) -> Option<omq_tokio::Message> {
        let staged = {
            let mut messages = self.inner.rxmsgs.lock().unwrap();
            if messages.is_empty() {
                return None;
            }
            messages.remove(0)
        };
        sock.prepare_external_recv(staged)
    }

    /// Receive a message, without waiting under `NOBLOCK`.
    fn recv_flagged(&self, py: Python<'_>, flags: i32) -> PyResult<omq_tokio::Message> {
        let mut result = if flags & crate::constants::NOBLOCK != 0 {
            self.try_recv_message()
        } else {
            self.recv_message(py)
        };
        if result.is_err()
            && let Some(msg) = fd::recv_blocked(&self.inner)
        {
            result = Ok(msg);
        }
        result
    }

    fn recv_message(&self, py: Python<'_>) -> PyResult<omq_tokio::Message> {
        let sock = self.receiving_socket()?;
        if let Some(msg) = self.take_staged(sock.as_ref()) {
            return Ok(msg);
        }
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
        check_receivable(self.inner.socket_type, Some(sock.as_ref()))?;
        let received = interrupt::wait(py, timeout, |timeout| {
            let received = match timeout {
                None => sock.recv(),
                Some(timeout) => sock.recv_timeout(timeout),
            };
            (!matches!(received, Err(PError::Timeout | PError::WouldBlock))).then_some(received)
        })?;
        received.unwrap_or(Err(PError::Timeout)).map_err(map_err)
    }

    fn try_recv_message(&self) -> PyResult<omq_tokio::Message> {
        // Leave later options a chance: they count until the socket is built.
        if self.inner.is_unbuilt() {
            check_receivable(self.inner.socket_type, None)?;
            return Err(timeout_err());
        }
        let sock = self.receiving_socket()?;
        if let Some(msg) = self.take_staged(sock.as_ref()) {
            return Ok(msg);
        }
        sock.try_recv().map_err(|error| {
            match (
                &error,
                check_receivable(self.inner.socket_type, Some(sock.as_ref())),
            ) {
                (PError::WouldBlock, Err(reason)) => reason,
                _ => map_err(error),
            }
        })
    }
}
