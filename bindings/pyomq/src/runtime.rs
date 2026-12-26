//! Per-context tokio runtime on a dedicated background thread.
//!
//! Each `ContextInner` owns an `omq_tokio::Context` which manages
//! the tokio runtime and background thread. `term()` shuts it down
//! (aborts all pumps, drops the handle).
//!
//! Python async wrappers call native try_send and drain external receive sinks
//! directly where eligible. Bounded workers retain pre-ready/backpressured
//! sends and fallback receives. Synchronous wrappers use the native blocking
//! API. Driver tasks and control operations still run on the context runtime.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use omq_proto::error::Error as PError;
use omq_tokio::Socket as InnerSocket;
use pyo3::prelude::*;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::linger::{LingerGuard, Lingering, Relay};
use crate::notify::ReadinessSignal;
use crate::slot::detached;

struct RuntimeState {
    pid: u32,
    ctx: omq_tokio::Context,
    /// `None` if no PyOMQ context owns the runtime.
    lingering: Option<Arc<Lingering>>,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

static GLOBAL_RECV_SIGNAL: Mutex<Option<(u32, Arc<ReadinessSignal>)>> = Mutex::new(None);

/// Process-global recv signal for `wait_any`. Recv pumps from all
/// contexts signal this after pushing a message; `wait_any` parks on it.
/// Recreated after fork (PID guard).
pub(crate) fn global_recv_signal() -> Arc<ReadinessSignal> {
    let mut guard = GLOBAL_RECV_SIGNAL.lock().unwrap();
    let pid = std::process::id();
    if let Some((cached_pid, signal)) = guard.as_ref()
        && *cached_pid == pid
    {
        return signal.clone();
    }
    let signal = Arc::new(ReadinessSignal::new());
    *guard = Some((pid, signal.clone()));
    signal
}

/// Allocate the next socket id. Strictly monotonic; never recycled.
fn next_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) struct ContextInner {
    io_threads: usize,
    state: Mutex<Option<RuntimeState>>,
    terminated: AtomicBool,
    owns_runtime: bool,
}

impl ContextInner {
    pub fn new(io_threads: usize) -> Arc<Self> {
        Arc::new(Self {
            io_threads: io_threads.max(1),
            state: Mutex::new(None),
            terminated: AtomicBool::new(false),
            owns_runtime: true,
        })
    }

    pub fn from_shared_context(ctx: omq_tokio::Context) -> Arc<Self> {
        let io_threads = ctx.io_threads().max(1);
        let lingering = Lingering::of_shared(ctx.share_key());
        Arc::new(Self {
            io_threads,
            state: Mutex::new(Some(RuntimeState {
                pid: std::process::id(),
                ctx,
                lingering,
            })),
            terminated: AtomicBool::new(false),
            owns_runtime: false,
        })
    }

    pub fn share_key(&self) -> PyResult<u128> {
        Ok(self.runtime_context()?.share_key())
    }

    pub fn from_share_key(share_key: u128) -> PyResult<Arc<Self>> {
        let ctx = omq_tokio::Context::from_share_key(share_key)
            .ok_or_else(|| crate::error::map_err(PError::Closed))?;
        Ok(Self::from_shared_context(ctx))
    }

    fn ensure_runtime(&self) -> PyResult<Handle> {
        if self.terminated.load(Ordering::Acquire) {
            return Err(crate::error::map_err(PError::Closed));
        }
        let mut guard = self.state.lock().unwrap();
        let pid = std::process::id();
        if let Some(rt) = guard.as_ref()
            && rt.pid == pid
        {
            if rt.ctx.is_terminated() {
                return Err(crate::error::map_err(PError::Closed));
            }
            return Ok(rt.ctx.handle().clone());
        }
        if !self.owns_runtime {
            return Err(crate::error::map_err(PError::Closed));
        }
        let ctx = omq_tokio::Context::with_config(omq_tokio::ContextConfig {
            io_threads: self.io_threads,
        });
        let handle = ctx.handle().clone();
        if let Some(stale) = guard.take() {
            // In a forked child the inherited runtime threads no longer
            // exist. Do not drop the context and try to join them.
            std::mem::forget(stale);
        }
        let lingering = Some(Lingering::of_owner(ctx.share_key()));
        *guard = Some(RuntimeState {
            pid,
            ctx,
            lingering,
        });
        Ok(handle)
    }

    /// Begin to close a socket: the runtime, and what keeps `term()` waiting.
    /// `None` once the runtime has ended.
    pub fn begin_close(&self) -> Option<(Handle, Option<LingerGuard>)> {
        let state = self.state.lock().unwrap();
        let live = state
            .as_ref()
            .filter(|rt| rt.pid == std::process::id() && !rt.ctx.is_terminated())?;
        let guard = live.lingering.as_ref().map(Lingering::begin);
        Some((live.ctx.handle().clone(), guard))
    }

    pub(crate) fn is_terminated(&self) -> bool {
        self.terminated.load(Ordering::Acquire)
            || self
                .state
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|rt| rt.ctx.is_terminated())
    }

    pub fn runtime_handle(&self) -> PyResult<Handle> {
        self.ensure_runtime()
    }

    pub fn runtime_context(&self) -> PyResult<omq_tokio::Context> {
        let _ = self.ensure_runtime()?;
        Ok(self
            .state
            .lock()
            .unwrap()
            .as_ref()
            .expect("runtime initialized")
            .ctx
            .clone())
    }

    /// Build a socket using omq-tokio's native blocking adapter.
    pub fn materialize_blocking(
        &self,
        socket_type: omq_tokio::SocketType,
        options: omq_tokio::Options,
    ) -> PyResult<(u64, omq_tokio::blocking::Socket)> {
        let ctx = self.runtime_context()?;
        let handle = ctx.handle().clone();
        let (otx, orx) = flume::bounded(1);
        handle.spawn(async move {
            let id = next_id();
            let _ = otx.send((id, ctx.blocking_socket_for_libzmq(socket_type, options)));
        });
        // The runtime drops the reply if the context ends meanwhile.
        detached(|| orx.recv()).map_err(|_| crate::error::map_err(PError::Closed))
    }

    /// Run `fut` on the live runtime and wait for it, for callers that
    /// released the GIL. `Closed` if the context ends first.
    pub fn run_detached<F, T>(&self, fut: F) -> Result<T, PError>
    where
        F: Future<Output = Result<T, PError>> + Send + 'static,
        T: Send + 'static,
    {
        let handle = self
            .state
            .lock()
            .unwrap()
            .as_ref()
            .filter(|rt| rt.pid == std::process::id() && !rt.ctx.is_terminated())
            .map(|rt| rt.ctx.handle().clone())
            .ok_or(PError::Closed)?;
        let (otx, orx) = flume::bounded(1);
        handle.spawn(async move {
            let _ = otx.send(fut.await);
        });
        orx.recv().map_err(|_| PError::Closed)?
    }

    /// Build a socket on the tokio thread, spawn per-socket send/recv pumps,
    /// and return the socket Arc and its id.
    #[expect(clippy::type_complexity)]
    pub fn materialize(
        &self,
        socket_type: omq_tokio::SocketType,
        options: omq_tokio::Options,
        send: SendPlumbing,
        recv: RecvPlumbing,
    ) -> PyResult<(
        u64,
        Arc<InnerSocket>,
        JoinHandle<()>,
        Option<JoinHandle<()>>,
    )> {
        let ctx = self.runtime_context()?;
        let handle = ctx.handle().clone();
        let (otx, orx) = flume::bounded(1);
        let recv_all_signal = global_recv_signal();

        handle.spawn(async move {
            let id = next_id();
            let sock = Arc::new(ctx.socket_for_libzmq(socket_type, options, recv.sink_config));

            let send_pump = tokio::spawn(run_send_pump(
                sock.clone(),
                send,
                recv.ready.clone(),
                recv_all_signal.clone(),
            ));
            // The application takes the messages of a conflating socket itself.
            let conflates = sock.latest_waits().is_some();
            let recv_pump = (!conflates).then(|| {
                tokio::spawn(run_recv_pump(
                    sock.clone(),
                    recv.pump_prod,
                    recv.ready,
                    recv.space,
                    recv_all_signal,
                ))
            });

            let _ = otx.send((id, sock, send_pump, recv_pump));
        });

        // The runtime drops the reply if the context ends meanwhile.
        detached(|| orx.recv()).map_err(|_| crate::error::map_err(PError::Closed))
    }

    /// Close an asyncio socket. If the context has ended, its tasks are gone:
    /// just drop the socket.
    pub fn destroy_socket(
        &self,
        materialized: crate::socket::Materialized,
        dials: bool,
        linger: Option<Duration>,
    ) {
        let crate::socket::Materialized {
            socket,
            send_queue,
            send_pump,
            recv_pump,
            recv_wakeup,
            send_wakeup,
            recv_cons,
            recv_space,
            ..
        } = materialized;
        // The queued sends may wait for a peer that waits for us to read. From
        // here on the connections discard their input.
        socket.close_external_recv();
        drop(recv_cons);
        recv_space.notify_changed();
        let tasks = [&recv_pump, &recv_wakeup, &send_wakeup];
        for task in tasks.into_iter().flatten() {
            task.abort();
        }
        send_queue.close();
        let socket = Arc::try_unwrap(socket).unwrap_or_else(|shared| shared.clone_shared());
        let relay = Relay {
            send_queue,
            send_pump,
            recv_pump,
            dials,
        };
        self.close_socket(socket, Some(relay), linger);
    }

    /// Run an async op against a socket, for callers that released the GIL.
    pub fn with_socket<F, Fut, T>(&self, sock: &Arc<InnerSocket>, op: F) -> Result<T, PError>
    where
        F: FnOnce(Arc<InnerSocket>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, PError>> + Send + 'static,
        T: Send + 'static,
    {
        self.run_detached(op(sock.clone()))
    }

    /// Shut down this context's runtime. Waits for closed sockets that still
    /// send, without the GIL. If a signal handler raises, the caller can call
    /// this again.
    pub fn term(&self, py: Python<'_>) -> PyResult<()> {
        self.terminated.store(true, Ordering::Release);
        let state = loop {
            let Some((ctx, lingering)) = self.owned_runtime() else {
                break self.state.lock().unwrap().take();
            };
            // As in libzmq, messages for an inproc name that nobody bound end here.
            ctx.end_inproc_waits();
            crate::interrupt::wait(py, None, |timeout| {
                let timeout = timeout.unwrap_or(Duration::MAX);
                lingering.wait(timeout).then_some(())
            })?;
            let mut state = self.state.lock().unwrap();
            // Another thread may have begun to close a socket meanwhile.
            if lingering.wait(Duration::ZERO) {
                break state.take();
            }
        };
        if let Some(state) = state {
            py.detach(|| self.end_runtime(state));
        }
        Ok(())
    }

    fn owned_runtime(&self) -> Option<(omq_tokio::Context, Arc<Lingering>)> {
        let state = self.state.lock().unwrap();
        let owned = state
            .as_ref()
            .filter(|rt| self.owns_runtime && rt.pid == std::process::id())?;
        Some((owned.ctx.clone(), owned.lingering.clone()?))
    }

    /// Joins the IO threads. One of them may run Python code, so the caller
    /// releases the GIL.
    fn end_runtime(&self, state: RuntimeState) {
        if state.pid != std::process::id() {
            std::mem::forget(state);
        } else if self.owns_runtime {
            state.ctx.term();
        }
    }

    /// Bridge a Rust future to a Python `asyncio.Future`.
    pub fn tokio_future_into_py<'py, F>(
        &self,
        py: Python<'py>,
        fut: F,
    ) -> PyResult<Bound<'py, PyAny>>
    where
        F: Future<Output = PyResult<Py<PyAny>>> + Send + 'static,
    {
        use pyo3::prelude::*;

        let asyncio = py.import("asyncio")?;
        let event_loop = asyncio.call_method0("get_running_loop")?;
        let py_future = event_loop.call_method0("create_future")?;
        let loop_handle: Py<PyAny> = event_loop.clone().unbind().into_any();
        let future_handle: Py<PyAny> = py_future.clone().unbind().into_any();

        self.runtime_handle()?.spawn(async move {
            let result = fut.await;
            Python::attach(|gil| {
                let loop_obj = loop_handle.bind(gil);
                let fut_obj = future_handle.bind(gil);
                let _ = match result {
                    Ok(value) => {
                        let setter = fut_obj.getattr("set_result")?;
                        loop_obj.call_method1("call_soon_threadsafe", (setter, value))
                    }
                    Err(e) => {
                        let setter = fut_obj.getattr("set_exception")?;
                        loop_obj.call_method1("call_soon_threadsafe", (setter, e.into_value(gil)))
                    }
                };
                PyResult::<()>::Ok(())
            })
            .ok();
        });

        Ok(py_future)
    }
}

/// Send plumbing for one socket: the app-facing queue, the pump's consumer,
/// and the writable signal raised when the pump stops.
pub(crate) struct SendPlumbing {
    pub queue: Arc<crate::send::SendQueue>,
    pub pump_cons: yring::AsyncConsumer<omq_tokio::Message>,
    pub ready: Arc<ReadinessSignal>,
}

/// Receive plumbing for one socket: the drivers' direct sink, plus the
/// fallback pump's producer and its readiness and space signals.
pub(crate) struct RecvPlumbing {
    pub sink_config: Option<Arc<omq_tokio::engine::RecvSinkConfig>>,
    pub pump_prod: yring::Producer<omq_tokio::Message>,
    pub ready: Arc<ReadinessSignal>,
    pub space: Arc<omq_tokio::engine::StateSignal>,
}

/// Forward queued app sends to the socket, yielding every 256 messages or
/// 1 MiB so one busy socket cannot hog the runtime.
async fn run_send_pump(
    send_socket: Arc<InnerSocket>,
    send: SendPlumbing,
    send_recv_ready: Arc<ReadinessSignal>,
    send_all_ready: Arc<ReadinessSignal>,
) {
    let SendPlumbing {
        queue: send_queue,
        pump_cons: send_cons,
        ready: send_ready,
    } = send;
    futures::pin_mut!(send_cons);

    let mut count = 0;
    let mut bytes = 0;
    while let Some(message) = futures::StreamExt::next(&mut send_cons).await {
        bytes += message.byte_len();
        count += 1;
        let _ = send_socket.send(message).await;
        send_queue.complete();

        // REQ/REP state flips on send, which can make a waiting recv ready.
        if matches!(
            send_socket.socket_type(),
            omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
        ) {
            send_recv_ready.signal();
            send_all_ready.signal();
        }

        if count >= 256 || bytes >= 1024 * 1024 {
            count = 0;
            bytes = 0;
            tokio::task::yield_now().await;
        }
    }
    send_ready.signal();
}

/// Relay fallback receives into the pump ring, waiting on `recv_space` when
/// it is full. Yields every 256 messages or 1 MiB.
async fn run_recv_pump(
    recv_socket: Arc<InnerSocket>,
    mut recv_prod: yring::Producer<omq_tokio::Message>,
    recv_ready: Arc<ReadinessSignal>,
    recv_space: Arc<omq_tokio::engine::StateSignal>,
    recv_all_signal: Arc<ReadinessSignal>,
) {
    let mut count = 0;
    let mut bytes = 0;
    while let Ok(msg) = recv_socket.recv_for_external_recv().await {
        bytes += msg.byte_len();
        count += 1;
        let mut pending_msg = msg;
        loop {
            match recv_prod.push(pending_msg) {
                Ok(()) => {
                    // Wake readers only on the empty-to-nonempty edge.
                    if matches!(
                        recv_prod.flush_and_check(),
                        yring::FlushResult::Flushed {
                            was_empty: true,
                            ..
                        }
                    ) {
                        recv_ready.signal();
                        recv_all_signal.signal();
                    }
                    break;
                }
                Err(returned) => {
                    pending_msg = returned;
                    // Snapshot the space generation before retrying, so a pop
                    // between the retry and the await still wakes us.
                    let seen = recv_space.generation();
                    let changed = recv_space.changed_after(seen);
                    tokio::pin!(changed);
                    match recv_prod.push(pending_msg) {
                        Ok(()) => {
                            if matches!(
                                recv_prod.flush_and_check(),
                                yring::FlushResult::Flushed {
                                    was_empty: true,
                                    ..
                                }
                            ) {
                                recv_ready.signal();
                                recv_all_signal.signal();
                            }
                            break;
                        }
                        Err(returned2) => {
                            pending_msg = returned2;
                            changed.await;
                        }
                    }
                }
            }
        }

        if count >= 256 || bytes >= 1024 * 1024 {
            count = 0;
            bytes = 0;
            tokio::task::yield_now().await;
        }
    }
}

impl Drop for ContextInner {
    fn drop(&mut self) {
        let owned = self.owned_runtime();
        let Some(state) = self.state.get_mut().unwrap().take() else {
            return;
        };
        match owned {
            // No `term()` waits for the closed sockets. Whoever dropped the
            // last reference should not either.
            Some((ctx, lingering)) if !lingering.wait(Duration::ZERO) => {
                std::thread::spawn(move || {
                    ctx.end_inproc_waits();
                    lingering.wait(Duration::MAX);
                    ctx.term();
                });
            }
            _ => detached(|| self.end_runtime(state)),
        }
    }
}

/// Run a proxy until its control socket or the context ends it, or a signal
/// handler raises.
pub fn proxy_handles(
    py: Python<'_>,
    ctx: &ContextInner,
    [frontend, backend]: [omq_tokio::blocking::Socket; 2],
    capture: Option<omq_tokio::blocking::Socket>,
    control: Option<omq_tokio::blocking::Socket>,
) -> PyResult<()> {
    let mut proxy = omq_tokio::Proxy::new(frontend.into_async(), backend.into_async());
    if let Some(capture) = capture {
        proxy = proxy.capture(capture.into_async());
    }
    if let Some(control) = control {
        proxy = proxy.control(control.into_async());
    }
    let (ended_tx, ended_rx) = flume::bounded(1);
    let task = ctx.runtime_handle()?.spawn(async move {
        let _ = ended_tx.send(proxy.run().await);
    });

    let ended = crate::interrupt::receive(py, &ended_rx, None);
    if ended.is_err() {
        // The caller may use the sockets again. Wait until the proxy is gone.
        task.abort();
        detached(|| ended_rx.recv().ok());
    }
    match ended?.flatten() {
        Some(Ok(omq_tokio::ProxyExit::Terminated)) => Ok(()),
        Some(Ok(omq_tokio::ProxyExit::Closed)) | None => Err(crate::error::map_err(PError::Closed)),
        Some(Err(error)) => Err(crate::error::map_err(error)),
    }
}
