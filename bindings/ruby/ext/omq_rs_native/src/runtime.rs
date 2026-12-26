use std::ffi::c_void;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use omq_tokio::Socket as InnerSocket;
use omq_tokio::engine::LatestReceiver;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::error::map_err;
use crate::notify::Signals;
use crate::rb::{self, RbResult, RubyErr};

struct RuntimeState {
    pid: u32,
    handle: Handle,
    /// The `inproc://` names of this process. A forked child starts with none.
    context: omq_tokio::Context,
}

static RUNTIME: Mutex<Option<RuntimeState>> = Mutex::new(None);

/// How many forks lie between this process and the one that loaded the binding.
static GENERATION: AtomicU32 = AtomicU32::new(0);

extern "C" fn count_fork() {
    GENERATION.fetch_add(1, Ordering::Relaxed);
}

/// Notice forks. To be called once.
pub fn watch_forks() {
    unsafe {
        libc::pthread_atfork(None, None, Some(count_fork));
    }
}

/// Changes in a forked child. The IO threads and the threads of the sockets
/// stay with the parent.
pub fn generation() -> u32 {
    GENERATION.load(Ordering::Relaxed)
}

/// The IO threads of this process. A socket that is open keeps them running,
/// so that nothing can fail here.
fn ensure_runtime(io_threads: usize) -> Handle {
    ensure_context(io_threads)
        .expect("omq-rs: the IO threads of an open socket")
        .0
}

/// The IO threads of this process and its inproc names. Fails when the system
/// is short of threads or file descriptors.
pub fn ensure_context(io_threads: usize) -> io::Result<(Handle, omq_tokio::Context)> {
    let mut guard = RUNTIME.lock().unwrap();
    let pid = std::process::id();
    if let Some(ref rt) = *guard
        && rt.pid == pid
    {
        return Ok((rt.handle.clone(), rt.context.clone()));
    }
    let context = if io_threads > 1 {
        start_io_threads(io_threads)?
    } else {
        start_io_thread()?
    };
    let handle = context.handle().clone();
    // Dropping it would wake the IO threads of the parent.
    std::mem::forget(guard.take());
    *guard = Some(RuntimeState {
        pid,
        handle: handle.clone(),
        context: context.clone(),
    });
    Ok((handle, context))
}

/// A single IO thread, which runs until the process ends.
fn start_io_thread() -> io::Result<omq_tokio::Context> {
    let (handle_tx, handle_rx) = flume::bounded::<io::Result<Handle>>(1);
    thread::Builder::new()
        .name("omq-rust-tokio".into())
        .spawn(move || match build_runtime() {
            Ok(runtime) => {
                let _ = handle_tx.send(Ok(runtime.handle().clone()));
                runtime.block_on(std::future::pending::<()>());
            }
            Err(error) => {
                let _ = handle_tx.send(Err(error));
            }
        })?;
    let handle = handle_rx
        .recv()
        .unwrap_or_else(|_| Err(io::Error::other("omq-rs: the IO thread ended")))?;
    let _guard = handle.enter();
    Ok(omq_tokio::Context::current())
}

/// Several IO threads with a runtime each. The workers of a common Tokio runtime
/// sleep in a table of the whole process, which a forked child inherits with
/// entries of threads that it does not have. It crashed or hung on them.
fn start_io_threads(count: usize) -> io::Result<omq_tokio::Context> {
    // The context panics where this fails, and it needs one runtime more.
    let runtimes: Vec<_> = (0..=count)
        .map(|_| build_runtime())
        .collect::<io::Result<_>>()?;
    drop(runtimes);

    let config = omq_tokio::ContextConfig { io_threads: count };
    std::panic::catch_unwind(|| omq_tokio::Context::with_config(config))
        .map_err(|_| io::Error::other("omq-rs: cannot start the IO threads"))
}

fn build_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

/// Wait for a job on the IO threads without the GVL. An exception or a kill
/// from another thread ends the wait, while the job goes on.
fn recv_blocking<T>(job: &flume::Receiver<T>) -> RbResult<T> {
    struct Wait<'a, T> {
        job: &'a flume::Receiver<T>,
        interrupts: flume::Receiver<()>,
        result: Option<Result<T, flume::RecvError>>,
    }

    extern "C" fn wait<T>(data: *mut c_void) -> *mut c_void {
        let wait = unsafe { &mut *data.cast::<Wait<'_, T>>() };
        wait.result = flume::Selector::new()
            .recv(wait.job, Some)
            .recv(&wait.interrupts, |_| None)
            .wait();
        std::ptr::null_mut()
    }

    extern "C" fn interrupt(data: *mut c_void) {
        let _ = unsafe { &*data.cast::<flume::Sender<()>>() }.try_send(());
    }

    let (interrupter, interrupts) = flume::bounded::<()>(1);
    let mut data = Wait {
        job,
        interrupts,
        result: None,
    };
    loop {
        rb::protect_unit(|| unsafe {
            rb_sys::rb_thread_call_without_gvl(
                Some(wait::<T>),
                (&raw mut data).cast::<c_void>(),
                Some(interrupt),
                (&raw const interrupter).cast_mut().cast::<c_void>(),
            );
        })?;
        // Without a result, the interrupt was for a signal handler.
        if let Some(result) = data.result.take() {
            return result.map_err(|_| RubyErr::runtime("omq-rs: the IO threads ended"));
        }
    }
}

pub fn spawn_blocking<F, T>(io_threads: usize, fut: F) -> RbResult<T>
where
    F: Future<Output = omq_tokio::Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let handle = ensure_runtime(io_threads);
    let (otx, orx) = flume::bounded(1);
    handle.spawn(async move {
        let out = fut.await;
        let _ = otx.send(out);
    });

    recv_blocking(&orx)?.map_err(map_err)
}

pub struct Materialized {
    /// See [`generation`].
    pub generation: u32,
    pub socket: Arc<InnerSocket>,

    pub send_prod: Mutex<yring::AsyncProducer<omq_tokio::Message>>,
    pub recv_cons: Mutex<yring::Consumer<omq_tokio::Message>>,
    /// A conflating socket keeps its messages itself, where newer ones replace
    /// them. The ring stays empty.
    pub latest: Option<LatestReceiver>,
    /// On a socket that tells the program when it cannot send a message (PEER,
    /// REQ, and a mandatory ROUTER): whether the send pump has one that waits for
    /// room. The others go straight to the socket.
    pub routing: Option<Arc<AtomicBool>>,
    pub signals: Arc<Signals>,
    pub recv_space: Arc<tokio::sync::Notify>,

    pub monitor: MonitorQueue,
    pub tasks: SocketTasks,
}

impl Materialized {
    /// Whether a parent process opened the socket.
    pub fn is_foreign(&self) -> bool {
        self.generation != generation()
    }
}

#[derive(Clone)]
pub struct MonitorEventData {
    pub event_type: &'static str,
    pub endpoint: Option<String>,
    pub detail: Vec<(&'static str, MonitorValue)>,
}

#[derive(Clone)]
pub enum MonitorValue {
    Bytes(Bytes),
    Integer(u64),
    Text(String),
}

/// Monitor events on their way to Ruby. What finds no room is counted.
#[derive(Clone)]
pub struct MonitorQueue {
    sender: flume::Sender<MonitorEventData>,
    receiver: flume::Receiver<MonitorEventData>,
    lost: Arc<AtomicU64>,
}

impl MonitorQueue {
    pub fn new() -> Self {
        let (sender, receiver) = flume::bounded(64);
        Self {
            sender,
            receiver,
            lost: Arc::new(AtomicU64::new(0)),
        }
    }

    fn push(&self, event: MonitorEventData) {
        // The report of lost events takes their place.
        let lost = self.lost.swap(0, Ordering::Relaxed);
        let room = lost == 0 || self.sender.try_send(lagged_event(lost)).is_ok();
        if !room {
            self.lose(lost + 1);
        } else if self.sender.try_send(event).is_err() {
            self.lose(1);
        }
    }

    fn lose(&self, count: u64) {
        self.lost.fetch_add(count, Ordering::Relaxed);
    }

    pub fn try_recv(&self) -> Option<MonitorEventData> {
        self.receiver.try_recv().ok().or_else(|| {
            let lost = self.lost.swap(0, Ordering::Relaxed);
            (lost > 0).then(|| lagged_event(lost))
        })
    }
}

fn lagged_event(count: u64) -> MonitorEventData {
    MonitorEventData {
        event_type: "lagged",
        endpoint: None,
        detail: vec![("count", MonitorValue::Integer(count))],
    }
}

/// Map a monitor event to the Ruby-facing name, endpoint, and detail pairs.
/// Event kinds this binding does not know map to "unknown".
fn convert_monitor_event(event: &omq_tokio::MonitorEvent) -> MonitorEventData {
    connection_event(event)
        .or_else(|| attempt_event(event))
        .or_else(|| subscription_event(event))
        .unwrap_or_else(|| MonitorEventData {
            event_type: "unknown",
            endpoint: None,
            detail: vec![],
        })
}

/// Listener and connection lifecycle events.
fn connection_event(event: &omq_tokio::MonitorEvent) -> Option<MonitorEventData> {
    use omq_tokio::MonitorEvent::{Accepted, Connected, Disconnected, Listening};

    let data = match event {
        Listening { endpoint } => MonitorEventData {
            event_type: "listening",
            endpoint: Some(endpoint.to_string()),
            detail: vec![],
        },
        Accepted {
            endpoint,
            connection_id,
            ..
        } => MonitorEventData {
            event_type: "accepted",
            endpoint: Some(endpoint.to_string()),
            detail: vec![("connection_id", MonitorValue::Integer(*connection_id))],
        },
        Connected {
            endpoint,
            connection_id,
            ..
        } => MonitorEventData {
            event_type: "connected",
            endpoint: Some(endpoint.to_string()),
            detail: vec![("connection_id", MonitorValue::Integer(*connection_id))],
        },
        Disconnected {
            endpoint,
            peer,
            reason,
        } => MonitorEventData {
            event_type: "disconnected",
            endpoint: Some(endpoint.to_string()),
            detail: vec![
                ("reason", MonitorValue::Text(format!("{reason:?}"))),
                ("connection_id", MonitorValue::Integer(peer.connection_id)),
            ],
        },
        _ => return None,
    };

    Some(data)
}

/// Connect retries and handshake outcomes.
fn attempt_event(event: &omq_tokio::MonitorEvent) -> Option<MonitorEventData> {
    use omq_tokio::MonitorEvent::{ConnectDelayed, HandshakeFailed, HandshakeSucceeded};

    let data = match event {
        HandshakeSucceeded { endpoint, peer } => {
            let mut detail = vec![("connection_id", MonitorValue::Integer(peer.connection_id))];
            if let Some(ref ident) = peer.peer_identity
                && !ident.is_empty()
            {
                detail.push(("peer_identity", MonitorValue::Bytes(ident.clone())));
            }
            MonitorEventData {
                event_type: "handshake_succeeded",
                endpoint: Some(endpoint.to_string()),
                detail,
            }
        }
        HandshakeFailed {
            endpoint, reason, ..
        } => MonitorEventData {
            event_type: "handshake_failed",
            endpoint: Some(endpoint.to_string()),
            detail: vec![("reason", MonitorValue::Text(reason.clone()))],
        },
        ConnectDelayed {
            endpoint,
            retry_in,
            attempt,
        } => MonitorEventData {
            event_type: "connect_delayed",
            endpoint: Some(endpoint.to_string()),
            detail: vec![
                (
                    "interval",
                    MonitorValue::Text(format!("{:.3}", retry_in.as_secs_f64())),
                ),
                ("attempt", MonitorValue::Integer(u64::from(*attempt))),
            ],
        },
        _ => return None,
    };

    Some(data)
}

/// Subscription and group traffic, plus socket close.
fn subscription_event(event: &omq_tokio::MonitorEvent) -> Option<MonitorEventData> {
    use omq_tokio::MonitorEvent::{
        Closed, JoinReceived, LeaveReceived, SubscribeReceived, UnsubscribeReceived,
    };

    let data = match event {
        SubscribeReceived { prefix, .. } => MonitorEventData {
            event_type: "subscribe_received",
            endpoint: None,
            detail: vec![("prefix", MonitorValue::Bytes(prefix.clone()))],
        },
        UnsubscribeReceived { prefix, .. } => MonitorEventData {
            event_type: "unsubscribe_received",
            endpoint: None,
            detail: vec![("prefix", MonitorValue::Bytes(prefix.clone()))],
        },
        JoinReceived { group } => MonitorEventData {
            event_type: "join_received",
            endpoint: None,
            detail: vec![("group", MonitorValue::Bytes(group.clone()))],
        },
        LeaveReceived { group } => MonitorEventData {
            event_type: "leave_received",
            endpoint: None,
            detail: vec![("group", MonitorValue::Bytes(group.clone()))],
        },
        Closed => MonitorEventData {
            event_type: "closed",
            endpoint: None,
            detail: vec![],
        },
        _ => return None,
    };

    Some(data)
}

async fn push_to_ring(
    recv_prod: &mut yring::Producer<omq_tokio::Message>,
    msg: omq_tokio::Message,
    recv_space: &tokio::sync::Notify,
) {
    let mut m = msg;
    loop {
        match recv_prod.push(m) {
            Ok(()) => break,
            Err(returned) => {
                recv_prod.flush();
                m = returned;
                let notified = recv_space.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                match recv_prod.push(m) {
                    Ok(()) => break,
                    Err(r2) => {
                        m = r2;
                        notified.await;
                    }
                }
            }
        }
    }
}

/// Pump ends and wake signals between the Ruby-facing queues and the socket.
pub struct PumpChannels {
    pub send_cons: yring::AsyncConsumer<omq_tokio::Message>,
    pub recv_prod: yring::Producer<omq_tokio::Message>,
    pub recv_space: Arc<tokio::sync::Notify>,
    pub monitor: MonitorQueue,
    /// See [`Materialized::routing`].
    pub routing: Option<Arc<AtomicBool>>,
    pub signals: Arc<Signals>,
}

/// Background tasks owned by one materialized socket.
pub struct SocketTasks {
    /// Not on a REP, whose replies go straight to the socket.
    pub send: Option<JoinHandle<()>>,
    /// Not on a conflating socket.
    pub recv: Option<JoinHandle<()>>,
    pub monitor: JoinHandle<()>,
}

/// Create a socket on the IO threads, and its pumps.
pub fn materialize(
    (handle, context): &(Handle, omq_tokio::Context),
    socket_type: omq_tokio::SocketType,
    options: omq_tokio::Options,
    pumps: PumpChannels,
) -> (Arc<InnerSocket>, Option<LatestReceiver>, SocketTasks) {
    // Construction only spawns tasks. Keep the GVL while the caller holds
    // its materialization lock; waiting without it would let close take
    // the GVL and block on that same lock.
    let _guard = handle.enter();
    let sock = Arc::new(context.socket(socket_type, options));
    let signals = pumps.signals;

    let send_pump = (socket_type != omq_tokio::SocketType::Rep).then(|| {
        tokio::spawn(run_send_pump(
            sock.clone(),
            pumps.send_cons,
            pumps.routing,
            signals.clone(),
        ))
    });
    let latest = sock.latest_receiver({
        let signals = signals.clone();
        Arc::new(move || signals.recv.force_wake())
    });
    let recv_pump = latest.is_none().then(|| {
        tokio::spawn(run_recv_pump(
            sock.clone(),
            pumps.recv_prod,
            signals.clone(),
            pumps.recv_space,
        ))
    });

    // Subscribe here, not inside the task: the broadcast receiver keeps
    // events emitted before the task first runs.
    let stream = sock.monitor();
    let monitor_pump = tokio::spawn(run_monitor_pump(
        sock.clone(),
        stream,
        pumps.monitor,
        signals,
    ));

    let tasks = SocketTasks {
        send: send_pump,
        recv: recv_pump,
        monitor: monitor_pump,
    };
    (sock, latest, tasks)
}

/// Feed queued Ruby sends to the socket with a drain budget.
async fn run_send_pump(
    s: Arc<InnerSocket>,
    mut send_cons: yring::AsyncConsumer<omq_tokio::Message>,
    routing: Option<Arc<AtomicBool>>,
    signals: Arc<Signals>,
) {
    let mut budget = omq_proto::flow::DrainBudget::new(256, 1024 * 1024);
    while let Some(msg) = futures::StreamExt::next(&mut send_cons).await {
        let byte_len = msg.byte_len();
        // Release the ring slot before the send so Ruby can refill while
        // this message is in flight.
        send_cons.release();
        signals.send.notify();
        let _ = s.send(msg).await;
        if let Some(waits) = &routing {
            waits.store(false, Ordering::Release);
            signals.send.notify();
        }
        if !budget.account(byte_len) {
            budget.reset();
            tokio::task::yield_now().await;
        }
    }
    signals.send.notify();
}

/// Move received messages into the Ruby ring in budgeted batches, waking
/// the reader once per batch.
async fn run_recv_pump(
    s: Arc<InnerSocket>,
    mut recv_prod: yring::Producer<omq_tokio::Message>,
    signals: Arc<Signals>,
    rs: Arc<tokio::sync::Notify>,
) {
    loop {
        match s.recv_for_external_recv().await {
            Ok(msg) => {
                let mut budget = omq_proto::flow::DrainBudget::WORKER;
                let mut more = budget.account(msg.byte_len());
                push_to_ring(&mut recv_prod, msg, &rs).await;

                while more && !recv_prod.is_full() {
                    match s.try_recv_for_external_recv() {
                        Ok(msg) => {
                            more = budget.account(msg.byte_len());
                            push_to_ring(&mut recv_prod, msg, &rs).await;
                        }
                        Err(_) => break,
                    }
                }

                recv_prod.flush();
                signals.recv.force_wake();
                if !more {
                    tokio::task::yield_now().await;
                }
            }
            Err(omq_tokio::Error::Closed) => break,
            Err(_) => {}
        }
    }
}

/// Forward monitor events to Ruby and tell of the first peer and subscriber.
async fn run_monitor_pump(
    sock: Arc<InnerSocket>,
    stream: omq_tokio::MonitorStream,
    events: MonitorQueue,
    signals: Arc<Signals>,
) {
    let first_peer = async {
        // Events get lost when they come faster than this task runs, and a
        // STREAM has no handshake to report. The connections always tell.
        if sock.wait_connected(1, Duration::MAX).await.is_ok() {
            signals.peer_connected.fire();
        }
    };
    tokio::join!(
        first_peer,
        forward_monitor_events(&sock, stream, events, &signals)
    );
}

async fn forward_monitor_events(
    sock: &InnerSocket,
    mut stream: omq_tokio::MonitorStream,
    events: MonitorQueue,
    signals: &Signals,
) {
    let mut peer_count: u32 = 0;

    loop {
        match stream.recv().await {
            Ok(event) => {
                match &event {
                    omq_tokio::MonitorEvent::HandshakeSucceeded { .. } => {
                        peer_count += 1;
                        // It may be gone before `first_peer` sees it.
                        if !signals.peer_connected.has_fired() {
                            let _ = sock.connections().await;
                            signals.peer_connected.fire();
                        }
                    }
                    omq_tokio::MonitorEvent::Disconnected { .. } if peer_count > 0 => {
                        peer_count -= 1;
                        if peer_count == 0 {
                            signals.all_peers_gone.force_wake();
                        }
                    }
                    omq_tokio::MonitorEvent::SubscribeReceived { .. }
                    | omq_tokio::MonitorEvent::JoinReceived { .. } => {
                        signals.subscriber_joined.fire();
                    }
                    _ => {}
                }

                events.push(convert_monitor_event(&event));
                signals.monitor.notify();
            }
            Err(omq_tokio::MonitorRecvError::Lagged(count)) => {
                events.lose(count);
                signals.monitor.notify();
                // The first subscription may be among the lost events.
                if sock.wait_subscribed(1, Duration::ZERO).await.is_ok() {
                    signals.subscriber_joined.fire();
                }
            }
            Err(_) => break,
        }
    }
}

/// What closing a socket takes: its native socket, the send side of its
/// binding queue, its pumps, and its linger time.
pub struct Teardown {
    pub sock: Arc<InnerSocket>,
    pub send_prod: Mutex<yring::AsyncProducer<omq_tokio::Message>>,
    pub tasks: SocketTasks,
    pub linger: Option<Duration>,
}

/// Stop the pumps and close the socket, giving queued sends the linger time to
/// flush: at least 10 ms, and any time without a linger. Blocks the calling
/// thread until the socket is closed.
pub fn destroy_socket(io_threads: usize, teardown: Teardown) -> RbResult<()> {
    let (otx, orx) = flume::bounded::<()>(1);
    spawn_destroy_socket(io_threads, teardown, move || {
        let _ = otx.send(());
    });

    recv_blocking(&orx)
}

/// Stop the pumps and close the socket on the IO runtime, as
/// [`destroy_socket`] does, without waiting. `done` runs once the socket is
/// closed.
pub fn spawn_destroy_socket(
    io_threads: usize,
    teardown: Teardown,
    done: impl FnOnce() + Send + 'static,
) {
    let handle = ensure_runtime(io_threads);
    // The queued sends may wait for a peer that waits for us to read. From here
    // on, the connections discard their input.
    teardown.sock.close_external_recv();
    if let Some(recv_pump) = &teardown.tasks.recv {
        recv_pump.abort();
    }
    teardown.tasks.monitor.abort();

    handle.spawn(async move {
        finish_socket(teardown).await;
        done();
    });
}

async fn finish_socket(teardown: Teardown) {
    let Teardown {
        sock,
        send_prod,
        tasks,
        linger,
    } = teardown;
    let started = tokio::time::Instant::now();

    // The pump ends once it has sent what is left in the queue.
    drop(send_prod);
    if let Some(mut send_pump) = tasks.send {
        if let Some(linger) = linger {
            let limit = linger.max(Duration::from_millis(10));
            if tokio::time::timeout(limit, &mut send_pump).await.is_err() {
                send_pump.abort();
                let _ = send_pump.await;
            }
        } else {
            let _ = send_pump.await;
        }
    }

    let linger = linger.map(|linger| linger.saturating_sub(started.elapsed()));
    let sock = Arc::try_unwrap(sock).unwrap_or_else(|sock| (*sock).clone());
    let _ = sock.close_with_linger(linger).await;
}
