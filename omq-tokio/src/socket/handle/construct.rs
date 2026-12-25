use super::close::ReceiveSide;
use super::{Inner, Socket};
use crate::engine::signal::DataSignal;
use crate::routing::{Compatibility, SendStrategy};
use crate::socket::actor::{DriverEnv, HandleLink, HandleShared, SocketDriver, spawn_driver};
use crate::socket::monitor::MonitorPublisher;
use crate::socket::peer_recv::PeerRecvRoutes;
use crate::socket::recv::{
    BlockingRecvWaker, ReceiveHandle, RecvPipeEnds, RecvTuning, SharedRecvPipe, SpscAwareRecv,
    SpscHandles,
};
use crate::transport::inproc::InprocRegistry;
use omq_proto::{
    error::{Error, Result},
    options::Options,
    proto::SocketType,
};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Where a new socket runs: its IO pool and inproc namespace.
pub(crate) struct Placement<'a> {
    pub(crate) io_pool: &'a crate::context::IoPoolHandle,
    pub(crate) inproc_registry: Arc<InprocRegistry>,
    #[cfg(feature = "iroh")]
    pub(crate) iroh_registry: Arc<crate::transport::iroh::Registry>,
}

impl Placement<'_> {
    /// Standalone socket on the current Tokio runtime.
    fn standalone(io_pool: &crate::context::IoPoolHandle) -> Placement<'_> {
        Placement {
            io_pool,
            inproc_registry: crate::transport::inproc::standalone_registry(),
            #[cfg(feature = "iroh")]
            iroh_registry: Arc::new(crate::transport::iroh::Registry::default()),
        }
    }
}

/// How a new socket behaves: an optional caller-provided receive sink and
/// its native or libzmq semantics.
pub(crate) struct Build {
    pub(crate) recv_sink_config: Option<Arc<crate::engine::RecvSinkConfig>>,
    pub(crate) compatibility: Compatibility,
}

impl Build {
    /// Native semantics.
    pub(crate) fn native(recv_sink_config: Option<Arc<crate::engine::RecvSinkConfig>>) -> Self {
        Self {
            recv_sink_config,
            compatibility: Compatibility::Native,
        }
    }
}

impl Socket {
    /// Create a new socket of the given type with the given options. Spawns
    /// the driver task on the current tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if the options are invalid for the protocol or socket type.
    pub fn new(socket_type: SocketType, options: Options) -> Self {
        Self::try_new(socket_type, options).expect("invalid socket options")
    }

    /// Create a socket on the current Tokio runtime.
    ///
    /// # Errors
    /// Returns an error if the options are invalid for the protocol or socket type.
    pub fn try_new(socket_type: SocketType, options: Options) -> Result<Self> {
        Self::try_new_in(
            socket_type,
            options,
            Build::native(None),
            Placement::standalone(&crate::context::IoPoolHandle::none()),
        )
    }

    /// Like [`Socket::new`], but installs a `RecvSinkConfig` that the
    /// actor will use for the first peer's driver (and refill on
    /// disconnect). Used by omq-libzmq to bypass the recv-pump relay.
    pub fn new_with_recv_sink_config(
        socket_type: SocketType,
        options: Options,
        config: Arc<crate::engine::RecvSinkConfig>,
    ) -> Self {
        Self::try_new_with_recv_sink_config(socket_type, options, config)
            .expect("invalid socket options")
    }

    /// Create a socket with a receive sink on the current Tokio runtime.
    ///
    /// The actor uses this sink for the first peer's driver and refills it
    /// after disconnects.
    ///
    /// # Errors
    /// Returns an error if the options are invalid for the protocol or socket type.
    pub fn try_new_with_recv_sink_config(
        socket_type: SocketType,
        options: Options,
        config: Arc<crate::engine::RecvSinkConfig>,
    ) -> Result<Self> {
        Self::try_new_in(
            socket_type,
            options,
            Build::native(Some(config)),
            Placement::standalone(&crate::context::IoPoolHandle::none()),
        )
    }

    /// Create a socket in a context's placement.
    ///
    /// # Panics
    ///
    /// Panics if the options are invalid for the protocol or socket type.
    pub(crate) fn new_in(
        socket_type: SocketType,
        options: Options,
        build: Build,
        placement: Placement<'_>,
    ) -> Self {
        Self::try_new_in(socket_type, options, build, placement).expect("invalid socket options")
    }

    fn try_new_in(
        socket_type: SocketType,
        mut options: Options,
        build: Build,
        placement: Placement<'_>,
    ) -> Result<Self> {
        prepare_options(socket_type, &mut options)?;
        let tuning = recv_tuning(socket_type, &options);

        let cancel = CancellationToken::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(options.send_queue_capacity().max(16));
        let driver_linger = options.linger;
        let monitor = MonitorPublisher::new(options.monitor_capacity);

        let send_strategy = SendStrategy::for_socket_type(socket_type, &options, placement.io_pool)
            .with_compatibility(build.compatibility);
        let send_submitter = send_strategy.submitter();

        if let Some(config) = build.recv_sink_config.as_ref().filter(|_| tuning.one_peer) {
            config.serve_one_peer();
        }

        // A caller-provided sink replaces the native receive fast paths.
        let recv = ReceiveParts::new(socket_type, &options, build.recv_sink_config.is_none());
        let receive_side = ReceiveSide::new(&recv.recv_tx, build.recv_sink_config.clone());
        let shared = HandleShared::new();

        let link = HandleLink {
            cmd_rx,
            recv_tx: recv.recv_tx,
            cancel: cancel.clone(),
            monitor: monitor.clone(),
            spsc: recv.spsc.clone(),
            peer_recv_routes: recv.peer_recv_routes,
            shared: shared.clone(),
        };

        let env = DriverEnv {
            io_pool: placement.io_pool.clone(),
            inproc_registry: placement.inproc_registry,
            #[cfg(feature = "iroh")]
            iroh_registry: placement.iroh_registry,
            recv_sink_config: build.recv_sink_config,
            compatibility: build.compatibility,
        };
        let driver = SocketDriver::new(socket_type, options, send_strategy, link, env);
        #[cfg(feature = "dart")]
        let dart = driver.dart.clone();
        let payload_pools = driver.resources.payload_pools.clone();
        let ended = CancellationToken::new();
        let actor_task = spawn_driver(driver, placement.io_pool, ended.clone().drop_guard());

        Ok(Self {
            send_submitter: send_submitter.clone(),
            receive_handle: recv.receive_handle,
            inner: Arc::new(Inner {
                socket_type,
                payload_pools,
                #[cfg(feature = "dart")]
                dart,
                cmd_tx,
                cancel,
                ended,
                linger: driver_linger,
                recv_rx: SpscAwareRecv::new(recv.ends, recv.spsc, tuning),
                receive_side,
                monitor,
                send_submitter,
                rep_current: Arc::new(Mutex::new(None)),
                shared,
                last_bound_endpoint: RwLock::new(None),
                actor_task: Mutex::new(Some(actor_task)),
            }),
        })
    }
}

/// Receive-side pieces, split between the socket handle and its actor.
struct ReceiveParts {
    /// Actor end of the shared receive pipe.
    recv_tx: Arc<SharedRecvPipe>,
    /// Handle end of the shared receive pipe.
    ends: RecvPipeEnds,
    spsc: SpscHandles,
    receive_handle: ReceiveHandle,
    peer_recv_routes: Option<PeerRecvRoutes>,
}

impl ReceiveParts {
    fn new(socket_type: SocketType, options: &Options, native: bool) -> Self {
        let recv_hwm = options.recv_queue_capacity();
        let blocking_recv_waker = BlockingRecvWaker::new();
        let (recv_tx, consumer, notify, space) =
            crate::socket::recv::recv_pipe(recv_hwm, blocking_recv_waker.clone());

        let mut spsc = recv_handles(socket_type, options, native, blocking_recv_waker);
        let receive_handle = ReceiveHandle::new(space.clone());
        spsc.set_receive_handles(&receive_handle);
        let peer_recv_routes = (socket_type == SocketType::Peer && native)
            .then(|| spsc.init_peer_recv(recv_hwm, options));
        let notes = recv_tx.notes();
        // Neither the queues of a binding nor a fan-in note each receive.
        if native && spsc.fanin.is_none() {
            notes.start();
        }

        Self {
            ends: RecvPipeEnds {
                consumer,
                notify,
                space,
                notes,
            },
            recv_tx,
            spsc,
            receive_handle,
            peer_recv_routes,
        }
    }
}

/// Apply socket-type defaults, then validate.
fn prepare_options(socket_type: SocketType, options: &mut Options) -> Result<()> {
    if socket_type == SocketType::Peer && options.max_message_size.is_none() {
        options.max_message_size = Some(omq_proto::options::DEFAULT_PEER_MAX_BYTES);
    }

    options.validate_socket()?;

    if options.conflate && !crate::routing::supports_conflate(socket_type) {
        return Err(Error::Config(format!(
            "Options::conflate(true) is not supported for socket type {socket_type:?}"
        )));
    }

    Ok(())
}

/// REQ/REP default to the latency profile. Frame transforms (compression)
/// always use the throughput receive path.
fn recv_tuning(socket_type: SocketType, options: &Options) -> RecvTuning {
    RecvTuning {
        // REP admits one complete request per receive call.
        latency_profile: crate::socket::latency_profile(socket_type, options)
            || socket_type == SocketType::Rep,
        batching: options.recv_batching && supports_recv_batching(socket_type),
        one_peer: crate::routing::max_peer_count(socket_type) == Some(1),
        spin: options.recv_spin,
    }
}

fn recv_handles(
    socket_type: SocketType,
    options: &Options,
    native: bool,
    blocking_recv_waker: Arc<crate::socket::recv::BlockingRecvWaker>,
) -> SpscHandles {
    let conflate_recv = options.conflate
        && matches!(
            socket_type,
            SocketType::Pull
                | SocketType::Sub
                | SocketType::XSub
                | SocketType::Dish
                | SocketType::Dealer
                | SocketType::Gather
        );

    let mut spsc = SpscHandles::new(blocking_recv_waker, conflate_recv);
    if supports_recv_batching(socket_type) && !conflate_recv && native {
        let source_aware = matches!(socket_type, SocketType::Pull | SocketType::Gather);
        let constructor = if source_aware {
            crate::socket::fanin::Fanin::new_source_aware
        } else {
            crate::socket::fanin::Fanin::new
        };

        spsc.fanin = Some(constructor(
            options.recv_queue_capacity(),
            // Its own: who finds the queue empty clears the signal, and that
            // must not hide a message in a ring.
            Arc::new(DataSignal::new()),
            spsc.blocking_recv_waker.clone(),
        ));
        spsc.pipe_beside_fanin = socket_type == SocketType::Dish;
    }

    spsc
}

fn supports_recv_batching(t: SocketType) -> bool {
    matches!(
        t,
        SocketType::Pull
            | SocketType::Gather
            | SocketType::Sub
            | SocketType::XSub
            | SocketType::Dish
    )
}

#[cfg(test)]
mod tests;
