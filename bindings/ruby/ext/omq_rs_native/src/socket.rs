use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use bytes::Bytes;
use rb_sys::{VALUE, rb_data_type_struct__bindgen_ty_1, rb_data_type_t, size_t};

use crate::error::map_err;
use crate::notify::{PipeNotify, Signals};
use crate::rb::{self, RbResult, RubyErr};
use crate::runtime::{self, Materialized};

/// Slots a send queue starts with. It grows to its HWM under backlog.
const INITIAL_SLOTS: usize = 1024;

static IO_THREADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

pub fn set_io_threads(n: usize) {
    IO_THREADS.store(n, Ordering::Relaxed);
}

pub(crate) fn io_threads() -> usize {
    IO_THREADS.load(Ordering::Relaxed)
}

pub struct RustSocket {
    socket_type: omq_tokio::SocketType,
    options: Mutex<Option<omq_tokio::Options>>,
    materialized: RwLock<Option<Materialized>>,
    /// From the materialization on, until the socket is closed and the last
    /// waiter has left.
    signals: Mutex<Option<Arc<Signals>>>,
    closed: AtomicBool,
    closing: Mutex<Option<Arc<CloseWait>>>,
    linger: Mutex<Option<std::time::Duration>>,
    #[cfg(any(feature = "curve", feature = "plain"))]
    auth_worker: Mutex<Option<crate::auth::AuthWorker>>,
    #[cfg(feature = "plain")]
    plain_auth_configured: AtomicBool,
}

unsafe impl Send for RustSocket {}
unsafe impl Sync for RustSocket {}

struct SocketDataType(rb_data_type_t);

unsafe impl Send for SocketDataType {}
unsafe impl Sync for SocketDataType {}

static RUST_SOCKET_DATA_TYPE: OnceLock<SocketDataType> = OnceLock::new();

fn rust_socket_data_type() -> *const rb_data_type_t {
    let data_type = &RUST_SOCKET_DATA_TYPE
        .get_or_init(|| SocketDataType(make_rust_socket_data_type()))
        .0;
    std::ptr::from_ref(data_type)
}

fn make_rust_socket_data_type() -> rb_data_type_t {
    rb_data_type_t {
        wrap_struct_name: c"omqrs_native_socket".as_ptr(),
        function: rb_data_type_struct__bindgen_ty_1 {
            dmark: Some(rust_socket_mark),
            dfree: Some(rust_socket_free),
            dsize: Some(rust_socket_size),
            dcompact: None,
            reserved: [std::ptr::null_mut(); 1],
        },
        parent: std::ptr::null(),
        data: std::ptr::null_mut(),
        flags: 1,
    }
}

unsafe extern "C" fn rust_socket_mark(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let socket = unsafe { &*ptr.cast::<RustSocket>() };
        #[cfg(any(feature = "curve", feature = "plain"))]
        if let Some(worker) = socket.auth_worker.lock().unwrap().as_ref() {
            unsafe {
                rb_sys::rb_gc_mark(worker.callback());
                rb_sys::rb_gc_mark(worker.thread());
            }
        }
    }));
}

unsafe extern "C" fn rust_socket_free(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }

    let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
        let socket = Box::from_raw(ptr.cast::<RustSocket>());
        // GC calls this. Waiting would release the GVL mid-sweep and let
        // other Ruby threads allocate, so the close lingers on the IO
        // runtime instead.
        if let Some(teardown) = take_for_close(&socket, CloseLinger::Configured) {
            runtime::spawn_destroy_socket(io_threads(), teardown, || {});
        }
        #[cfg(any(feature = "curve", feature = "plain"))]
        if let Some(worker) = socket.auth_worker.lock().unwrap().take() {
            worker.request_stop();
        }
        drop(socket);
    }));
}

unsafe extern "C" fn rust_socket_size(_ptr: *const c_void) -> size_t {
    std::mem::size_of::<RustSocket>() as size_t
}

unsafe fn rust_socket_ref(value: VALUE) -> RbResult<&'static RustSocket> {
    unsafe { rb::typed_data_ref(value, rust_socket_data_type(), "OMQ::Rust::Native::Socket") }
}

fn parse_socket_type(s: &str) -> Result<omq_tokio::SocketType, String> {
    match s {
        "REQ" => Ok(omq_tokio::SocketType::Req),
        "REP" => Ok(omq_tokio::SocketType::Rep),
        "PUB" => Ok(omq_tokio::SocketType::Pub),
        "SUB" => Ok(omq_tokio::SocketType::Sub),
        "XPUB" => Ok(omq_tokio::SocketType::XPub),
        "XSUB" => Ok(omq_tokio::SocketType::XSub),
        "PUSH" => Ok(omq_tokio::SocketType::Push),
        "PULL" => Ok(omq_tokio::SocketType::Pull),
        "DEALER" => Ok(omq_tokio::SocketType::Dealer),
        "ROUTER" => Ok(omq_tokio::SocketType::Router),
        "PAIR" => Ok(omq_tokio::SocketType::Pair),
        "CLIENT" => Ok(omq_tokio::SocketType::Client),
        "SERVER" => Ok(omq_tokio::SocketType::Server),
        "RADIO" => Ok(omq_tokio::SocketType::Radio),
        "DISH" => Ok(omq_tokio::SocketType::Dish),
        "SCATTER" => Ok(omq_tokio::SocketType::Scatter),
        "GATHER" => Ok(omq_tokio::SocketType::Gather),
        "CHANNEL" => Ok(omq_tokio::SocketType::Channel),
        "PEER" => Ok(omq_tokio::SocketType::Peer),
        "STREAM" => Ok(omq_tokio::SocketType::Stream),
        _ => Err(format!("unknown socket type: {s}")),
    }
}

fn rust_socket_new_impl(class: VALUE, type_str: VALUE) -> RbResult<VALUE> {
    let type_str = rb::value_to_string(type_str)?;
    let st = parse_socket_type(&type_str).map_err(RubyErr::arg)?;
    unsafe {
        rb::wrap_typed_data(
            class,
            Box::new(RustSocket {
                socket_type: st,
                options: Mutex::new(None),
                materialized: RwLock::new(None),
                signals: Mutex::new(None),
                closed: AtomicBool::new(false),
                closing: Mutex::new(None),
                linger: Mutex::new(None),
                #[cfg(any(feature = "curve", feature = "plain"))]
                auth_worker: Mutex::new(None),
                #[cfg(feature = "plain")]
                plain_auth_configured: AtomicBool::new(false),
            }),
            rust_socket_data_type(),
        )
    }
}

unsafe extern "C" fn rust_socket_new(class: VALUE, type_str: VALUE) -> VALUE {
    rb::wrap(|| rust_socket_new_impl(class, type_str))
}

fn rust_socket_set_options_impl(rb_self: &RustSocket, hash: VALUE) -> RbResult<()> {
    let opts = crate::options::build_options(hash)?;
    if opts.conflate && !omq_proto::routing::supports_conflate(rb_self.socket_type) {
        return Err(RubyErr::arg(format!(
            "conflate is not supported by {} sockets",
            rb_self.socket_type.as_str()
        )));
    }
    *rb_self.linger.lock().unwrap() = opts.linger;
    *rb_self.options.lock().unwrap() = Some(opts);
    Ok(())
}

unsafe extern "C" fn rust_socket_set_options(rb_self: VALUE, hash: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_set_options_impl(rb_self, hash)?;
        Ok(rb::qnil())
    })
}

#[cfg(any(feature = "curve", feature = "plain"))]
fn replace_auth_worker(
    rb_self: &RustSocket,
    worker: Option<crate::auth::AuthWorker>,
) -> RbResult<()> {
    let previous = std::mem::replace(&mut *rb_self.auth_worker.lock().unwrap(), worker);
    previous.map_or(Ok(()), crate::auth::AuthWorker::stop)
}

#[cfg(feature = "curve")]
fn set_curve_authenticator(
    rb_self: &RustSocket,
    authenticator: Option<omq_proto::Authenticator>,
    mut worker: Option<crate::auth::AuthWorker>,
) -> RbResult<()> {
    if rb_self.materialized.read().unwrap().is_some() {
        if let Some(worker) = worker.take() {
            worker.request_stop();
        }
        return Err(RubyErr::runtime(
            "CURVE authentication must be configured before bind or connect",
        ));
    }

    let mut options_guard = rb_self.options.lock().unwrap();
    let options = options_guard
        .as_mut()
        .ok_or_else(|| RubyErr::runtime("socket options not configured"))?;
    if let omq_proto::MechanismSetup::CurveServer { options, .. } = &mut options.mechanism {
        options.authenticator = authenticator;
    } else {
        drop(options_guard);
        if let Some(worker) = worker.take() {
            worker.request_stop();
        }
        return Err(RubyErr::runtime(
            "CURVE authentication requires a CURVE server socket",
        ));
    }
    drop(options_guard);

    replace_auth_worker(rb_self, worker)
}

#[cfg(feature = "plain")]
fn set_plain_authenticator(
    rb_self: &RustSocket,
    authenticator: omq_proto::Authenticator,
    mut worker: Option<crate::auth::AuthWorker>,
) -> RbResult<()> {
    if rb_self.materialized.read().unwrap().is_some() {
        if let Some(worker) = worker.take() {
            worker.request_stop();
        }
        return Err(RubyErr::runtime(
            "PLAIN authentication must be configured before bind or connect",
        ));
    }

    let mut options_guard = rb_self.options.lock().unwrap();
    let options = options_guard
        .as_mut()
        .ok_or_else(|| RubyErr::runtime("socket options not configured"))?;
    if let omq_proto::MechanismSetup::PlainServer {
        authenticator: configured,
    } = &mut options.mechanism
    {
        *configured = authenticator;
    } else {
        drop(options_guard);
        if let Some(worker) = worker.take() {
            worker.request_stop();
        }
        return Err(RubyErr::runtime(
            "PLAIN authentication requires a PLAIN server socket",
        ));
    }
    drop(options_guard);

    rb_self.plain_auth_configured.store(true, Ordering::Release);
    replace_auth_worker(rb_self, worker)
}

#[cfg(feature = "plain")]
unsafe extern "C" fn rust_socket_set_plain_auth_credentials(
    rb_self: VALUE,
    credentials: VALUE,
) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let count = rb::array_len(credentials)?;
        let mut allowlist = Vec::with_capacity(count);
        for index in 0..count {
            let pair = rb::array_entry(credentials, index)?;
            if rb::array_len(pair)? != 2 {
                return Err(RubyErr::arg(
                    "each PLAIN credential must be a [username, password] pair",
                ));
            }
            let username = rb::value_to_string(rb::array_entry(pair, 0)?)?;
            let password = rb::value_to_string(rb::array_entry(pair, 1)?)?;
            if username.len() > 255
                || password.len() > 255
                || !username.bytes().all(|byte| byte.is_ascii_graphic())
                || !password.bytes().all(|byte| byte.is_ascii_graphic())
            {
                return Err(RubyErr::arg(
                    "PLAIN credentials must contain at most 255 ASCII VCHAR bytes",
                ));
            }
            allowlist.push((username, password));
        }
        let authenticator = omq_proto::Authenticator::plain_credentials(allowlist);
        set_plain_authenticator(rb_self, authenticator, None)?;
        Ok(rb::qnil())
    })
}

#[cfg(feature = "plain")]
unsafe extern "C" fn rust_socket_set_plain_auth_callback(rb_self: VALUE, callback: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let (authenticator, worker) = crate::auth::callback(callback)?;
        set_plain_authenticator(rb_self, authenticator, Some(worker))?;
        Ok(rb::qnil())
    })
}

#[cfg(feature = "curve")]
unsafe extern "C" fn rust_socket_set_curve_auth_keys(rb_self: VALUE, keys: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let authenticator = crate::auth::allowed_keys(keys)?;
        set_curve_authenticator(rb_self, Some(authenticator), None)?;
        Ok(rb::qnil())
    })
}

#[cfg(feature = "curve")]
unsafe extern "C" fn rust_socket_set_curve_auth_callback(rb_self: VALUE, callback: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let (authenticator, worker) = crate::auth::callback(callback)?;
        set_curve_authenticator(rb_self, Some(authenticator), Some(worker))?;
        Ok(rb::qnil())
    })
}

#[cfg(feature = "curve")]
unsafe extern "C" fn rust_socket_clear_curve_auth(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        set_curve_authenticator(rb_self, None, None)?;
        Ok(rb::qnil())
    })
}

/// The native socket while it is open. In a forked child, the sockets of the
/// parent count as closed.
fn live(slot: Option<&Materialized>) -> Option<&Materialized> {
    slot.filter(|mat| !mat.is_foreign())
}

fn open(slot: Option<&Materialized>) -> RbResult<&Materialized> {
    live(slot).ok_or_else(|| RubyErr::io("socket closed"))
}

fn rust_socket_materialize_impl(rb_self: &RustSocket) -> RbResult<()> {
    if rust_socket_closed_impl(rb_self) {
        return Err(RubyErr::io("socket closed"));
    }
    #[cfg(any(feature = "curve", feature = "plain"))]
    revive_auth_worker(rb_self)?;
    {
        let slot = rb_self.materialized.read().unwrap();
        if slot.is_some() {
            return Ok(());
        }
    }
    let mut slot = rb_self.materialized.write().unwrap();
    if slot.is_some() {
        return Ok(());
    }

    #[cfg(feature = "plain")]
    ensure_plain_auth_configured(rb_self)?;

    // What can fail comes before the options are gone, so that the program can
    // try again.
    let signals = Arc::new(Signals::new()?);
    let io_context = runtime::ensure_context(io_threads())?;

    let opts = rb_self.options.lock().unwrap().take().unwrap_or_default();
    let materialized = spawn_materialized(&io_context, rb_self.socket_type, opts, signals.clone());
    *rb_self.signals.lock().unwrap() = Some(signals);
    *slot = Some(materialized);
    Ok(())
}

/// A forked child has the callback of an authenticator, but not the thread that
/// calls it.
#[cfg(any(feature = "curve", feature = "plain"))]
fn revive_auth_worker(rb_self: &RustSocket) -> RbResult<()> {
    let callback = rb_self
        .auth_worker
        .lock()
        .unwrap()
        .as_ref()
        .filter(|worker| worker.is_foreign())
        .map(crate::auth::AuthWorker::callback);
    let Some(callback) = callback else {
        return Ok(());
    };

    let (revived, worker) = crate::auth::callback(callback)?;
    match rb_self.options.lock().unwrap().as_mut() {
        #[cfg(feature = "curve")]
        Some(omq_tokio::Options {
            mechanism: omq_proto::MechanismSetup::CurveServer { options, .. },
            ..
        }) => options.authenticator = Some(revived),
        #[cfg(feature = "plain")]
        Some(omq_tokio::Options {
            mechanism: omq_proto::MechanismSetup::PlainServer { authenticator },
            ..
        }) => *authenticator = revived,
        _ => {}
    }
    std::mem::forget(rb_self.auth_worker.lock().unwrap().replace(worker));
    Ok(())
}

/// A PLAIN server without an installed authenticator would reject every
/// client; fail loudly at materialization instead.
#[cfg(feature = "plain")]
fn ensure_plain_auth_configured(rb_self: &RustSocket) -> RbResult<()> {
    let plain_server = rb_self
        .options
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|options| {
            matches!(
                options.mechanism,
                omq_proto::MechanismSetup::PlainServer { .. }
            )
        });
    if plain_server && !rb_self.plain_auth_configured.load(Ordering::Acquire) {
        return Err(RubyErr::runtime(
            "PLAIN server requires explicit authentication via set_plain_auth",
        ));
    }
    Ok(())
}

/// Build the Ruby-facing rings, then create the socket and its pumps on the
/// runtime.
fn spawn_materialized(
    io_context: &(tokio::runtime::Handle, omq_tokio::Context),
    socket_type: omq_tokio::SocketType,
    opts: omq_tokio::Options,
    signals: Arc<Signals>,
) -> Materialized {
    let (send_prod, send_cons) =
        yring::async_spsc_growing(INITIAL_SLOTS, opts.send_queue_capacity());
    let (recv_prod, recv_cons) = omq_tokio::engine::queue_ring(opts.recv_queue_capacity());
    let recv_space = Arc::new(tokio::sync::Notify::new());
    let (monitor_events, monitor_rx) = flume::bounded(64);
    let direct = opts.router_mandatory
        || matches!(
            socket_type,
            omq_tokio::SocketType::Peer | omq_tokio::SocketType::Req
        );
    let routing = direct.then(|| Arc::new(AtomicBool::new(false)));

    let pumps = runtime::PumpChannels {
        send_cons,
        recv_prod,
        recv_space: recv_space.clone(),
        monitor_events,
        routing: routing.clone(),
        signals: signals.clone(),
    };
    let (socket, latest, tasks) = runtime::materialize(io_context, socket_type, opts, pumps);

    Materialized {
        generation: runtime::generation(),
        socket,
        send_prod: Mutex::new(send_prod),
        recv_cons: Mutex::new(recv_cons),
        latest,
        routing,
        signals,
        recv_space,
        monitor_rx,
        tasks,
    }
}

unsafe extern "C" fn rust_socket_materialize(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_materialize_impl(rb_self)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_bind_impl(rb_self: &RustSocket, endpoint: VALUE) -> RbResult<VALUE> {
    let sock = ensure_socket(rb_self)?;
    let endpoint = rb::value_to_string(endpoint)?;
    let ep = omq_tokio::Endpoint::from_str(&endpoint).map_err(map_err)?;
    let endpoint = runtime::spawn_blocking(io_threads(), async move { sock.bind(ep).await })?;
    rb::new_utf8_string(&endpoint.to_string())
}

unsafe extern "C" fn rust_socket_bind(rb_self: VALUE, endpoint: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_bind_impl(rb_self, endpoint)
    })
}

fn rust_socket_connect_impl(rb_self: &RustSocket, endpoint: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let endpoint = rb::value_to_string(endpoint)?;
    let ep = omq_tokio::Endpoint::from_str(&endpoint).map_err(map_err)?;
    runtime::spawn_blocking(io_threads(), async move { sock.connect(ep).await })
}

unsafe extern "C" fn rust_socket_connect(rb_self: VALUE, endpoint: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_connect_impl(rb_self, endpoint)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_disconnect_impl(rb_self: &RustSocket, endpoint: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let endpoint = rb::value_to_string(endpoint)?;
    let ep = omq_tokio::Endpoint::from_str(&endpoint).map_err(map_err)?;
    runtime::spawn_blocking(io_threads(), async move { sock.disconnect(ep).await })
}

unsafe extern "C" fn rust_socket_disconnect(rb_self: VALUE, endpoint: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_disconnect_impl(rb_self, endpoint)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_unbind_impl(rb_self: &RustSocket, endpoint: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let endpoint = rb::value_to_string(endpoint)?;
    let ep = omq_tokio::Endpoint::from_str(&endpoint).map_err(map_err)?;
    runtime::spawn_blocking(io_threads(), async move { sock.unbind(ep).await })
}

unsafe extern "C" fn rust_socket_unbind(rb_self: VALUE, endpoint: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_unbind_impl(rb_self, endpoint)?;
        Ok(rb::qnil())
    })
}

fn peer_info_to_ruby(peer: &omq_tokio::PeerInfo) -> RbResult<VALUE> {
    let hash = rb::hash_new()?;
    rb::hash_aset(
        hash,
        rb::symbol("connection_id")?,
        rb::u64_value(peer.connection_id),
    )?;
    if let Some(address) = peer.peer_address {
        rb::hash_aset(
            hash,
            rb::symbol("peer_address")?,
            rb::new_utf8_string(&address.to_string())?,
        )?;
    }
    if let Some(identity) = &peer.peer_identity {
        rb::hash_aset(
            hash,
            rb::symbol("peer_identity")?,
            rb::new_binary_string(identity)?,
        )?;
    }
    if let Some(socket_type) = peer.peer_properties.socket_type {
        rb::hash_aset(
            hash,
            rb::symbol("socket_type")?,
            rb::symbol(socket_type.as_str().to_ascii_lowercase().as_str())?,
        )?;
    }

    let version = rb::array_new_capa(2)?;
    rb::array_push(version, rb::uint_value(peer.zmtp_version.0.into()))?;
    rb::array_push(version, rb::uint_value(peer.zmtp_version.1.into()))?;
    rb::hash_aset(hash, rb::symbol("zmtp_version")?, version)?;

    let properties = rb::hash_new()?;
    for (name, value) in &peer.peer_properties.other {
        rb::hash_aset(
            properties,
            rb::new_utf8_string(name)?,
            rb::new_binary_string(value)?,
        )?;
    }
    rb::hash_aset(hash, rb::symbol("properties")?, properties)?;
    Ok(hash)
}

fn rust_socket_peer_info_impl(rb_self: &RustSocket, routing_id: VALUE) -> RbResult<VALUE> {
    let sock = ensure_socket(rb_self)?;
    let routing_id = rb::value_to_u32(routing_id)?;
    let peer = runtime::spawn_blocking(
        io_threads(),
        async move { sock.peer_info(routing_id).await },
    )?;
    peer.map_or_else(|| Ok(rb::qnil()), |peer| peer_info_to_ruby(&peer))
}

unsafe extern "C" fn rust_socket_peer_info(rb_self: VALUE, routing_id: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_peer_info_impl(rb_self, routing_id)
    })
}

fn rust_socket_enqueue_send_impl(rb_self: &RustSocket, parts: VALUE) -> RbResult<VALUE> {
    enqueue_message(rb_self, ruby_parts_to_message(parts)?)
}

unsafe extern "C" fn rust_socket_enqueue_send(rb_self: VALUE, parts: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_enqueue_send_impl(rb_self, parts)
    })
}

fn rust_socket_enqueue_send_routed_impl(
    rb_self: &RustSocket,
    parts: VALUE,
    routing_id: VALUE,
) -> RbResult<VALUE> {
    let message = ruby_parts_to_message(parts)?.with_routing_id(rb::value_to_u32(routing_id)?);
    enqueue_message(rb_self, message)
}

unsafe extern "C" fn rust_socket_enqueue_send_routed(
    rb_self: VALUE,
    parts: VALUE,
    routing_id: VALUE,
) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_enqueue_send_routed_impl(rb_self, parts, routing_id)
    })
}

/// The next message from the ring, or from a conflating socket.
fn next_message(
    mat: &Materialized,
    cons: &mut yring::Consumer<omq_tokio::Message>,
) -> Option<omq_tokio::Message> {
    cons.prefetch_and_pop()
        .or_else(|| Some(mat.latest.as_ref()?.try_recv()?.0))
}

fn receive_message(
    mat: &Materialized,
    cons: &mut yring::Consumer<omq_tokio::Message>,
) -> Option<omq_tokio::Message> {
    let mut budget = omq_proto::flow::DrainBudget::WORKER;
    loop {
        let message = if let Some(message) = next_message(mat, cons) {
            message
        } else {
            mat.signals.recv.park_begin();
            let message = next_message(mat, cons)?;
            mat.signals.recv.cancel_park();
            message
        };
        mat.recv_space.notify_one();
        let more = budget.account(message.byte_len());
        if let Some(message) = mat.socket.prepare_external_recv(message) {
            return Some(message);
        }
        if !more {
            mat.signals.recv.force_wake();
            return None;
        }
    }
}

fn rust_socket_try_recv_impl(rb_self: &RustSocket) -> RbResult<VALUE> {
    let mat_guard = rb_self.materialized.read().unwrap();
    let Some(mat) = live(mat_guard.as_ref()) else {
        return Ok(rb::qnil());
    };

    let mut cons = mat.recv_cons.lock().unwrap();
    match receive_message(mat, &mut cons) {
        Some(message) => message_to_ruby_parts(&message),
        None => Ok(rb::qnil()),
    }
}

unsafe extern "C" fn rust_socket_try_recv(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_try_recv_impl(rb_self)
    })
}

/// Whether a message is there for the next `try_recv`.
fn rust_socket_readable_impl(rb_self: &RustSocket) -> bool {
    let mat_guard = rb_self.materialized.read().unwrap();
    live(mat_guard.as_ref()).is_some_and(|mat| {
        !mat.recv_cons.lock().unwrap().is_empty() || mat.socket.latest_waits() == Some(true)
    })
}

unsafe extern "C" fn rust_socket_readable(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rb::bool_value(rust_socket_readable_impl(rb_self)))
    })
}

fn rust_socket_try_recv_routed_impl(rb_self: &RustSocket) -> RbResult<VALUE> {
    let mat_guard = rb_self.materialized.read().unwrap();
    let Some(mat) = live(mat_guard.as_ref()) else {
        return Ok(rb::qnil());
    };

    let mut cons = mat.recv_cons.lock().unwrap();
    match receive_message(mat, &mut cons) {
        Some(message) => routed_message_to_ruby_parts(&message),
        None => Ok(rb::qnil()),
    }
}

unsafe extern "C" fn rust_socket_try_recv_routed(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_try_recv_routed_impl(rb_self)
    })
}

fn rust_socket_try_recv_batch_impl(rb_self: &RustSocket) -> RbResult<VALUE> {
    let mat_guard = rb_self.materialized.read().unwrap();
    let Some(mat) = live(mat_guard.as_ref()) else {
        return Ok(rb::qnil());
    };

    let mut cons = mat.recv_cons.lock().unwrap();
    let one_by_one = mat.latest.is_some()
        || matches!(
            rb_self.socket_type,
            omq_tokio::SocketType::Req | omq_tokio::SocketType::Rep
        );
    if one_by_one {
        let Some(message) = receive_message(mat, &mut cons) else {
            return Ok(rb::qnil());
        };
        let batch = rb::array_new_capa(1)?;
        rb::array_push(batch, message_to_ruby_parts(&message)?)?;
        return Ok(batch);
    }
    let mut count = cons.prefetch();
    if count == 0 {
        mat.signals.recv.park_begin();
        count = cons.prefetch();
        if count == 0 {
            return Ok(rb::qnil());
        }
        mat.signals.recv.cancel_park();
    }

    let batch = rb::array_new_capa(count)?;
    let mut popped = 0usize;
    let mut budget = omq_proto::flow::DrainBudget::WORKER;
    while let Some(msg) = cons.pop() {
        rb::array_push(batch, message_to_ruby_parts(&msg)?)?;
        popped += 1;
        if !budget.account(msg.byte_len()) {
            mat.signals.recv.force_wake();
            break;
        }
    }
    cons.release();

    if popped > 0 {
        mat.recv_space.notify_one();
        Ok(batch)
    } else {
        Ok(rb::qnil())
    }
}

unsafe extern "C" fn rust_socket_try_recv_batch(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_try_recv_batch_impl(rb_self)
    })
}

fn rust_socket_wake_recv_impl(rb_self: &RustSocket) {
    let mat_guard = rb_self.materialized.read().unwrap();
    if let Some(mat) = live(mat_guard.as_ref()) {
        mat.signals.recv.force_wake();
    }
}

unsafe extern "C" fn rust_socket_wake_recv(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_wake_recv_impl(rb_self);
        Ok(rb::qnil())
    })
}

/// Join or leave the waiters for a signal. Returns whether a caller that joined
/// can wait right away, because a signal is still to come. The descriptors stay
/// open for as long as somebody waits, even if the socket is closed meanwhile.
fn rust_socket_waiting_impl(
    rb_self: &RustSocket,
    waiting: VALUE,
    signal: fn(&Signals) -> &PipeNotify,
) -> RbResult<bool> {
    let waiting = rb::value_to_bool(waiting)?;
    let mut slot = rb_self.signals.lock().unwrap();
    let Some(signals) = slot.as_ref() else {
        return Ok(false);
    };
    if waiting {
        return Ok(signal(signals).wait_begin());
    }

    signal(signals).wait_end();
    if rb_self.closed.load(Ordering::Acquire) && !signals.has_waiters() {
        *slot = None;
    }
    Ok(false)
}

/// The caller has to look for a message after joining: the receive pump doesn't
/// use the parking flag.
unsafe extern "C" fn rust_socket_recv_waiting(rb_self: VALUE, waiting: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_waiting_impl(rb_self, waiting, |signals| &signals.recv)?;
        Ok(rb::bool_value(false))
    })
}

unsafe extern "C" fn rust_socket_send_waiting(rb_self: VALUE, waiting: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let slot = rb_self.materialized.read().unwrap();
        // Keeps another sender from cancelling the signal meanwhile.
        let _prod = slot.as_ref().map(|mat| mat.send_prod.lock().unwrap());
        rust_socket_waiting_impl(rb_self, waiting, |signals| &signals.send).map(rb::bool_value)
    })
}

unsafe extern "C" fn rust_socket_monitor_waiting(rb_self: VALUE, waiting: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_waiting_impl(rb_self, waiting, |signals| &signals.monitor)?;
        Ok(rb::bool_value(false))
    })
}

unsafe extern "C" fn rust_socket_peer_waiting(rb_self: VALUE, waiting: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_waiting_impl(rb_self, waiting, |signals| &signals.peer_connected)?;
        Ok(rb::bool_value(false))
    })
}

unsafe extern "C" fn rust_socket_subscriber_waiting(rb_self: VALUE, waiting: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_waiting_impl(rb_self, waiting, |signals| &signals.subscriber_joined)?;
        Ok(rb::bool_value(false))
    })
}

/// The descriptor to wait on for a signal. It is valid while the socket is open
/// and while somebody waits.
fn rust_socket_signal_fd_impl(
    rb_self: &RustSocket,
    signal: fn(&Signals) -> &PipeNotify,
) -> RbResult<VALUE> {
    let slot = rb_self.signals.lock().unwrap();
    let signals = slot.as_ref().ok_or_else(|| RubyErr::io("socket closed"))?;
    let signal = signal(signals);
    signal.park_begin();
    Ok(rb::int_value(signal.read_fd()))
}

unsafe extern "C" fn rust_socket_recv_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.recv)
    })
}

unsafe extern "C" fn rust_socket_send_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.send)
    })
}

unsafe extern "C" fn rust_socket_peer_connected_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.peer_connected)
    })
}

fn rust_socket_has_fired(rb_self: &RustSocket, signal: fn(&Signals) -> &PipeNotify) -> VALUE {
    let signals = rb_self.signals.lock().unwrap();
    rb::bool_value(
        signals
            .as_ref()
            .is_some_and(|signals| signal(signals).has_fired()),
    )
}

unsafe extern "C" fn rust_socket_peer_connected(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rust_socket_has_fired(rb_self, |signals| {
            &signals.peer_connected
        }))
    })
}

unsafe extern "C" fn rust_socket_subscriber_joined(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rust_socket_has_fired(rb_self, |signals| {
            &signals.subscriber_joined
        }))
    })
}

unsafe extern "C" fn rust_socket_all_peers_gone_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.all_peers_gone)
    })
}

unsafe extern "C" fn rust_socket_subscriber_joined_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.subscriber_joined)
    })
}

unsafe extern "C" fn rust_socket_monitor_fd(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_signal_fd_impl(rb_self, |signals| &signals.monitor)
    })
}

fn rust_socket_try_recv_monitor_impl(rb_self: &RustSocket) -> RbResult<VALUE> {
    let mat_guard = rb_self.materialized.read().unwrap();
    let Some(mat) = live(mat_guard.as_ref()) else {
        return Ok(rb::qnil());
    };

    match mat.monitor_rx.try_recv() {
        Ok(data) => {
            let hash = rb::hash_new()?;
            rb::hash_aset(hash, rb::symbol("event")?, rb::symbol(data.event_type)?)?;
            if let Some(ep) = data.endpoint {
                rb::hash_aset(hash, rb::symbol("endpoint")?, rb::new_utf8_string(&ep)?)?;
            }
            for (key, value) in &data.detail {
                let value = match value {
                    runtime::MonitorValue::Bytes(value) => rb::new_binary_string(value)?,
                    runtime::MonitorValue::Integer(value) => rb::u64_value(*value),
                    runtime::MonitorValue::Text(value) => rb::new_utf8_string(value)?,
                };
                rb::hash_aset(hash, rb::symbol(key)?, value)?;
            }
            Ok(hash)
        }
        Err(_) => Ok(rb::qnil()),
    }
}

unsafe extern "C" fn rust_socket_try_recv_monitor(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_try_recv_monitor_impl(rb_self)
    })
}

fn rust_socket_subscribe_impl(rb_self: &RustSocket, prefix: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let bytes = Bytes::from(rb::value_to_bytes(prefix)?);
    runtime::spawn_blocking(io_threads(), async move { sock.subscribe(bytes).await })
}

unsafe extern "C" fn rust_socket_subscribe(rb_self: VALUE, prefix: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_subscribe_impl(rb_self, prefix)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_unsubscribe_impl(rb_self: &RustSocket, prefix: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let bytes = Bytes::from(rb::value_to_bytes(prefix)?);
    runtime::spawn_blocking(io_threads(), async move { sock.unsubscribe(bytes).await })
}

unsafe extern "C" fn rust_socket_unsubscribe(rb_self: VALUE, prefix: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_unsubscribe_impl(rb_self, prefix)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_join_impl(rb_self: &RustSocket, group: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let bytes = Bytes::from(rb::value_to_bytes(group)?);
    runtime::spawn_blocking(io_threads(), async move { sock.join(bytes).await })
}

unsafe extern "C" fn rust_socket_join(rb_self: VALUE, group: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_join_impl(rb_self, group)?;
        Ok(rb::qnil())
    })
}

fn rust_socket_leave_impl(rb_self: &RustSocket, group: VALUE) -> RbResult<()> {
    let sock = ensure_socket(rb_self)?;
    let bytes = Bytes::from(rb::value_to_bytes(group)?);
    runtime::spawn_blocking(io_threads(), async move { sock.leave(bytes).await })
}

unsafe extern "C" fn rust_socket_leave(rb_self: VALUE, group: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_leave_impl(rb_self, group)?;
        Ok(rb::qnil())
    })
}

/// A close running on the IO runtime. Its pipe turns readable once the
/// socket is closed.
struct CloseWait {
    notify: PipeNotify,
    done: AtomicBool,
}

/// Marks a close done when dropped, so a close task that never finishes
/// still wakes the waiter.
struct CloseSignal(Arc<CloseWait>);

impl Drop for CloseSignal {
    fn drop(&mut self) {
        self.0.done.store(true, Ordering::Release);
        self.0.notify.force_wake();
    }
}

/// Forget the socket if it belongs to a parent process. The pipes are shared,
/// so that waking somebody here would wake the parent.
fn disown(rb_self: &RustSocket) -> bool {
    let foreign = |mat: &mut Materialized| mat.is_foreign();
    let Some(mat) = rb_self.materialized.write().unwrap().take_if(foreign) else {
        return false;
    };

    std::mem::forget(mat);
    std::mem::forget(rb_self.signals.lock().unwrap().take());
    rb_self.closed.store(true, Ordering::Release);
    true
}

/// Marks the socket closed and takes what closing it needs, waking every
/// waiter.
fn take_for_close(rb_self: &RustSocket, linger: CloseLinger) -> Option<runtime::Teardown> {
    if disown(rb_self) {
        return None;
    }

    // Before the waiters wake, so that they see it.
    rb_self.closed.store(true, Ordering::Release);
    let m = rb_self.materialized.write().unwrap().take()?;
    m.signals.wake_all();
    let mut signals = rb_self.signals.lock().unwrap();
    if !m.signals.has_waiters() {
        *signals = None;
    }
    drop(signals);
    Some(runtime::Teardown {
        sock: m.socket,
        send_prod: m.send_prod,
        tasks: m.tasks,
        linger: match linger {
            CloseLinger::Configured => *rb_self.linger.lock().unwrap(),
            CloseLinger::Override(linger) => linger,
        },
    })
}

fn stop_auth_worker(rb_self: &RustSocket) -> RbResult<()> {
    #[cfg(any(feature = "curve", feature = "plain"))]
    replace_auth_worker(rb_self, None)?;
    #[cfg(not(any(feature = "curve", feature = "plain")))]
    let _ = rb_self;
    Ok(())
}

/// The linger one close uses.
#[derive(Clone, Copy)]
enum CloseLinger {
    /// The socket's configured linger.
    Configured,
    /// This linger instead; `None` waits forever.
    Override(Option<std::time::Duration>),
}

/// A per-close linger from Ruby: nil keeps the configured one.
fn close_linger(value: VALUE) -> RbResult<CloseLinger> {
    if value == rb::qnil() {
        return Ok(CloseLinger::Configured);
    }

    let linger = crate::options::linger_from_seconds(rb::value_to_f64(value)?)?;
    Ok(CloseLinger::Override(linger))
}

unsafe extern "C" fn rust_socket_close(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        if let Some(teardown) = take_for_close(rb_self, CloseLinger::Configured) {
            runtime::destroy_socket(io_threads(), teardown)?;
        }
        stop_auth_worker(rb_self)?;
        Ok(rb::qnil())
    })
}

/// Starts closing the socket on the IO runtime and returns the read end of
/// a pipe that turns readable once it is closed, or nil when there is
/// nothing to wait for. Ruby waits on the pipe through the fiber scheduler,
/// so peers on the same thread keep running while the close lingers.
/// `linger` overrides the configured linger for this close.
fn rust_socket_close_start_impl(rb_self: &RustSocket, linger: CloseLinger) -> RbResult<VALUE> {
    let Some(teardown) = take_for_close(rb_self, linger) else {
        stop_auth_worker(rb_self)?;
        return Ok(rb::qnil());
    };

    let Ok(notify) = PipeNotify::new() else {
        // Out of descriptors. This is how the program gets some back.
        runtime::destroy_socket(io_threads(), teardown)?;
        stop_auth_worker(rb_self)?;
        return Ok(rb::qnil());
    };

    let wait = Arc::new(CloseWait {
        notify,
        done: AtomicBool::new(false),
    });
    let fd = wait.notify.read_fd();
    *rb_self.closing.lock().unwrap() = Some(Arc::clone(&wait));

    let signal = CloseSignal(wait);
    runtime::spawn_destroy_socket(io_threads(), teardown, move || drop(signal));

    // An exception that ends this wait does not stop the close.
    stop_auth_worker(rb_self)?;
    Ok(rb::int_value(fd))
}

unsafe extern "C" fn rust_socket_close_start(rb_self: VALUE, linger: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        let linger = close_linger(linger)?;
        rust_socket_close_start_impl(rb_self, linger)
    })
}

/// Reports whether a close started by `close_start` has finished. When it
/// has, releases its pipe.
fn rust_socket_close_done_impl(rb_self: &RustSocket) -> bool {
    let mut closing = rb_self.closing.lock().unwrap();
    let done = closing
        .as_ref()
        .is_none_or(|wait| wait.done.load(Ordering::Acquire));
    if done {
        closing.take();
    }
    done
}

unsafe extern "C" fn rust_socket_close_done(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rb::bool_value(rust_socket_close_done_impl(rb_self)))
    })
}

fn rust_socket_closed_impl(rb_self: &RustSocket) -> bool {
    rb_self.closed.load(Ordering::Acquire)
        || rb_self
            .materialized
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(Materialized::is_foreign)
}

unsafe extern "C" fn rust_socket_closed(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rb::bool_value(rust_socket_closed_impl(rb_self)))
    })
}

fn rust_socket_type_name_impl(rb_self: &RustSocket) -> RbResult<VALUE> {
    rb::new_utf8_string(rb_self.socket_type.as_str())
}

unsafe extern "C" fn rust_socket_type_name(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        rust_socket_type_name_impl(rb_self)
    })
}

fn ensure_socket(rb_self: &RustSocket) -> RbResult<Arc<omq_tokio::Socket>> {
    let slot = rb_self.materialized.read().unwrap();
    Ok(open(slot.as_ref())?.socket.clone())
}

fn ruby_parts_to_message(parts: VALUE) -> RbResult<omq_tokio::Message> {
    let len = rb::array_len(parts)?;
    if len == 1 {
        let part = rb::array_entry(parts, 0)?;
        let data = rb::value_to_bytes(part)?;
        Ok(omq_tokio::Message::from_slice(&data))
    } else {
        let mut frames: Vec<Bytes> = Vec::with_capacity(len);
        for i in 0..len {
            let part = rb::array_entry(parts, i)?;
            let data = rb::value_to_bytes(part)?;
            frames.push(Bytes::from(data));
        }
        Ok(omq_tokio::Message::multipart(frames))
    }
}

/// An XSUB sends subscriptions.
fn can_send(socket_type: omq_tokio::SocketType) -> bool {
    use omq_proto::routing::{SendCategory, send_category};

    socket_type == omq_tokio::SocketType::XSub || send_category(socket_type) != SendCategory::None
}

/// Whether a message waits for room on a socket that [`send_routed`] serves.
fn rust_socket_send_queued_impl(rb_self: &RustSocket) -> bool {
    let mat_guard = rb_self.materialized.read().unwrap();
    live(mat_guard.as_ref())
        .and_then(|mat| mat.routing.as_ref())
        .is_some_and(|waits| waits.load(Ordering::Acquire))
}

unsafe extern "C" fn rust_socket_send_queued(rb_self: VALUE) -> VALUE {
    rb::wrap(|| {
        let rb_self = unsafe { rust_socket_ref(rb_self)? };
        Ok(rb::bool_value(rust_socket_send_queued_impl(rb_self)))
    })
}

/// Send without the queue, to learn whether there is a way to the peer, or
/// whether a request is still open. Only a message that has to wait for room goes
/// through the queue.
fn send_routed(mat: &Materialized, waits: &AtomicBool, msg: omq_tokio::Message) -> RbResult<VALUE> {
    let mut prod = mat.send_prod.lock().unwrap();
    if waits.load(Ordering::Acquire) {
        mat.signals.send.park_begin();
        if waits.load(Ordering::Acquire) {
            return rb::symbol("full");
        }
        mat.signals.send.cancel_park();
    }

    match mat.socket.try_send(msg) {
        Ok(()) => rb::symbol("ok"),
        Err(omq_tokio::TrySendError::Full(msg)) => {
            waits.store(true, Ordering::Release);
            // The pump has taken the one before, so this one fits.
            let queued = prod.push(msg);
            debug_assert!(queued.is_ok());
            prod.flush();
            rb::symbol("ok")
        }
        Err(omq_tokio::TrySendError::Error(error)) => Err(map_err(error)),
        Err(omq_tokio::TrySendError::Closed) => Err(map_err(omq_tokio::Error::Closed)),
    }
}

fn enqueue_message(rb_self: &RustSocket, msg: omq_tokio::Message) -> RbResult<VALUE> {
    let mat_guard = rb_self.materialized.read().unwrap();
    let mat = open(mat_guard.as_ref())?;

    if rb_self.socket_type == omq_tokio::SocketType::Rep {
        // Answer the request before Ruby can receive another one. The send pump
        // would claim the route too late. A reply never waits for its client.
        return match mat.socket.try_send(msg) {
            Ok(()) | Err(omq_tokio::TrySendError::Full(_)) => rb::symbol("ok"),
            Err(omq_tokio::TrySendError::Error(error)) => Err(map_err(error)),
            Err(omq_tokio::TrySendError::Closed) => Err(map_err(omq_tokio::Error::Closed)),
        };
    }

    if let Some(waits) = &mat.routing {
        return send_routed(mat, waits, msg);
    }
    if !can_send(rb_self.socket_type) {
        return Err(RubyErr::runtime(format!(
            "{} sockets cannot send",
            rb_self.socket_type.as_str()
        )));
    }

    let mut prod = mat.send_prod.lock().unwrap();
    let returned = match prod.push(msg) {
        Ok(()) => {
            prod.flush();
            return rb::symbol("ok");
        }
        Err(returned) => returned,
    };
    prod.flush();
    let returned = match prod.push(returned) {
        Ok(()) => {
            prod.flush();
            return rb::symbol("ok");
        }
        Err(returned) => returned,
    };

    mat.signals.send.park_begin();
    match prod.push(returned) {
        Ok(()) => {
            mat.signals.send.cancel_park();
            prod.flush();
            rb::symbol("ok")
        }
        Err(_) => rb::symbol("full"),
    }
}

fn message_to_ruby_parts(msg: &omq_tokio::Message) -> RbResult<VALUE> {
    let arr = rb::array_new()?;
    for part in msg {
        let s = rb::new_binary_string(&part)?;
        rb::array_push(arr, s)?;
    }
    Ok(arr)
}

fn routed_message_to_ruby_parts(msg: &omq_tokio::Message) -> RbResult<VALUE> {
    let routing_id = msg
        .routing_id()
        .ok_or_else(|| RubyErr::runtime("received message has no routing ID"))?;
    let arr = rb::array_new_capa(msg.len() + 1)?;
    rb::array_push(arr, rb::uint_value(routing_id))?;
    for part in msg {
        rb::array_push(arr, rb::new_binary_string(&part)?)?;
    }
    Ok(arr)
}

pub fn register(native: VALUE) -> RbResult<()> {
    let class = unsafe { rb::define_class_under(native, c"Socket", rb_sys::rb_cObject)? };

    unsafe {
        rb::undef_alloc_func(class)?;
        rb::define_singleton_method_1(class, c"new", rust_socket_new)?;
        rb::define_method_1(class, c"set_options", rust_socket_set_options)?;
    }

    #[cfg(feature = "curve")]
    register_curve_auth_methods(class)?;
    #[cfg(feature = "plain")]
    register_plain_auth_methods(class)?;
    register_io_methods(class)?;

    Ok(())
}

#[cfg(feature = "curve")]
fn register_curve_auth_methods(class: VALUE) -> RbResult<()> {
    unsafe {
        rb::define_method_1(
            class,
            c"set_curve_auth_keys",
            rust_socket_set_curve_auth_keys,
        )?;
        rb::define_method_1(
            class,
            c"set_curve_auth_callback",
            rust_socket_set_curve_auth_callback,
        )?;
        rb::define_method_0(class, c"clear_curve_auth", rust_socket_clear_curve_auth)?;
    }
    Ok(())
}

#[cfg(feature = "plain")]
fn register_plain_auth_methods(class: VALUE) -> RbResult<()> {
    unsafe {
        rb::define_method_1(
            class,
            c"set_plain_auth_credentials",
            rust_socket_set_plain_auth_credentials,
        )?;
        rb::define_method_1(
            class,
            c"set_plain_auth_callback",
            rust_socket_set_plain_auth_callback,
        )?;
    }
    Ok(())
}

/// Lifecycle, endpoint, message, readiness fd, and subscription methods.
fn register_io_methods(class: VALUE) -> RbResult<()> {
    unsafe {
        rb::define_method_0(class, c"materialize", rust_socket_materialize)?;
        rb::define_method_1(class, c"bind", rust_socket_bind)?;
        rb::define_method_1(class, c"connect", rust_socket_connect)?;
        rb::define_method_1(class, c"disconnect", rust_socket_disconnect)?;
        rb::define_method_1(class, c"unbind", rust_socket_unbind)?;
        rb::define_method_1(class, c"peer_info", rust_socket_peer_info)?;
        rb::define_method_1(class, c"enqueue_send", rust_socket_enqueue_send)?;
        rb::define_method_2(
            class,
            c"enqueue_send_routed",
            rust_socket_enqueue_send_routed,
        )?;
        rb::define_method_0(class, c"send_queued?", rust_socket_send_queued)?;
        rb::define_method_0(class, c"try_recv", rust_socket_try_recv)?;
        rb::define_method_0(class, c"try_recv_routed", rust_socket_try_recv_routed)?;
        rb::define_method_0(class, c"try_recv_batch", rust_socket_try_recv_batch)?;
        rb::define_method_0(class, c"wake_recv", rust_socket_wake_recv)?;
        rb::define_method_0(class, c"readable?", rust_socket_readable)?;
        rb::define_method_1(class, c"recv_waiting", rust_socket_recv_waiting)?;
        rb::define_method_1(class, c"send_waiting", rust_socket_send_waiting)?;
        rb::define_method_1(class, c"monitor_waiting", rust_socket_monitor_waiting)?;
        rb::define_method_1(class, c"peer_waiting", rust_socket_peer_waiting)?;
        rb::define_method_1(class, c"subscriber_waiting", rust_socket_subscriber_waiting)?;
        rb::define_method_0(class, c"recv_fd", rust_socket_recv_fd)?;
        rb::define_method_0(class, c"send_fd", rust_socket_send_fd)?;
        rb::define_method_0(class, c"peer_connected_fd", rust_socket_peer_connected_fd)?;
        rb::define_method_0(class, c"peer_connected?", rust_socket_peer_connected)?;
        rb::define_method_0(class, c"subscriber_joined?", rust_socket_subscriber_joined)?;
        rb::define_method_0(class, c"all_peers_gone_fd", rust_socket_all_peers_gone_fd)?;
        rb::define_method_0(
            class,
            c"subscriber_joined_fd",
            rust_socket_subscriber_joined_fd,
        )?;
        rb::define_method_0(class, c"monitor_fd", rust_socket_monitor_fd)?;
        rb::define_method_0(class, c"try_recv_monitor", rust_socket_try_recv_monitor)?;
        rb::define_method_1(class, c"subscribe", rust_socket_subscribe)?;
        rb::define_method_1(class, c"unsubscribe", rust_socket_unsubscribe)?;
        rb::define_method_1(class, c"join", rust_socket_join)?;
        rb::define_method_1(class, c"leave", rust_socket_leave)?;
        rb::define_method_0(class, c"close", rust_socket_close)?;
        rb::define_method_1(class, c"close_start", rust_socket_close_start)?;
        rb::define_method_0(class, c"close_done?", rust_socket_close_done)?;
        rb::define_method_0(class, c"closed?", rust_socket_closed)?;
        rb::define_method_0(class, c"socket_type_name", rust_socket_type_name)?;
    }

    Ok(())
}
