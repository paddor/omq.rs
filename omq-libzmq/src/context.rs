//! Context: owns a tokio runtime on a background thread.

use std::ffi::{c_int, c_void};
#[cfg(unix)]
use std::sync::Once;

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use omq_tokio::engine::StateSignal;
use rustc_hash::FxHashMap;
use tokio::runtime::Handle;

use crate::error::c_try;
use crate::notify::{NotifyHandle, PlatformNotifyHandle};
use crate::opts::OptOut;

/// Per-context: lazily-created `omq_tokio::Context` and ZMQ state.
pub(crate) struct OmqContext {
    pub(crate) ctx: OnceLock<omq_tokio::Context>,
    pub terminated: Arc<AtomicBool>,
    shutdown_signal: StateSignal,
    pub socket_count: AtomicI32,
    work_count: AtomicI32,
    /// Wakes a waiting `zmq_ctx_term` when a socket or background work ends.
    term_waiter: Mutex<Option<Arc<PlatformNotifyHandle>>>,
    /// The open sockets by their ID.
    sockets: Mutex<FxHashMap<u64, Weak<crate::socket::OmqSocket>>>,
    pub(crate) options: ContextOptions,
    pub(crate) zap: Arc<crate::zap::ZapService>,
    owns_io_context: bool,
}

/// Values set through `zmq_ctx_set` and `zmq_ctx_set_ext`.
pub(crate) struct ContextOptions {
    pub(crate) configured_io_threads: AtomicI32,
    pub(crate) max_sockets: AtomicI32,
    pub(crate) max_msg_size: AtomicI32,
    pub(crate) ipv6: AtomicBool,
    pub(crate) blocky: AtomicBool,
    pub(crate) zero_copy_recv: AtomicBool,
    thread_name_prefix: Mutex<Option<String>>,
}

impl Default for ContextOptions {
    /// libzmq defaults.
    fn default() -> Self {
        Self {
            configured_io_threads: AtomicI32::new(1),
            max_sockets: AtomicI32::new(1023),
            max_msg_size: AtomicI32::new(i32::MAX),
            ipv6: AtomicBool::new(false),
            blocky: AtomicBool::new(true),
            zero_copy_recv: AtomicBool::new(true),
            thread_name_prefix: Mutex::new(None),
        }
    }
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(unix)]
static PROCESS_GUARDS: Once = Once::new();

#[cfg(unix)]
fn install_process_guards() {
    PROCESS_GUARDS.call_once(|| {
        // Rust binaries ignore SIGPIPE during std startup. C/Lua hosts loading
        // omq-libzmq as a cdylib do not get that guard.
        unsafe {
            libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        }
    });
}

#[cfg(not(unix))]
fn install_process_guards() {}

pub(crate) fn next_socket_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

impl ContextOptions {
    /// Whether `ZMQ_MAX_MSGSZ` forbids a message of this size. Neither 0 nor the
    /// default, the largest value of the option, sets a limit.
    pub(crate) fn refuses_size(&self, bytes: usize) -> bool {
        let max = self.max_msg_size.load(Ordering::Relaxed);
        (1..c_int::MAX).contains(&max) && bytes > max as usize
    }
}

impl OmqContext {
    fn build(io_threads: i32, owns_io_context: bool) -> Self {
        Self {
            ctx: OnceLock::new(),
            terminated: Arc::new(AtomicBool::new(false)),
            shutdown_signal: StateSignal::new(),
            socket_count: AtomicI32::new(0),
            work_count: AtomicI32::new(0),
            term_waiter: Mutex::new(None),
            sockets: Mutex::new(FxHashMap::default()),
            options: ContextOptions {
                configured_io_threads: AtomicI32::new(io_threads),
                ..ContextOptions::default()
            },
            zap: Arc::new(crate::zap::ZapService::default()),
            owns_io_context,
        }
    }

    fn new(n_io_threads: usize) -> Arc<Self> {
        let io_threads = i32::try_from(n_io_threads).unwrap_or(i32::MAX);
        Arc::new(Self::build(io_threads, true))
    }

    fn from_io_context(ctx: omq_tokio::Context) -> Arc<Self> {
        let io_threads = i32::try_from(ctx.io_threads()).unwrap_or(1);
        let out = Arc::new(Self::build(io_threads, false));
        out.ctx
            .set(ctx)
            .expect("new imported context should be empty");

        out
    }

    pub(crate) fn handle(&self) -> Option<&Handle> {
        if self.has_no_threads() {
            return None;
        }

        self.ctx.get().map(omq_tokio::Context::handle)
    }

    /// Runtime handle for closing a socket. Unlike `handle`, it is still
    /// returned after `zmq_ctx_shutdown`: the runtime lives until
    /// `zmq_ctx_term` has seen every socket and lingering close end.
    pub(crate) fn close_handle(&self) -> Option<&Handle> {
        self.ctx
            .get()
            .filter(|ctx| !ctx.is_terminated())
            .map(omq_tokio::Context::handle)
    }

    pub(crate) fn io_context(&self) -> Option<&omq_tokio::Context> {
        if self.has_no_threads() {
            return None;
        }

        // ZMQ_IO_THREADS=0 still runs one IO thread for connection setup,
        // the control plane, and receive paths that need a relay task.
        let n = self
            .options
            .configured_io_threads
            .load(Ordering::Acquire)
            .max(1);
        let thread_name_prefix = self
            .options
            .thread_name_prefix
            .lock()
            .expect("thread name prefix poisoned");

        let ctx = self.ctx.get_or_init(|| {
            let config = omq_tokio::ContextConfig {
                io_threads: n as usize,
            };

            match thread_name_prefix.as_deref() {
                Some(prefix) => omq_tokio::Context::with_config_and_name(config, prefix),
                None => omq_tokio::Context::with_config(config),
            }
        });

        (!ctx.is_terminated()).then_some(ctx)
    }

    /// Has no effect once the threads run, as in libzmq.
    fn set_thread_name_prefix(&self, prefix: String) {
        let mut stored = self
            .options
            .thread_name_prefix
            .lock()
            .expect("thread name prefix poisoned");
        *stored = Some(prefix);
    }

    fn thread_name_prefix(&self) -> String {
        self.options
            .thread_name_prefix
            .lock()
            .expect("thread name prefix poisoned")
            .clone()
            .unwrap_or_default()
    }

    pub(crate) fn is_effectively_terminated(&self) -> bool {
        self.terminated.load(Ordering::Acquire)
            || self
                .ctx
                .get()
                .is_some_and(omq_tokio::Context::is_terminated)
    }

    /// Whether a forked child got the running context from its parent. It has
    /// none of the threads that a close or `zmq_ctx_term` would wait for. It must
    /// not drop anything either: the parent watches the same epoll instance and
    /// event descriptors.
    pub(crate) fn is_inherited(&self) -> bool {
        self.ctx.get().is_some_and(omq_tokio::Context::is_inherited)
    }

    /// Whether nothing would do the work that a call hands over or waits for.
    /// Not for every message: it asks for the process ID.
    pub(crate) fn has_no_threads(&self) -> bool {
        self.is_effectively_terminated() || self.is_inherited()
    }

    pub(crate) fn socket_opened(&self) {
        self.socket_count.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn register_socket(&self, sock: &Arc<crate::socket::OmqSocket>) {
        if let Ok(mut sockets) = self.sockets.lock() {
            sockets.insert(sock.id, Arc::downgrade(sock));
        }
    }

    pub(crate) fn unregister_socket(&self, id: u64) {
        if let Ok(mut sockets) = self.sockets.lock() {
            sockets.remove(&id);
        }
    }

    pub(crate) fn socket_closed(&self) {
        let prev = self.socket_count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.notify_socket_change();
        }
    }

    /// Hold `zmq_ctx_term` until the returned guard drops.
    pub(crate) fn begin_work(self: &Arc<Self>) -> WorkGuard {
        self.work_count.fetch_add(1, Ordering::Relaxed);
        WorkGuard(self.clone())
    }

    fn notify_socket_change(&self) {
        // Either this sees the waiter, or the waiter sees the new count.
        let waiter = self.term_waiter.lock().expect("term waiter poisoned");
        if let Some(waiter) = &*waiter {
            waiter.recv_notifier().signal();
        }
    }

    /// Wait until all sockets are closed and no background work is left.
    /// `Err(EINTR)` when a signal handler ended the wait.
    fn wait_until_unused(&self) -> Result<(), c_int> {
        let in_use = || {
            self.socket_count.load(Ordering::Acquire) > 0
                || self.work_count.load(Ordering::Acquire) > 0
        };
        if !in_use() {
            return Ok(());
        }

        let waiter = crate::notify::create_notify();
        let register = |waiter| *self.term_waiter.lock().expect("term waiter poisoned") = waiter;
        register(waiter.clone());
        let mut result = Ok(());
        while in_use() && result.is_ok() {
            result = if let Some(waiter) = &waiter {
                let notify = waiter.recv_notifier();
                notify
                    .wait_for_readable_or_signal(-1)
                    .map(|_| notify.drain())
            } else {
                // No descriptor left to wait on.
                crate::notify::sleep_or_signal(10)
            };
        }
        register(None);
        result
    }

    pub(crate) fn shutdown(&self) {
        if self.is_inherited() {
            return;
        }

        self.terminated.store(true, Ordering::Release);
        self.shutdown_signal.notify_changed();
        self.zap.shutdown();

        let notifies = self
            .sockets
            .lock()
            .map(|sockets| {
                sockets
                    .values()
                    .filter_map(Weak::upgrade)
                    .map(|s| s.notify.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        for notify in notifies {
            notify.signal_recv();
            notify.signal_send();
        }

        self.notify_socket_change();
    }

    pub(crate) async fn wait_for_shutdown(&self) {
        self.shutdown_signal
            .wait_until(|| self.is_effectively_terminated())
            .await;
    }
}

impl std::fmt::Debug for OmqContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OmqContext")
            .field("ctx", &self.ctx)
            .field("terminated", &self.terminated.load(Ordering::Relaxed))
            .field("socket_count", &self.socket_count.load(Ordering::Relaxed))
            .field("work_count", &self.work_count.load(Ordering::Relaxed))
            .field(
                "max_sockets",
                &self.options.max_sockets.load(Ordering::Relaxed),
            )
            .field(
                "max_msg_size",
                &self.options.max_msg_size.load(Ordering::Relaxed),
            )
            .field("ipv6", &self.options.ipv6.load(Ordering::Relaxed))
            .field("blocky", &self.options.blocky.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Background work that `zmq_ctx_term` waits for: a lingering close or an
/// async send whose callback has not run. The guard lives in the task, so
/// runtime teardown that drops the task also ends the work.
#[derive(Debug)]
pub(crate) struct WorkGuard(Arc<OmqContext>);

impl Drop for WorkGuard {
    fn drop(&mut self) {
        let prev = self.0.work_count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.0.notify_socket_change();
        }
    }
}

// Context handles are tagged; see `handle.rs`.

/// Create a context handle with one IO thread; close it with `zmq_ctx_term`.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_new() -> *mut libc::c_void {
    install_process_guards();
    let arc = OmqContext::new(1);
    crate::handle::context_into_raw(arc)
}

/// Create a context with the requested IO thread count; legacy alias for context creation.
/// Return null with `EINVAL` for a negative count.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_init(io_threads: c_int) -> *mut libc::c_void {
    let Ok(n) = usize::try_from(io_threads) else {
        crate::error::set_errno(libc::EINVAL);
        return std::ptr::null_mut();
    };
    install_process_guards();
    let arc = OmqContext::new(n);

    crate::handle::context_into_raw(arc)
}

/// Stop context activity and wake blocked socket calls without releasing the context handle.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_shutdown(ctx_ptr: *mut libc::c_void) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
    ctx.shutdown();

    0
}

/// Shut down the context, wait for sockets and background work, and release its handle.
/// Fail with `EINTR` when a signal handler interrupts the wait; the handle is still valid then,
/// and another call goes on.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_term(ctx_ptr: *mut libc::c_void) -> c_int {
    if ctx_ptr.is_null() {
        return crate::error::fail(libc::EFAULT);
    }

    if omq_tokio::Context::on_io_thread() {
        // Term waits for work that may need this thread.
        return crate::error::fail(libc::EDEADLK);
    }

    // SAFETY: the handle stays valid until this call frees it below. Other
    // threads may still pass it to zmq_socket or zmq_ctx_get while term
    // waits; they must see ETERM.
    let arc = c_try!(unsafe { crate::handle::context(ctx_ptr) }).clone();

    if arc.is_inherited() {
        // Not libzmq's EINTR: a caller that tries again would never end.
        std::mem::forget(arc);
        // SAFETY: as below. The parent's copy of the handle stays valid.
        std::mem::forget(unsafe { crate::handle::take_context(ctx_ptr) });
        return 0;
    }

    // Signal termination to all io threads and wake blocking socket calls.
    arc.shutdown();

    // As in libzmq, messages for an inproc name that nobody bound end here. A
    // closed socket would keep them with unlimited linger.
    if arc.owns_io_context
        && let Some(ctx) = arc.ctx.get()
    {
        ctx.end_inproc_waits();
    }

    c_try!(arc.wait_until_unused());

    if arc.owns_io_context
        && let Some(ctx) = arc.ctx.get()
    {
        ctx.term();
    }

    drop(arc);
    // SAFETY: libzmq forbids using the handle after zmq_ctx_term returns, so
    // this is its final owner.
    drop(unsafe { crate::handle::take_context(ctx_ptr) });

    0
}

/// Write the context's process-local 128-bit IO runtime sharing key as two u64 words.
#[unsafe(no_mangle)]
pub extern "C" fn omq_ctx_share_key(
    ctx_ptr: *mut c_void,
    key_hi: *mut u64,
    key_lo: *mut u64,
) -> c_int {
    if ctx_ptr.is_null() || key_hi.is_null() || key_lo.is_null() {
        return crate::error::fail(libc::EFAULT);
    }

    // SAFETY: C callers pass null or a pointer from this API.
    let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
    if ctx.is_effectively_terminated() {
        return crate::error::fail(crate::error::ETERM);
    }

    let Some(io_ctx) = ctx.io_context() else {
        return crate::error::fail(libc::ENOTSUP);
    };

    let key = io_ctx.share_key();
    // SAFETY: output pointers were checked non-null above.
    unsafe {
        *key_hi = (key >> 64) as u64;
        *key_lo = key as u64;
    }

    0
}

/// Create a context handle sharing an existing process-local IO runtime; null indicates an
/// invalid key.
#[unsafe(no_mangle)]
pub extern "C" fn omq_ctx_from_share_key(key_hi: u64, key_lo: u64) -> *mut c_void {
    install_process_guards();
    let key = (u128::from(key_hi) << 64) | u128::from(key_lo);

    let Some(ctx) = omq_tokio::Context::from_share_key(key) else {
        let _ = crate::error::fail(libc::EINVAL);
        return std::ptr::null_mut();
    };

    crate::handle::context_into_raw(OmqContext::from_io_context(ctx))
}

/// Terminate and release a context; alias for `zmq_ctx_term`.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_destroy(ctx_ptr: *mut libc::c_void) -> c_int {
    zmq_ctx_term(ctx_ptr)
}

/// Terminate and release a context; legacy alias for `zmq_ctx_term`.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_term(ctx_ptr: *mut libc::c_void) -> c_int {
    zmq_ctx_term(ctx_ptr)
}

const ZMQ_IO_THREADS: c_int = 1;
const ZMQ_MAX_SOCKETS: c_int = 2;
const ZMQ_SOCKET_LIMIT: c_int = 3;
const ZMQ_MAX_MSGSZ: c_int = 5;
const ZMQ_MSG_T_SIZE: c_int = 6;
const ZMQ_THREAD_NAME_PREFIX: c_int = 9;
const ZMQ_ZERO_COPY_RECV: c_int = 10;
const ZMQ_IPV6_CTX: c_int = 42;
const ZMQ_BLOCKY: c_int = 70;

/// What `ZMQ_SOCKET_LIMIT` reads: the largest `ZMQ_MAX_SOCKETS`, as in libzmq.
const SOCKET_LIMIT: c_int = 65_535;

/// Set an integer context option; return zero on success or -1 with errno on failure.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_set(ctx_ptr: *mut libc::c_void, option: c_int, value: c_int) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
    if value < 0 && option != ZMQ_THREAD_NAME_PREFIX {
        return crate::error::fail(libc::EINVAL);
    }

    match option {
        // Has no effect once the threads run, as in libzmq.
        ZMQ_IO_THREADS => {
            ctx.options
                .configured_io_threads
                .store(value, Ordering::Release);
        }
        ZMQ_MAX_SOCKETS => {
            if value == 0 {
                return crate::error::fail(libc::EINVAL);
            }

            ctx.options.max_sockets.store(value, Ordering::Relaxed);
        }
        ZMQ_MAX_MSGSZ => {
            ctx.options.max_msg_size.store(value, Ordering::Relaxed);
        }
        ZMQ_IPV6_CTX => {
            ctx.options.ipv6.store(value != 0, Ordering::Release);
        }
        ZMQ_BLOCKY => {
            ctx.options.blocky.store(value != 0, Ordering::Release);
        }
        ZMQ_ZERO_COPY_RECV => {
            ctx.options
                .zero_copy_recv
                .store(value != 0, Ordering::Release);
        }
        ZMQ_THREAD_NAME_PREFIX => {
            ctx.set_thread_name_prefix(value.to_string());
        }
        // Also `ZMQ_THREAD_PRIORITY`, which has no effect.
        ZMQ_SOCKET_LIMIT => {}
        _ => return crate::error::fail(libc::EINVAL),
    }

    0
}

/// Read an integer context option; return -1 with errno on failure.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_get(ctx_ptr: *mut libc::c_void, option: c_int) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
    match option {
        ZMQ_IO_THREADS => ctx.options.configured_io_threads.load(Ordering::Acquire),
        ZMQ_MAX_SOCKETS => ctx.options.max_sockets.load(Ordering::Relaxed),
        ZMQ_SOCKET_LIMIT => SOCKET_LIMIT,
        ZMQ_MAX_MSGSZ => ctx.options.max_msg_size.load(Ordering::Relaxed),
        ZMQ_MSG_T_SIZE => c_int::try_from(crate::msg::ZMQ_MSG_T_SIZE).unwrap_or(c_int::MAX),
        ZMQ_ZERO_COPY_RECV => c_int::from(ctx.options.zero_copy_recv.load(Ordering::Acquire)),
        ZMQ_THREAD_NAME_PREFIX => ctx.thread_name_prefix().parse().unwrap_or(0),
        ZMQ_IPV6_CTX => c_int::from(ctx.options.ipv6.load(Ordering::Acquire)),
        ZMQ_BLOCKY => c_int::from(ctx.options.blocky.load(Ordering::Acquire)),
        _ => crate::error::fail(libc::EINVAL),
    }
}

/// Set a context option from a caller-owned byte buffer; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_set_ext(
    ctx_ptr: *mut libc::c_void,
    option: c_int,
    optval: *const c_void,
    optvallen: usize,
) -> c_int {
    if ctx_ptr.is_null() {
        return crate::error::fail(libc::EFAULT);
    }

    if option == ZMQ_THREAD_NAME_PREFIX {
        if optval.is_null() {
            return crate::error::fail(libc::EFAULT);
        }

        if optvallen == 0 || optvallen > 16 {
            return crate::error::fail(libc::EINVAL);
        }

        // SAFETY: optval is non-null and optvallen describes the input bytes.
        let bytes = unsafe { std::slice::from_raw_parts(optval.cast::<u8>(), optvallen) };
        let bytes = bytes.strip_suffix(&[0]).unwrap_or(bytes);

        if bytes.is_empty() || bytes.contains(&0) {
            return crate::error::fail(libc::EINVAL);
        }

        let Ok(prefix) = std::str::from_utf8(bytes) else {
            return crate::error::fail(libc::EINVAL);
        };

        // SAFETY: C callers pass null or a pointer from this API.
        let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
        ctx.set_thread_name_prefix(prefix.to_owned());
        return 0;
    }

    if optval.is_null() || optvallen < std::mem::size_of::<c_int>() {
        return crate::error::fail(libc::EINVAL);
    }

    // SAFETY: optval is non-null and at least sizeof(int) bytes (checked above).
    let value = unsafe { std::ptr::read_unaligned(optval.cast::<c_int>()) };
    zmq_ctx_set(ctx_ptr, option, value)
}

/// Write a context option into caller storage and update its length; return zero or -1 with
/// errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_ctx_get_ext(
    ctx_ptr: *mut libc::c_void,
    option: c_int,
    optval: *mut c_void,
    optvallen: *mut usize,
) -> c_int {
    if ctx_ptr.is_null() {
        return crate::error::fail(libc::EFAULT);
    }

    if option == ZMQ_THREAD_NAME_PREFIX {
        // SAFETY: C callers pass null or a pointer from this API.
        let ctx = c_try!(unsafe { crate::handle::context(ctx_ptr) });
        let out = OptOut::new(optval, optvallen);
        c_try!(out.padded_string(ctx.thread_name_prefix().as_bytes()));

        return 0;
    }

    let value = zmq_ctx_get(ctx_ptr, option);
    if value == -1 {
        return -1;
    }

    c_try!(OptOut::new(optval, optvallen).i32(value));
    0
}

#[cfg(test)]
mod tests;
