//! Blocking waits behind C API calls.
//!
//! Every wait races context shutdown, so `zmq_ctx_shutdown` and
//! `zmq_ctx_term` make blocked calls return `ETERM`. A call from an OMQ IO
//! thread, such as an async completion callback, fails with `EDEADLK`
//! instead of parking the thread its own work needs.

use std::ffi::c_int;
use std::future::Future;
use std::sync::Arc;

use tokio::runtime::Handle;

use crate::context::OmqContext;
use crate::error::ETERM;

/// Poll `future` on the calling thread until it completes or the context
/// shuts down. Unix waits on the send eventfd instead, so that a signal
/// handler can end the wait.
#[cfg(not(unix))]
pub(crate) fn block_on<T>(ctx: &OmqContext, future: impl Future<Output = T>) -> Result<T, c_int> {
    if omq_tokio::Context::on_io_thread() {
        return Err(libc::EDEADLK);
    }

    // Not `Handle::block_on`: it panics if the caller is a Tokio task.
    let handle = ctx.handle().ok_or(ETERM)?;
    let _entered = handle.enter();
    omq_tokio::engine::block_on(race_shutdown(ctx, future))
}

/// Do `work` with the runtime entered, for code that spawns tasks.
///
/// Tokio cannot be entered on a thread without thread-local storage. `exit()`
/// destroys it before it runs the exit handlers of the application, where
/// libzmq allows any call, so another thread does the work for them.
pub(crate) fn enter<T: Send>(handle: &Handle, work: impl FnOnce() -> T + Send) -> T {
    let entered = || {
        let _guard = handle.enter();
        work()
    };

    if !matches!(Handle::try_current(), Err(error) if error.is_thread_local_destroyed()) {
        return entered();
    }

    std::thread::scope(|scope| scope.spawn(entered).join())
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// Run `future` on the context runtime and wait for its result.
pub(crate) fn run<T: Send + 'static>(
    ctx: &Arc<OmqContext>,
    future: impl Future<Output = T> + Send + 'static,
) -> Result<T, c_int> {
    if omq_tokio::Context::on_io_thread() {
        return Err(libc::EDEADLK);
    }

    let handle = ctx.handle().ok_or(ETERM)?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let ctx = ctx.clone();

    handle.spawn(async move {
        let _ = tx.send(race_shutdown(&ctx, future).await);
    });

    // A runtime torn down under the task drops the sender. Not a std or
    // flume channel: their parking does not survive a fork on macOS.
    omq_tokio::engine::block_on(rx).unwrap_or(Err(ETERM))
}

async fn race_shutdown<T>(ctx: &OmqContext, future: impl Future<Output = T>) -> Result<T, c_int> {
    tokio::select! {
        biased;
        () = ctx.wait_for_shutdown() => Err(ETERM),
        output = future => Ok(output),
    }
}
