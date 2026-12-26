//! Cross-platform notification primitives for socket signaling and polling.
//!
//! Unix: eventfd (Linux) or pipe pairs. Windows: manual-reset events via
//! `CreateEventW`/`SetEvent`/`ResetEvent`.
//!
//! Three abstractions:
//! - `Notifier`: Copy, monomorphic signal/drain of one direction.
//! - `PollWaiter`: platform-specific multi-socket polling (`poll()` vs
//!   `WaitForMultipleObjects` with 64-handle batching).
//! - `NotifyHandle` trait: dynamic dispatch for setup/teardown.
//!
//! `ReadyCallback` pushes receive-descriptor signals to an application
//! callback.

mod ready;
mod signal;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
pub(crate) mod windows;

pub(crate) use ready::OMQReadyCallback;
pub(crate) use ready::ReadyCallback;
pub(crate) use ready::Registered as RegisteredReadyCallback;
use signal::SignalState;

#[cfg(unix)]
pub(crate) use unix::Notifier;

#[cfg(windows)]
pub(crate) use windows::Notifier;

#[cfg(unix)]
pub(crate) use unix::{PollWaiter, check_descriptors, sleep_or_signal};

/// Descriptor items are not polled on Windows.
#[cfg(windows)]
pub(crate) fn check_descriptors(_items: &mut [crate::poll::ZmqPollItem]) -> i32 {
    0
}

/// Sleep for `timeout_ms`; negative sleeps for ever.
#[cfg(windows)]
#[expect(
    clippy::unnecessary_wraps,
    reason = "a signal can end the wait on Unix"
)]
pub(crate) fn sleep_or_signal(timeout_ms: libc::c_long) -> Result<(), std::ffi::c_int> {
    let ms = u64::try_from(timeout_ms).unwrap_or(u64::MAX);
    std::thread::sleep(std::time::Duration::from_millis(ms));
    Ok(())
}

#[cfg(windows)]
#[allow(unused_imports)]
pub(crate) use windows::PollWaiter;

#[cfg(unix)]
pub(crate) use unix::UnixNotifyHandle as PlatformNotifyHandle;

#[cfg(windows)]
pub(crate) use windows::WindowsNotifyHandle as PlatformNotifyHandle;

#[allow(dead_code)]
pub(crate) trait NotifyHandle: Send + Sync {
    fn signal_recv(&self);
    fn signal_send(&self);
    fn close(&self);
    fn recv_fd(&self) -> std::os::raw::c_int;
    fn send_fd(&self) -> std::os::raw::c_int;
    fn recv_notifier(&self) -> Notifier<'_>;
    fn send_notifier(&self) -> Notifier<'_>;
    /// The application gets the receive descriptor or its signals. True the
    /// first time.
    fn watch(&self) -> bool;
    fn is_watched(&self) -> bool;
    fn ready(&self) -> &ReadyCallback;
}

/// Wakeup handles for a new socket, or `None` when the OS cannot create
/// them.
pub(crate) fn create_notify() -> Option<std::sync::Arc<PlatformNotifyHandle>> {
    PlatformNotifyHandle::new().map(std::sync::Arc::new)
}
