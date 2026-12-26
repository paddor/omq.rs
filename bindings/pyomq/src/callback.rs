//! Python callbacks on the threads of the runtime, and the release of buffers.
//!
//! Python kills or stops a thread that wants the GIL after the interpreter began
//! to end. That aborts the process, or leaves it waiting for the thread. So
//! callbacks end first.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::Thread;
use std::time::{Duration, Instant};

use pyo3::prelude::*;

use crate::socket::fork_gen;

static RUNNING: AtomicUsize = AtomicUsize::new(0);
static ENDING: AtomicBool = AtomicBool::new(false);
static ENDING_THREAD: OnceLock<Thread> = OnceLock::new();

/// A callback that takes longer does not delay the end of the program further.
const END_TIMEOUT: Duration = Duration::from_secs(5);

struct Running {
    fork_gen: u32,
}

impl Running {
    /// None once Python ends.
    fn begin() -> Option<Self> {
        RUNNING.fetch_add(1, Ordering::SeqCst);
        let running = Self {
            fork_gen: fork_gen(),
        };
        (!ENDING.load(Ordering::SeqCst)).then_some(running)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // The callback itself may have forked.
        if self.fork_gen == fork_gen()
            && RUNNING.fetch_sub(1, Ordering::SeqCst) == 1
            && let Some(thread) = ENDING_THREAD.get()
        {
            thread.unpark();
        }
    }
}

/// Runs `callback`, unless Python ends.
pub(crate) fn call<T>(callback: impl FnOnce(Python<'_>) -> T) -> Option<T> {
    let _running = Running::begin()?;
    Some(Python::attach(callback))
}

/// Lets no callback begin from now on and waits for those that run.
#[pyfunction]
#[pyo3(name = "_end_callbacks")]
pub(crate) fn end_callbacks(py: Python<'_>) {
    ENDING_THREAD.get_or_init(std::thread::current);
    ENDING.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + END_TIMEOUT;
    py.detach(|| {
        while RUNNING.load(Ordering::SeqCst) > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::park_timeout(left);
        }
    });
}

/// The callbacks of the parent do not run in a forked child.
#[cfg(unix)]
pub(crate) fn forget_after_fork() {
    RUNNING.store(0, Ordering::SeqCst);
}
