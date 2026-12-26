//! Blocking waits that a signal can end.
//!
//! Python runs its signal handlers only in the main thread, and only when that
//! executes Python code or asks for them. So a wait there comes back to ask
//! ten times a second. Messages still wake it directly.

use std::cell::Cell;
use std::time::{Duration, Instant};

use pyo3::prelude::*;

const SLICE: Duration = Duration::from_millis(100);

/// Call `wait` without the GIL until it returns something or `timeout` is over.
/// It gets the longest time that it may take. Fails with what a signal handler
/// raises, such as `KeyboardInterrupt`.
pub(crate) fn wait<T: Send>(
    py: Python<'_>,
    timeout: Option<Duration>,
    mut wait: impl FnMut(Option<Duration>) -> Option<T> + Send,
) -> PyResult<Option<T>> {
    if timeout == Some(Duration::ZERO) || !on_main_thread(py) {
        return Ok(py.detach(|| wait(timeout)));
    }
    let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
    loop {
        let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let slice = left.map_or(SLICE, |left| left.min(SLICE));
        if let Some(done) = py.detach(|| wait(Some(slice))) {
            return Ok(Some(done));
        }
        py.check_signals()?;
        if left == Some(slice) {
            return Ok(None);
        }
    }
}

/// [`wait`] for the next item of a channel. `None` if it has no sender.
pub(crate) fn receive<T: Send>(
    py: Python<'_>,
    channel: &flume::Receiver<T>,
    timeout: Option<Duration>,
) -> PyResult<Option<Option<T>>> {
    wait(py, timeout, |timeout| match timeout {
        None => Some(channel.recv().ok()),
        Some(timeout) => match channel.recv_timeout(timeout) {
            Ok(item) => Some(Some(item)),
            Err(flume::RecvTimeoutError::Timeout) => None,
            Err(flume::RecvTimeoutError::Disconnected) => Some(None),
        },
    })
}

/// Whether Python would run signal handlers in this thread.
fn on_main_thread(py: Python<'_>) -> bool {
    thread_local! {
        // A forked child goes on in the thread that forked, whichever it was.
        static KNOWN: Cell<Option<(u32, bool)>> = const { Cell::new(None) };
    }

    let fork_gen = crate::socket::fork_gen();
    if let Some((known_gen, main)) = KNOWN.get()
        && known_gen == fork_gen
    {
        return main;
    }
    let asked = || -> PyResult<bool> {
        let threading = py.import("threading")?;
        let main = threading.call_method0("main_thread")?.getattr("ident")?;
        main.eq(threading.call_method0("get_ident")?)
    };
    // Python that ends has no modules any more. It does so in the main thread.
    let main = asked().unwrap_or(true);
    KNOWN.set(Some((fork_gen, main)));
    main
}
