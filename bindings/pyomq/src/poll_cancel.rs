//! Ends the readiness wait of an asyncio poll from another thread.

use std::sync::Mutex;
use std::task::Waker;

use pyo3::prelude::*;

#[derive(Default)]
struct State {
    canceled: bool,
    waker: Option<Waker>,
}

/// Belongs to one `wait_ready` call.
#[pyclass(frozen, module = "pyomq._native")]
#[derive(Default)]
pub struct PollCancel {
    state: Mutex<State>,
}

impl PollCancel {
    /// Wake `waker` on `cancel()`. Check `is_canceled()` after this call and
    /// before the first sleep.
    pub(crate) fn register(&self, waker: &Waker) {
        self.state.lock().unwrap().waker = Some(waker.clone());
    }

    pub(crate) fn is_canceled(&self) -> bool {
        self.state.lock().unwrap().canceled
    }
}

#[pymethods]
impl PollCancel {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    /// Make the wait return at once, without an event.
    fn cancel(&self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.canceled = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}
