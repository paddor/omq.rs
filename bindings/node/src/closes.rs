//! Closes of collected sockets, which send what is left in the background.
//!
//! The garbage collector runs on the thread of the event loop and must not
//! wait there. The end of a context and of the JavaScript environment do wait.

use std::cell::{Cell, OnceCell};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use napi::Result;
use napi::bindgen_prelude::Env;

thread_local! {
    /// All background closes of this thread's environment.
    static ENVIRONMENT: OnceCell<Arc<Closes>> = const { OnceCell::new() };
    static ENVIRONMENT_ENDS: Cell<bool> = const { Cell::new(false) };
}

/// Counts closes that still run.
#[derive(Debug, Default)]
pub(crate) struct Closes {
    running: Mutex<usize>,
    ended: Condvar,
}

/// One running close. Dropping it ends it, also when its runtime shuts down.
#[derive(Debug)]
pub(crate) struct Closing(Arc<Closes>);

impl Closes {
    pub(crate) fn begin(self: &Arc<Self>) -> Closing {
        *self.running.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        Closing(Arc::clone(self))
    }

    pub(crate) fn wait(&self) {
        let running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        drop(
            self.ended
                .wait_while(running, |running| *running > 0)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        *self
            .0
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner) -= 1;
        self.0.ended.notify_all();
    }
}

/// Wait for the background closes when this thread's environment ends, before
/// it finalizes the objects that are left.
pub(crate) fn watch_environment(env: &Env) -> Result<()> {
    ENVIRONMENT.with(|closes| {
        if closes.get().is_some() {
            return Ok(());
        }

        let closes = Arc::clone(closes.get_or_init(Arc::default));
        env.add_env_cleanup_hook(closes, |closes| {
            ENVIRONMENT_ENDS.set(true);
            closes.wait();
        })
        .map(drop)
    })
}

/// Count a background close in this thread's environment. `None` once the
/// environment ends: nothing would wait for the close.
pub(crate) fn begin_in_environment() -> Option<Closing> {
    if ENVIRONMENT_ENDS.get() {
        return None;
    }

    ENVIRONMENT.with(|closes| closes.get().map(Closes::begin))
}
