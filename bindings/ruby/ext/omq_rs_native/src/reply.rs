//! One value from an IO thread to a Ruby thread that waits for it.
//!
//! The wait uses a mutex and a condition variable. The channels of the
//! standard library and flume park the thread, and on macOS a forked child
//! crashes in that if the thread has done it in the parent before.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

struct State<T> {
    value: Option<T>,
    /// The sender is gone.
    ended: bool,
    interrupted: bool,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
}

impl<T> Shared<T> {
    fn state(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Sender<T>(Arc<Shared<T>>);

pub struct Receiver<T>(Arc<Shared<T>>);

/// How a wait ended.
pub enum Outcome<T> {
    Value(T),
    /// The sender went without a value.
    Ended,
    Interrupted,
}

pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            value: None,
            ended: false,
            interrupted: false,
        }),
        changed: Condvar::new(),
    });
    (Sender(Arc::clone(&shared)), Receiver(shared))
}

impl<T> Sender<T> {
    pub fn send(self, value: T) {
        self.0.state().value = Some(value);
        // The drop wakes the receiver.
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.0.state().ended = true;
        self.0.changed.notify_one();
    }
}

impl<T> Receiver<T> {
    pub fn wait(&self) -> Outcome<T> {
        let mut state = self.0.state();
        loop {
            if let Some(value) = state.value.take() {
                return Outcome::Value(value);
            }
            if state.ended {
                return Outcome::Ended;
            }
            if std::mem::take(&mut state.interrupted) {
                return Outcome::Interrupted;
            }
            state = self
                .0
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// End the wait of another thread, or the next one.
    pub fn interrupt(&self) {
        self.0.state().interrupted = true;
        self.0.changed.notify_one();
    }
}
