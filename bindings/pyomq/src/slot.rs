//! The place of a socket's backend, which is built on first use.

use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};

use pyo3::prelude::*;

/// A backend that may not exist yet.
///
/// A thread that builds one holds the write lock while it waits for the
/// runtime without the GIL. So nobody may wait for the lock with the GIL.
pub(crate) struct Slot<T>(RwLock<Option<T>>);

impl<T: Send + Sync> Slot<T> {
    pub fn new() -> Self {
        Self(RwLock::new(None))
    }

    pub fn read(&self) -> RwLockReadGuard<'_, Option<T>> {
        loop {
            match self.0.try_read() {
                Ok(guard) => return guard,
                Err(TryLockError::Poisoned(error)) => return error.into_inner(),
                Err(TryLockError::WouldBlock) => detached(|| drop(self.0.read())),
            }
        }
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, Option<T>> {
        loop {
            match self.0.try_write() {
                Ok(guard) => return guard,
                Err(TryLockError::Poisoned(error)) => return error.into_inner(),
                Err(TryLockError::WouldBlock) => {
                    detached(|| drop(self.0.write().unwrap_or_else(PoisonError::into_inner)));
                }
            }
        }
    }
}

/// Do `wait` without the GIL, whether or not the thread holds it now.
pub(crate) fn detached<T: Send>(wait: impl FnOnce() -> T + Send) -> T {
    let mut wait = Some(wait);
    let mut run = || wait.take().map(|wait| wait());
    // There is no GIL to release once the interpreter has ended.
    Python::try_attach(|py| py.detach(&mut run))
        .flatten()
        .or_else(run)
        .expect("runs once")
}
