//! Parking for threads that block on a socket.
//!
//! On Apple platforms std parks a thread on a dispatch semaphore that the
//! thread keeps for life. Its Mach port does not survive `fork()`, so a
//! thread that parked before a fork traps in the child the next time it
//! parks. There each thread parks on a mutex and condition variable
//! instead, replaced when the process id changes. Elsewhere std's parking
//! survives a fork and is used directly, except after the thread-local storage
//! of the thread is gone: `exit()` destroys it before it runs the exit handlers
//! of the application, which may still use a socket.

/// Parks the thread that created it until another thread unparks it.
/// Like std's parking, an unpark before the park is kept, and a park may
/// return early.
#[derive(Debug, Clone)]
pub(crate) struct Parker(imp::Parker);

impl Parker {
    /// The calling thread's parker.
    pub(crate) fn current() -> Self {
        Self(imp::Parker::current())
    }

    /// Block until unparked. Only the thread that created this parker
    /// parks on it.
    pub(crate) fn park(&self) {
        self.0.park();
    }

    /// Block until unparked or `timeout` passed.
    pub(crate) fn park_timeout(&self, timeout: std::time::Duration) {
        self.0.park_timeout(timeout);
    }

    pub(crate) fn unpark(&self) {
        self.0.unpark();
    }

    /// False in a forked child for a parker the parent created: park on
    /// [`Parker::current`] instead.
    pub(crate) fn is_current(&self) -> bool {
        self.0.is_current()
    }

    #[cfg(test)]
    pub(crate) fn thread_id(&self) -> std::thread::ThreadId {
        self.0.thread_id()
    }
}

#[cfg(not(target_vendor = "apple"))]
mod imp {
    use std::thread::Thread;

    use super::condvar;

    thread_local! {
        static THREAD: Thread = std::thread::current();
    }

    #[derive(Debug, Clone)]
    pub(super) enum Parker {
        Thread(Thread),
        /// For calls of exit handlers. A thread has no handle any more once
        /// its thread-local storage is gone.
        Late(condvar::Parker),
    }

    impl Parker {
        pub(super) fn current() -> Self {
            THREAD.try_with(Thread::clone).map_or_else(
                |_| Self::Late(condvar::Parker::new(std::process::id())),
                Self::Thread,
            )
        }

        pub(super) fn park(&self) {
            match self {
                Self::Thread(thread) => {
                    debug_assert_eq!(thread.id(), std::thread::current().id());
                    std::thread::park();
                }
                Self::Late(parker) => parker.park(),
            }
        }

        pub(super) fn park_timeout(&self, timeout: std::time::Duration) {
            match self {
                Self::Thread(thread) => {
                    debug_assert_eq!(thread.id(), std::thread::current().id());
                    std::thread::park_timeout(timeout);
                }
                Self::Late(parker) => parker.park_timeout(timeout),
            }
        }

        pub(super) fn unpark(&self) {
            match self {
                Self::Thread(thread) => thread.unpark(),
                Self::Late(parker) => parker.unpark(),
            }
        }

        pub(super) fn is_current(&self) -> bool {
            match self {
                Self::Thread(_) => true,
                Self::Late(parker) => parker.is_current(),
            }
        }

        #[cfg(test)]
        pub(super) fn thread_id(&self) -> std::thread::ThreadId {
            match self {
                Self::Thread(thread) => thread.id(),
                Self::Late(_) => unreachable!("no test parks this late"),
            }
        }
    }
}

#[cfg(target_vendor = "apple")]
mod imp {
    use std::cell::RefCell;

    pub(super) use super::condvar::Parker;

    thread_local! {
        static CURRENT: RefCell<Option<Parker>> = const { RefCell::new(None) };
    }

    impl Parker {
        pub(super) fn current() -> Self {
            let pid = std::process::id();

            CURRENT
                .try_with(|current| {
                    let mut current = current.borrow_mut();
                    match &*current {
                        Some(parker) if parker.is_current() => parker.clone(),
                        _ => current.insert(Self::new(pid)).clone(),
                    }
                })
                // During thread-local teardown a call parks on its own.
                .unwrap_or_else(|_| Self::new(pid))
        }
    }
}

/// Parking on a mutex and a condition variable.
mod condvar {
    use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

    #[derive(Debug)]
    struct State {
        /// The process that created it. A forked child makes its own: a
        /// thread that vanished in the fork may have held `notified`.
        pid: u32,
        notified: Mutex<bool>,
        unparked: Condvar,
        #[cfg(all(test, target_vendor = "apple"))]
        thread: std::thread::ThreadId,
    }

    #[derive(Debug, Clone)]
    pub(super) struct Parker(Arc<State>);

    impl Parker {
        pub(super) fn new(pid: u32) -> Self {
            Self(Arc::new(State {
                pid,
                notified: Mutex::new(false),
                unparked: Condvar::new(),
                #[cfg(all(test, target_vendor = "apple"))]
                thread: std::thread::current().id(),
            }))
        }

        fn notified(&self) -> MutexGuard<'_, bool> {
            self.0
                .notified
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        }

        pub(super) fn park(&self) {
            let mut notified = self.notified();
            while !*notified {
                notified = self
                    .0
                    .unparked
                    .wait(notified)
                    .unwrap_or_else(PoisonError::into_inner);
            }

            *notified = false;
        }

        pub(super) fn park_timeout(&self, timeout: std::time::Duration) {
            let mut notified = self.notified();
            if !*notified {
                notified = self
                    .0
                    .unparked
                    .wait_timeout(notified, timeout)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }

            *notified = false;
        }

        pub(super) fn unpark(&self) {
            *self.notified() = true;
            self.0.unparked.notify_one();
        }

        pub(super) fn is_current(&self) -> bool {
            self.0.pid == std::process::id()
        }

        #[cfg(all(test, target_vendor = "apple"))]
        pub(super) fn thread_id(&self) -> std::thread::ThreadId {
            self.0.thread
        }
    }
}
