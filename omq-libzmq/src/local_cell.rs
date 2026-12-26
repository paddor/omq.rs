use std::cell::UnsafeCell;

/// Interior mutability for state that only the thread using a socket touches.
///
/// As in libzmq, that may be another thread later, if the application passes
/// the socket on with a full fence. It must not be two threads at once. Those of
/// a thread-safe socket take turns, see [`crate::socket::RecvTurn`].
#[derive(Default)]
pub(crate) struct LocalCell<T>(UnsafeCell<T>);

// SAFETY: callers must serialize all access.
unsafe impl<T: Send> Sync for LocalCell<T> {}

impl<T> LocalCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(UnsafeCell::new(value))
    }

    #[inline]
    #[expect(clippy::mut_from_ref)]
    pub(crate) unsafe fn get(&self) -> &mut T {
        // SAFETY: caller upholds the socket access serialization invariant.
        unsafe { &mut *self.0.get() }
    }
}

impl<T> std::fmt::Debug for LocalCell<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalCell").finish_non_exhaustive()
    }
}
