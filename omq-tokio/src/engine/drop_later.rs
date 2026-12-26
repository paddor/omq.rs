//! Dropping a message only after the locks of a send are free.
//!
//! The owner of a payload can run code of the application when it is dropped,
//! and that code can send on the same socket or wait for a thread that does.

use std::cell::Cell;
use std::marker::PhantomData;

use omq_proto::Message;

thread_local! {
    static OPEN: Cell<usize> = const { Cell::new(0) };
    /// Whether [`DISCARDED`] holds messages. Asking that one costs more, since
    /// it has a destructor.
    static FILLED: Cell<bool> = const { Cell::new(false) };
    /// Kept between uses, so that a send allocates nothing.
    static DISCARDED: Cell<Vec<Message>> = const { Cell::new(Vec::new()) };
}

/// Holds back what this thread [`discard`]s. Goes before the lock guards, so
/// that it ends after them. The outermost one drops the messages.
#[must_use]
#[derive(Debug)]
pub(crate) struct DropLater(PhantomData<*const ()>);

impl DropLater {
    #[inline]
    pub(crate) fn begin() -> Self {
        OPEN.set(OPEN.get() + 1);
        Self(PhantomData)
    }
}

impl Drop for DropLater {
    #[inline]
    fn drop(&mut self) {
        let open = OPEN.get() - 1;
        OPEN.set(open);
        if open == 0 && FILLED.get() {
            drop_discarded();
        }
    }
}

#[cold]
#[inline(never)]
fn drop_discarded() {
    FILLED.set(false);
    let mut messages = DISCARDED.try_with(Cell::take).unwrap_or_default();
    messages.clear();
    let _ = DISCARDED.try_with(|storage| storage.set(messages));
}

/// Drop a message that a send is done with. Without a [`DropLater`] on this
/// thread that is now.
pub(crate) fn discard(message: Message) {
    if OPEN.get() == 0 {
        return;
    }

    let stored = DISCARDED.try_with(|storage| {
        let mut messages = storage.take();
        messages.push(message);
        storage.set(messages);
    });
    FILLED.set(stored.is_ok());
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use bytes::Bytes;

    use super::*;

    struct Owner(Arc<AtomicBool>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &[7; 100]
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            // As a send of the application would.
            let _later = DropLater::begin();
            discard(Message::single("replaced"));
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn the_outermost_scope_drops_what_was_discarded() {
        let dropped = Arc::new(AtomicBool::new(false));
        let message = || Message::single(Bytes::from_owner(Owner(dropped.clone())));

        let outer = DropLater::begin();
        let inner = DropLater::begin();
        discard(message());
        drop(inner);
        assert!(!dropped.load(Ordering::Relaxed));
        drop(outer);
        assert!(dropped.swap(false, Ordering::Relaxed));

        discard(message());
        assert!(dropped.load(Ordering::Relaxed));
    }
}
