use std::time::{Duration, Instant};

use super::{NotifyHandle, ReadyCallback, SignalState};
use windows::Win32::Foundation::{CloseHandle, HANDLE};
use windows::Win32::System::Threading::{CreateEventW, ResetEvent, SetEvent};

/// The event of one direction, to signal, to wait on, and to reset.
#[derive(Clone, Copy)]
pub(crate) struct Notifier<'a> {
    event: HANDLE,
    state: &'a SignalState,
}

impl Notifier<'_> {
    #[inline]
    pub(crate) fn signal(self) {
        if !self.state.claim() {
            return;
        }

        // SAFETY: SetEvent takes the handle by value and touches no Rust
        // memory. The owning WindowsNotifyHandle outlives this borrow.
        unsafe {
            let _ = SetEvent(self.event);
        }
    }

    /// Reset the event. The caller checks for input or space afterwards:
    /// nobody signals again what came before.
    pub(crate) fn drain(self) {
        // SAFETY: as in `signal`; ResetEvent only touches kernel state.
        unsafe {
            let _ = ResetEvent(self.event);
        }
        self.state.reset();
    }

    pub(crate) fn wait_for_readable(self, timeout_ms: std::os::raw::c_int) -> bool {
        use windows::Win32::Foundation::WAIT_OBJECT_0;
        use windows::Win32::System::Threading::WaitForSingleObject;

        let wait_ms = if timeout_ms < 0 {
            u32::MAX
        } else {
            timeout_ms as u32
        };

        // SAFETY: as in `signal`; the wait reads no Rust memory.
        let rc = unsafe { WaitForSingleObject(self.event, wait_ms) };
        rc == WAIT_OBJECT_0
    }

    /// As on Unix. Windows has no signals that interrupt the wait.
    #[expect(
        clippy::unnecessary_wraps,
        reason = "same signature as on Unix, where EINTR is an error"
    )]
    pub(crate) fn wait_for_readable_or_signal(
        self,
        timeout_ms: std::os::raw::c_int,
    ) -> Result<bool, std::os::raw::c_int> {
        Ok(self.wait_for_readable(timeout_ms))
    }
}

/// A manual-reset event, closed on drop.
struct Event(HANDLE);

impl Event {
    fn new() -> Option<Self> {
        // SAFETY: no security attributes and no name, so no pointers are
        // passed. Each call returns a new manual-reset event or an error.
        unsafe { CreateEventW(None, true, false, None) }
            .ok()
            .map(Self)
    }
}

impl Drop for Event {
    fn drop(&mut self) {
        // SAFETY: the handle came from CreateEventW and drop is its only
        // close. A Notifier borrows the owning
        // WindowsNotifyHandle, so none is left.
        unsafe {
            let _ = CloseHandle(self.0);
        }
    }
}

pub(crate) struct WindowsNotifyHandle {
    recv_event: Event,
    send_event: Event,
    recv: SignalState,
    send: SignalState,
    ready: ReadyCallback,
}

// SAFETY: HANDLE is an opaque kernel object reference; Win32 event
// operations are thread-safe.
unsafe impl Send for WindowsNotifyHandle {}
unsafe impl Sync for WindowsNotifyHandle {}

impl std::fmt::Debug for WindowsNotifyHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WindowsNotifyHandle { .. }")
    }
}

impl WindowsNotifyHandle {
    /// Both events, or `None` when either cannot be created. A partly
    /// created pair closes on drop.
    pub(crate) fn new() -> Option<Self> {
        Some(Self {
            recv_event: Event::new()?,
            send_event: Event::new()?,
            recv: SignalState::default(),
            send: SignalState::default(),
            ready: ReadyCallback::default(),
        })
    }
}

impl NotifyHandle for WindowsNotifyHandle {
    fn signal_recv(&self) {
        self.ready.fire();
        self.recv_notifier().signal();
    }

    fn signal_send(&self) {
        self.send_notifier().signal();
    }

    fn close(&self) {
        self.ready.set(None);
    }

    fn recv_fd(&self) -> std::os::raw::c_int {
        -1
    }

    fn send_fd(&self) -> std::os::raw::c_int {
        -1
    }

    fn recv_notifier(&self) -> Notifier<'_> {
        Notifier {
            event: self.recv_event.0,
            state: &self.recv,
        }
    }

    fn send_notifier(&self) -> Notifier<'_> {
        Notifier {
            event: self.send_event.0,
            state: &self.send,
        }
    }

    fn watch(&self) -> bool {
        self.recv.watch()
    }

    fn is_watched(&self) -> bool {
        self.recv.is_watched()
    }

    fn ready(&self) -> &ReadyCallback {
        &self.ready
    }
}

/// `WaitForMultipleObjects` accepts at most 64 handles per call, and only
/// batch 0 blocks. With more batches, it blocks for [`Self::SLICE`] at a time.
/// After each blocking wait, every handle is individually checked with
/// `WaitForSingleObject(h, 0)` so all signaled handles are reported.
pub(crate) struct PollWaiter {
    batches: Vec<Vec<HANDLE>>,
    handle_map: Vec<(usize, libc::c_short)>,
}

impl PollWaiter {
    const BATCH_SIZE: usize = 64;

    /// How long an event of a later batch can go unnoticed.
    const SLICE: Duration = Duration::from_millis(10);

    pub(crate) fn new(
        items: &[crate::poll::ZmqPollItem],
        polled: &crate::poll::PolledItems<'_>,
    ) -> Self {
        let mut batches: Vec<Vec<HANDLE>> = vec![Vec::new()];
        let mut handle_map = Vec::new();

        for (idx, item) in items.iter().enumerate() {
            if item.socket.is_null() {
                continue;
            }

            let Some(sock) = crate::poll::item_socket(item) else {
                continue;
            };

            let mut watch = |event, kind| {
                if batches.last().unwrap().len() >= Self::BATCH_SIZE {
                    batches.push(Vec::new());
                }

                batches.last_mut().unwrap().push(event);
                handle_map.push((idx, kind));
            };

            if (item.events & crate::poll::ZMQ_POLLIN) != 0 {
                watch(sock.notify.recv_event.0, crate::poll::ZMQ_POLLIN);
            }

            if (item.events & crate::poll::ZMQ_POLLOUT) != 0 {
                let space = polled.space(&sock).send_event.0;
                watch(space, crate::poll::ZMQ_POLLOUT);
                if sock.shared.is_some() {
                    // Signaled at the end of the socket.
                    watch(sock.notify.send_event.0, crate::poll::ZMQ_POLLOUT);
                }
            }
        }

        batches.retain(|b| !b.is_empty());

        Self {
            batches,
            handle_map,
        }
    }

    pub(crate) fn has_no_handles(&self) -> bool {
        self.batches.is_empty()
    }

    #[expect(dead_code)]
    pub(crate) fn handle_count(&self) -> usize {
        self.handle_map.len()
    }

    pub(crate) fn wait(
        &mut self,
        timeout_ms: libc::c_long,
        items: &mut [crate::poll::ZmqPollItem],
    ) -> std::os::raw::c_int {
        if self.batches.is_empty() {
            return 0;
        }

        let deadline = u64::try_from(timeout_ms)
            .ok()
            .map(|ms| Instant::now() + Duration::from_millis(ms));
        loop {
            let left = deadline.map(|end| end.saturating_duration_since(Instant::now()));
            let block = if self.batches.len() > 1 {
                Some(left.map_or(Self::SLICE, |left| left.min(Self::SLICE)))
            } else {
                left
            };
            let woken = self.block(block);

            let ready = self.scan(items);
            let ended = deadline.is_some_and(|end| Instant::now() >= end);
            // Another thread can have reset the event. The caller looks again.
            if ready > 0 || woken || ended {
                return ready;
            }
        }
    }

    /// Sleep until an event of the first batch fires; `None` has no timeout.
    /// False when the time is over.
    fn block(&self, timeout: Option<Duration>) -> bool {
        use windows::Win32::Foundation::WAIT_TIMEOUT;
        use windows::Win32::System::Threading::{INFINITE, WaitForMultipleObjects};

        // Rounded up, so that the last wait reaches the deadline.
        let wait_ms = timeout.map_or(INFINITE, |timeout| {
            u32::try_from(timeout.as_micros().div_ceil(1000)).unwrap_or(INFINITE - 1)
        });
        // SAFETY: the slice is borrowed for the call and holds 1 to 64
        // (MAXIMUM_WAIT_OBJECTS) open events of sockets in the poll items;
        // the caller keeps those sockets open for the whole poll.
        let rc = unsafe { WaitForMultipleObjects(&self.batches[0], false, wait_ms) };
        rc != WAIT_TIMEOUT
    }

    /// Mark the items whose events are signaled, and count them.
    fn scan(&self, items: &mut [crate::poll::ZmqPollItem]) -> std::os::raw::c_int {
        use windows::Win32::Foundation::WAIT_OBJECT_0;
        use windows::Win32::System::Threading::WaitForSingleObject;

        for item in items.iter_mut() {
            item.revents = 0;
        }

        let mut ready = 0;
        let handles = self.batches.iter().flatten();
        for (handle, &(index, kind)) in handles.zip(&self.handle_map) {
            // SAFETY: open event, as in `block`; a zero timeout only tests
            // the state.
            if unsafe { WaitForSingleObject(*handle, 0) } == WAIT_OBJECT_0 {
                ready += i32::from(items[index].revents == 0);
                items[index].revents |= kind;
            }
        }
        ready
    }
}

#[cfg(test)]
mod tests;
