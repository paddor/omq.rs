//! Unix notification fds: an eventfd per direction on Linux, a nonblocking
//! pipe per direction elsewhere.

use super::{NotifyHandle, ReadyCallback, SignalState};
#[cfg(target_os = "linux")]
use crate::socket::DEFAULT_HWM;
use std::os::raw::c_int;

/// Signal a notification fd: add one to an eventfd, or write one pipe byte.
#[inline]
fn signal_fd(fd: c_int) {
    #[cfg(target_os = "linux")]
    {
        let val: u64 = 1;
        // SAFETY: fd is a valid eventfd; writing 8 bytes atomically increments.
        unsafe {
            libc::write(fd, (&raw const val).cast::<libc::c_void>(), 8);
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let b: u8 = 1;
        // SAFETY: fd is a valid pipe write end; writing 1 byte signals.
        unsafe {
            libc::write(fd, (&raw const b).cast::<libc::c_void>(), 1);
        }
    }
}

/// Reset a notification fd: read the eventfd counter, or drain the pipe.
fn drain_fd(fd: c_int) {
    #[cfg(target_os = "linux")]
    {
        let mut buf = 0u64;
        // SAFETY: fd is a valid eventfd; 8-byte read drains the counter.
        unsafe {
            libc::read(fd, (&raw mut buf).cast::<libc::c_void>(), 8);
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: fd is a valid pipe read end; draining signal bytes.
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
            if n <= 0 {
                break;
            }
        }
    }
}

/// The descriptors of one direction, to signal, to wait on, and to reset.
#[derive(Clone, Copy)]
pub(crate) struct Notifier<'a> {
    poll_fd: std::os::unix::io::RawFd,
    signal_fd: std::os::unix::io::RawFd,
    state: &'a SignalState,
}

impl Notifier<'_> {
    #[inline]
    pub(crate) fn signal(self) {
        if self.signal_fd >= 0 && self.state.claim() {
            signal_fd(self.signal_fd);
        }
    }

    /// Reset the descriptor. The caller checks for input or space afterwards:
    /// nobody signals again what came before.
    pub(crate) fn drain(self) {
        if self.poll_fd < 0 {
            return;
        }

        drain_fd(self.poll_fd);
        self.state.reset();
    }

    /// Wait until the descriptor is readable or the timeout passes.
    /// `Err(EINTR)` when a signal handler interrupted the wait.
    pub(crate) fn wait_for_readable_or_signal(self, timeout_ms: c_int) -> Result<bool, c_int> {
        if self.poll_fd < 0 {
            return Ok(false);
        }

        let mut pfd = libc::pollfd {
            fd: self.poll_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: pfd is a valid single-element pollfd array.
        let rc = unsafe { libc::poll(&raw mut pfd, 1, timeout_ms) };

        if rc < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            return Err(libc::EINTR);
        }
        Ok(rc > 0)
    }
}

/// Readable (poll) and writable (signal) ends per direction. On Linux one
/// eventfd serves as both ends of a direction.
struct NotifyFds {
    recv_poll: c_int,
    recv_signal: c_int,
    send_poll: c_int,
    send_signal: c_int,
}

impl NotifyFds {
    #[cfg(target_os = "linux")]
    fn open() -> Option<Self> {
        // Non-semaphore: a single read returns the accumulated count
        // and resets to 0. This allows O(1) drain instead of O(N).
        // SAFETY: eventfd returns a valid fd on success, -1 on failure.
        // Close-on-exec keeps both out of child programs.
        let recv_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if recv_fd < 0 {
            return None;
        }

        // SAFETY: same as above.
        let send_fd =
            unsafe { libc::eventfd(DEFAULT_HWM as u32, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if send_fd < 0 {
            // SAFETY: recv_fd is a valid open fd from the successful eventfd call above.
            unsafe { libc::close(recv_fd) };
            return None;
        }

        Some(Self {
            recv_poll: recv_fd,
            recv_signal: recv_fd,
            send_poll: send_fd,
            send_signal: send_fd,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn open() -> Option<Self> {
        let mut fds = [-1i32; 2];
        // SAFETY: fds is a valid 2-element array; pipe() writes two fds into it on success.
        let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };

        if rc != 0 {
            return None;
        }

        // SAFETY: fds[0] and fds[1] are valid fds from the successful pipe() call.
        // Close-on-exec keeps them out of child programs.
        unsafe {
            libc::fcntl(fds[0], libc::F_SETFL, libc::O_NONBLOCK);
            libc::fcntl(fds[1], libc::F_SETFL, libc::O_NONBLOCK);
            libc::fcntl(fds[0], libc::F_SETFD, libc::FD_CLOEXEC);
            libc::fcntl(fds[1], libc::F_SETFD, libc::FD_CLOEXEC);
        }

        let (recv_read, recv_write) = (fds[0], fds[1]);
        // SAFETY: same as above.
        let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };

        if rc != 0 {
            // SAFETY: recv_read and recv_write are valid open fds.
            unsafe {
                libc::close(recv_read);
                libc::close(recv_write);
            }

            return None;
        }

        // SAFETY: fds[0] and fds[1] are valid fds from the successful pipe() call.
        // Close-on-exec keeps them out of child programs.
        unsafe {
            libc::fcntl(fds[0], libc::F_SETFL, libc::O_NONBLOCK);
            libc::fcntl(fds[1], libc::F_SETFL, libc::O_NONBLOCK);
            libc::fcntl(fds[0], libc::F_SETFD, libc::FD_CLOEXEC);
            libc::fcntl(fds[1], libc::F_SETFD, libc::FD_CLOEXEC);
        }

        Some(Self {
            recv_poll: recv_read,
            recv_signal: recv_write,
            send_poll: fds[0],
            send_signal: fds[1],
        })
    }
}

impl Drop for NotifyFds {
    fn drop(&mut self) {
        let directions = [
            (self.recv_poll, self.recv_signal),
            (self.send_poll, self.send_signal),
        ];

        for (poll, signal) in directions {
            // SAFETY: the fds were opened by `open` and are closed only here.
            unsafe { libc::close(poll) };
            if signal != poll {
                // SAFETY: as above; a shared eventfd was closed once already.
                unsafe { libc::close(signal) };
            }
        }
    }
}

pub(crate) struct UnixNotifyHandle {
    fds: NotifyFds,
    recv: SignalState,
    send: SignalState,
    ready: ReadyCallback,
}

impl UnixNotifyHandle {
    pub(crate) fn new() -> Option<Self> {
        NotifyFds::open().map(|fds| Self {
            fds,
            recv: SignalState::default(),
            send: SignalState::default(),
            ready: ReadyCallback::default(),
        })
    }
}

impl NotifyHandle for UnixNotifyHandle {
    #[inline]
    fn signal_recv(&self) {
        self.ready.fire();
        self.recv_notifier().signal();
    }

    fn signal_send(&self) {
        self.send_notifier().signal();
    }

    // Tasks and receive callbacks may still signal after socket close.
    // Their Arc owners keep the descriptors open until the final drop; the
    // ready callback stops here.
    fn close(&self) {
        self.ready.set(None);
    }

    fn recv_fd(&self) -> c_int {
        self.fds.recv_poll
    }

    fn send_fd(&self) -> c_int {
        self.fds.send_poll
    }

    #[inline]
    fn recv_notifier(&self) -> Notifier<'_> {
        Notifier {
            poll_fd: self.fds.recv_poll,
            signal_fd: self.fds.recv_signal,
            state: &self.recv,
        }
    }

    fn send_notifier(&self) -> Notifier<'_> {
        Notifier {
            poll_fd: self.fds.send_poll,
            signal_fd: self.fds.send_signal,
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

impl std::fmt::Debug for UnixNotifyHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnixNotifyHandle { .. }")
    }
}

/// The `pollfd` for a descriptor item.
fn descriptor_pollfd(item: &crate::poll::ZmqPollItem) -> libc::pollfd {
    let mut events: libc::c_short = 0;
    if (item.events & crate::poll::ZMQ_POLLIN) != 0 {
        events |= libc::POLLIN;
    }
    if (item.events & crate::poll::ZMQ_POLLOUT) != 0 {
        events |= libc::POLLOUT;
    }
    if (item.events & crate::poll::ZMQ_POLLERR) != 0 {
        events |= libc::POLLERR;
    }
    if (item.events & crate::poll::ZMQ_POLLPRI) != 0 {
        events |= libc::POLLPRI;
    }
    libc::pollfd {
        fd: item.fd,
        events,
        revents: 0,
    }
}

/// The `zmq_poll` events for a descriptor's `poll` result.
fn descriptor_revents(revents: libc::c_short) -> libc::c_short {
    let mut events = 0;
    if (revents & libc::POLLIN) != 0 {
        events |= crate::poll::ZMQ_POLLIN;
    }
    if (revents & libc::POLLOUT) != 0 {
        events |= crate::poll::ZMQ_POLLOUT;
    }
    if (revents & libc::POLLPRI) != 0 {
        events |= crate::poll::ZMQ_POLLPRI;
    }
    if (revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
        events |= crate::poll::ZMQ_POLLERR;
    }
    events
}

/// Check the descriptor items without waiting and add their events to
/// `revents`. Returns how many of them became ready through this check.
#[inline]
pub(crate) fn check_descriptors(items: &mut [crate::poll::ZmqPollItem]) -> i32 {
    let mut pfds: Vec<libc::pollfd> = items
        .iter()
        .filter(|item| item.socket.is_null() && item.fd >= 0)
        .map(descriptor_pollfd)
        .collect();
    if pfds.is_empty() {
        return 0;
    }
    // SAFETY: `pfds` is a valid pollfd array, and a zero timeout never blocks.
    let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, 0) };
    if rc <= 0 {
        return 0;
    }
    let mut ready = 0;
    let descriptors = items
        .iter_mut()
        .filter(|item| item.socket.is_null() && item.fd >= 0);
    for (item, pfd) in descriptors.zip(&pfds) {
        let events = descriptor_revents(pfd.revents);
        if events != 0 && item.revents == 0 {
            ready += 1;
        }
        item.revents |= events;
    }
    ready
}

/// Sleep for `timeout_ms`; negative sleeps for ever. `Err(EINTR)` when a signal
/// handler ended the sleep.
pub(crate) fn sleep_or_signal(timeout_ms: libc::c_long) -> Result<(), c_int> {
    // SAFETY: `poll` reads no descriptors when their count is zero.
    let rc = unsafe { libc::poll(std::ptr::null_mut(), 0, poll_timeout(timeout_ms)) };
    if rc < 0 { Err(libc::EINTR) } else { Ok(()) }
}

/// A `poll` timeout. A wait longer than `poll` can express ends early; the
/// caller loops until its own deadline.
fn poll_timeout(timeout_ms: libc::c_long) -> c_int {
    if timeout_ms < 0 {
        -1
    } else {
        c_int::try_from(timeout_ms).unwrap_or(c_int::MAX)
    }
}

pub(crate) struct PollWaiter {
    pfds: Vec<libc::pollfd>,
    map: Vec<(usize, libc::c_short)>, // (item_idx, zmq_event_type)
}

impl PollWaiter {
    pub(crate) fn new(
        items: &[crate::poll::ZmqPollItem],
        polled: &crate::poll::PolledItems<'_>,
    ) -> Self {
        let mut pfds = Vec::new();
        let mut map = Vec::new();

        for (i, item) in items.iter().enumerate() {
            if !item.socket.is_null() {
                let Some(sock) = crate::poll::item_socket(item) else {
                    continue;
                };

                let mut watch = |fd, event| {
                    if fd >= 0 {
                        pfds.push(libc::pollfd {
                            fd,
                            events: libc::POLLIN,
                            revents: 0,
                        });
                        map.push((i, event));
                    }
                };

                if (item.events & crate::poll::ZMQ_POLLIN) != 0 {
                    watch(sock.notify.recv_fd(), crate::poll::ZMQ_POLLIN);
                }

                if (item.events & crate::poll::ZMQ_POLLOUT) != 0 {
                    let space = polled.space(&sock).send_fd();
                    watch(space, crate::poll::ZMQ_POLLOUT);
                    if sock.shared.is_some() {
                        // Signaled at the end of the socket.
                        watch(sock.notify.send_fd(), crate::poll::ZMQ_POLLOUT);
                    }
                }
            } else if item.fd >= 0 {
                pfds.push(descriptor_pollfd(item));
                map.push((i, 0));
            }
        }

        Self { pfds, map }
    }

    pub(crate) fn has_no_handles(&self) -> bool {
        self.pfds.is_empty()
    }

    pub(crate) fn wait(
        &mut self,
        timeout_ms: libc::c_long,
        items: &mut [crate::poll::ZmqPollItem],
    ) -> std::os::raw::c_int {
        if self.pfds.is_empty() {
            return 0;
        }

        // SAFETY: pfds is a valid pollfd array; poll blocks until events or timeout.
        let rc = unsafe {
            libc::poll(
                self.pfds.as_mut_ptr(),
                self.pfds.len() as libc::nfds_t,
                poll_timeout(timeout_ms),
            )
        };

        if rc < 0 {
            return crate::error::fail(
                std::io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EINTR) as std::os::raw::c_int,
            );
        }

        if rc == 0 {
            return 0;
        }

        // Clear revents before accumulating results
        for item in items.iter_mut() {
            item.revents = 0;
        }

        let mut ready_count = 0i32;
        let mut counted = vec![false; items.len()];

        for (pfd_idx, pfd) in self.pfds.iter().enumerate() {
            if pfd.revents == 0 {
                continue;
            }

            let (item_idx, zmq_event) = self.map[pfd_idx];

            if zmq_event == 0 {
                // Raw fd item
                items[item_idx].revents |= descriptor_revents(pfd.revents);
            } else {
                // ZMQ socket item
                items[item_idx].revents |= zmq_event;
            }

            if items[item_idx].revents != 0 && !counted[item_idx] {
                counted[item_idx] = true;
                ready_count += 1;
            }
        }

        ready_count
    }
}
