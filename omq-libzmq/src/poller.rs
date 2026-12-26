//! `zmq_poller_*` draft polling API.

use std::ffi::{c_int, c_short, c_void};
use std::mem::MaybeUninit;

use crate::error::{c_try, fail};
use crate::handle::{destroy_tagged, tagged};
use crate::poll::{
    ZMQ_POLLERR, ZMQ_POLLIN, ZMQ_POLLOUT, ZMQ_POLLPRI, ZmqFd, ZmqPollItem, invalid_fd,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PollerTarget {
    Socket(*mut c_void),
    Fd(ZmqFd),
}

impl PollerTarget {
    /// The target of a socket handle, or `ENOTSOCK`.
    fn socket(handle: *mut c_void) -> Result<Self, c_int> {
        // SAFETY: C callers pass null or a pointer from this API.
        unsafe { crate::handle::socket(handle) }?;
        Ok(Self::Socket(handle))
    }

    /// The target of a descriptor, or `EBADF`.
    fn fd(fd: ZmqFd) -> Result<Self, c_int> {
        #[cfg(unix)]
        let valid = fd >= 0;
        #[cfg(windows)]
        let valid = fd != invalid_fd();
        if valid {
            Ok(Self::Fd(fd))
        } else {
            Err(libc::EBADF)
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct PollerEntry {
    target: PollerTarget,
    user_data: *mut c_void,
    events: c_short,
}

// libzmq's socket_poller_t tag.
const POLLER_TAG: u32 = 0xcafe_babe;

/// Leads with a tag, so that a handle of another type or a destroyed
/// poller is refused instead of read as a poller.
#[repr(C)]
#[derive(Debug)]
struct ZmqPoller {
    tag: u32,
    entries: Vec<PollerEntry>,
}

impl Default for ZmqPoller {
    fn default() -> Self {
        Self {
            tag: POLLER_TAG,
            entries: Vec::new(),
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct ZmqPollerEvent {
    pub socket: *mut c_void,
    pub fd: ZmqFd,
    pub user_data: *mut c_void,
    pub events: c_short,
}

impl ZmqPollerEvent {
    /// An event of nothing.
    fn blank() -> Self {
        Self {
            socket: std::ptr::null_mut(),
            fd: invalid_fd(),
            user_data: std::ptr::null_mut(),
            events: 0,
        }
    }
}

/// `EINVAL` for flags that no poll knows.
fn check_events(events: c_short) -> Result<(), c_int> {
    if events & !(ZMQ_POLLIN | ZMQ_POLLOUT | ZMQ_POLLERR | ZMQ_POLLPRI) == 0 {
        Ok(())
    } else {
        Err(libc::EINVAL)
    }
}

// SAFETY: `ZmqPoller` is `#[repr(C)]` with its tag first, set to `POLLER_TAG` from
// `Default`, and C sees only boxes from `zmq_poller_new`.
unsafe impl crate::handle::Tagged for ZmqPoller {
    const TAG: u32 = POLLER_TAG;
}

impl ZmqPoller {
    /// The entry of a registered target, or `EINVAL`.
    fn position(&self, target: PollerTarget) -> Result<usize, c_int> {
        self.entries
            .iter()
            .position(|entry| entry.target == target)
            .ok_or(libc::EINVAL)
    }

    fn add(
        &mut self,
        target: PollerTarget,
        user_data: *mut c_void,
        events: c_short,
    ) -> Result<(), c_int> {
        if self.position(target).is_ok() {
            return Err(libc::EINVAL);
        }

        self.entries.push(PollerEntry {
            target,
            user_data,
            events,
        });
        Ok(())
    }

    fn modify(&mut self, target: PollerTarget, events: c_short) -> Result<(), c_int> {
        let index = self.position(target)?;
        self.entries[index].events = events;
        Ok(())
    }

    fn remove(&mut self, target: PollerTarget) -> Result<(), c_int> {
        let index = self.position(target)?;
        self.entries.remove(index);
        Ok(())
    }
}

/// Create an empty poller handle; release it with `zmq_poller_destroy`.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_new() -> *mut c_void {
    Box::into_raw(Box::<ZmqPoller>::default()).cast()
}

/// Release the poller and clear the caller's handle pointer; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_destroy(poller_p: *mut *mut c_void) -> c_int {
    // SAFETY: C callers pass null or a slot holding a pointer from this API.
    c_try!(unsafe { destroy_tagged::<ZmqPoller>(poller_p) });
    0
}

/// Return the number of registered poller items, or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_size(poller_ptr: *mut c_void) -> c_int {
    match unsafe { tagged::<ZmqPoller>(poller_ptr) } {
        Ok(p) => c_int::try_from(p.entries.len()).unwrap_or(c_int::MAX),
        Err(e) => fail(e),
    }
}

/// Register a socket with event interests and opaque user data; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_add(
    poller_ptr: *mut c_void,
    socket: *mut c_void,
    user_data: *mut c_void,
    events: c_short,
) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    let target = c_try!(PollerTarget::socket(socket));
    c_try!(check_events(events));
    c_try!(p.add(target, user_data, events));
    0
}

/// Replace a registered socket's event interests; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_modify(
    poller_ptr: *mut c_void,
    socket: *mut c_void,
    events: c_short,
) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    let target = c_try!(PollerTarget::socket(socket));
    c_try!(check_events(events));
    c_try!(p.modify(target, events));
    0
}

/// Remove a registered socket; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_remove(poller_ptr: *mut c_void, socket: *mut c_void) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    // First, so that a socket closed too early can still be removed.
    if let Err(errno) = p.remove(PollerTarget::Socket(socket)) {
        c_try!(PollerTarget::socket(socket));
        return fail(errno);
    }
    0
}

/// Register a native descriptor with event interests and user data; return zero or -1 with
/// errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_add_fd(
    poller_ptr: *mut c_void,
    fd: ZmqFd,
    user_data: *mut c_void,
    events: c_short,
) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    let target = c_try!(PollerTarget::fd(fd));
    c_try!(check_events(events));
    c_try!(p.add(target, user_data, events));
    0
}

/// Replace a registered descriptor's event interests; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_modify_fd(
    poller_ptr: *mut c_void,
    fd: ZmqFd,
    events: c_short,
) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    let target = c_try!(PollerTarget::fd(fd));
    c_try!(check_events(events));
    c_try!(p.modify(target, events));
    0
}

/// Remove a registered native descriptor; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_remove_fd(poller_ptr: *mut c_void, fd: ZmqFd) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    c_try!(p.remove(c_try!(PollerTarget::fd(fd))));
    0
}

/// Wait for one event using a millisecond timeout; return zero, or -1 with errno and a blank
/// event.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_wait(
    poller_ptr: *mut c_void,
    event: *mut ZmqPollerEvent,
    timeout: libc::c_long,
) -> c_int {
    if zmq_poller_wait_all(poller_ptr, event, 1, timeout) >= 0 {
        return 0;
    }
    if !event.is_null() {
        // SAFETY: event is non-null and points to one entry (caller contract).
        unsafe { event.write(ZmqPollerEvent::blank()) };
    }
    -1
}

/// Wait for at most `n_events` events using a millisecond timeout; return their count or -1
/// with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_wait_all(
    poller_ptr: *mut c_void,
    events_out: *mut ZmqPollerEvent,
    n_events: c_int,
    timeout: libc::c_long,
) -> c_int {
    let p = c_try!(unsafe { tagged::<ZmqPoller>(poller_ptr) });
    if events_out.is_null() {
        return fail(libc::EFAULT);
    }
    let Ok(n_events) = usize::try_from(n_events) else {
        return fail(libc::EINVAL);
    };

    let entries: Vec<&PollerEntry> = p.entries.iter().filter(|entry| entry.events != 0).collect();
    if entries.is_empty() || n_events == 0 {
        return wait_without_events(timeout);
    }

    let mut poll_items: Vec<ZmqPollItem> = entries.iter().map(|entry| entry.poll_item()).collect();
    let rc = crate::poll::zmq_poll(
        poll_items.as_mut_ptr(),
        c_int::try_from(poll_items.len()).unwrap_or(c_int::MAX),
        timeout,
    );
    if rc < 0 {
        return -1;
    }
    if rc == 0 {
        return fail(libc::EAGAIN);
    }

    // SAFETY: events_out points to at least n_events writable entries (caller contract), and
    // `MaybeUninit` takes entries that the caller left uninitialized.
    let out =
        unsafe { std::slice::from_raw_parts_mut(events_out.cast::<MaybeUninit<_>>(), n_events) };
    let mut found = 0;
    for (entry, item) in entries.iter().zip(&poll_items) {
        if item.revents != 0 && found < n_events {
            out[found].write(entry.event(item.revents));
            found += 1;
        }
    }
    for unused in &mut out[found..] {
        unused.write(ZmqPollerEvent::blank());
    }
    c_int::try_from(found).unwrap_or(c_int::MAX)
}

/// Wait when no event can be reported: the whole timeout and `EAGAIN`, as if
/// none had come, or `EFAULT` instead of waiting for ever.
fn wait_without_events(timeout: libc::c_long) -> c_int {
    if timeout < 0 {
        return fail(libc::EFAULT);
    }
    if crate::poll::zmq_poll(std::ptr::null_mut(), 0, timeout) < 0 {
        return -1;
    }
    fail(libc::EAGAIN)
}

impl PollerEntry {
    /// `zmq_poll` item for this entry; exactly one of socket and fd is set.
    fn poll_item(&self) -> ZmqPollItem {
        match self.target {
            PollerTarget::Socket(socket) => ZmqPollItem {
                socket,
                fd: invalid_fd(),
                events: self.events,
                revents: 0,
            },
            PollerTarget::Fd(fd) => ZmqPollItem {
                socket: std::ptr::null_mut(),
                fd,
                events: self.events,
                revents: 0,
            },
        }
    }

    /// Caller-visible event for this entry with the observed `revents`.
    fn event(&self, revents: c_short) -> ZmqPollerEvent {
        ZmqPollerEvent {
            socket: match self.target {
                PollerTarget::Socket(socket) => socket,
                PollerTarget::Fd(_) => std::ptr::null_mut(),
            },
            fd: match self.target {
                PollerTarget::Socket(_) => invalid_fd(),
                PollerTarget::Fd(fd) => fd,
            },
            user_data: self.user_data,
            events: revents,
        }
    }
}

/// Unsupported poller descriptor query; return -1 with EINVAL for valid arguments.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_poller_fd(poller_ptr: *mut c_void, fd: *mut ZmqFd) -> c_int {
    if fd.is_null() {
        return fail(libc::EFAULT);
    }

    if unsafe { tagged::<ZmqPoller>(poller_ptr) }.is_err() {
        return fail(libc::EFAULT);
    }

    fail(libc::EINVAL)
}

#[cfg(test)]
mod tests;
