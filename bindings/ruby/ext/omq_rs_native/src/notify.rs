use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// What wakes the threads and fibers that wait for a socket.
pub struct Signals {
    pub recv: PipeNotify,
    pub send: PipeNotify,
    pub monitor: PipeNotify,
    pub peer_connected: PipeNotify,
    pub all_peers_gone: PipeNotify,
    pub subscriber_joined: PipeNotify,
}

impl Signals {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            recv: PipeNotify::new()?,
            send: PipeNotify::new()?,
            monitor: PipeNotify::new()?,
            peer_connected: PipeNotify::new()?,
            all_peers_gone: PipeNotify::new()?,
            subscriber_joined: PipeNotify::new()?,
        })
    }

    fn all(&self) -> [&PipeNotify; 6] {
        [
            &self.recv,
            &self.send,
            &self.monitor,
            &self.peer_connected,
            &self.all_peers_gone,
            &self.subscriber_joined,
        ]
    }

    pub fn wake_all(&self) {
        for notify in self.all() {
            notify.force_wake();
        }
    }

    /// Whether a thread or fiber still waits, so that the descriptors must
    /// stay open: another file could get their numbers.
    pub fn has_waiters(&self) -> bool {
        self.all()
            .iter()
            .any(|notify| notify.waiters.load(Ordering::Acquire) > 0)
    }
}

pub struct PipeNotify {
    read_fd: RawFd,
    write_fd: RawFd,
    /// Whether a waiter wants a byte. Every write is an `AcqRel` swap: either
    /// `notify` sees the flag, or the check after `park_begin` sees the queue
    /// change that came before `notify`. With a plain store, the CPU may run
    /// that check first and lose the wake-up.
    parking: AtomicBool,
    /// Threads and fibers that wait or are about to. They share the flag and
    /// the pipe, and a byte wakes only one of them for sure.
    waiters: AtomicUsize,
    /// Whether [`fire`](Self::fire) was called.
    fired: AtomicBool,
}

unsafe impl Send for PipeNotify {}
unsafe impl Sync for PipeNotify {}

impl PipeNotify {
    pub fn new() -> io::Result<Self> {
        let mut fds = [0i32; 2];
        if create_pipe(&mut fds) != 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(Self {
            read_fd: fds[0],
            write_fd: fds[1],
            parking: AtomicBool::new(false),
            waiters: AtomicUsize::new(0),
            fired: AtomicBool::new(false),
        })
    }

    pub fn notify(&self) {
        if self.parking.swap(false, Ordering::AcqRel) {
            self.write_byte();
        }
    }

    pub fn force_wake(&self) {
        self.write_byte();
    }

    /// Report something that happens once. Who comes later sees it, too.
    pub fn fire(&self) {
        if !self.fired.swap(true, Ordering::AcqRel) {
            self.write_byte();
        }
    }

    pub fn has_fired(&self) -> bool {
        self.fired.load(Ordering::Acquire)
    }

    pub fn read_fd(&self) -> RawFd {
        self.read_fd
    }

    /// Ask for a byte on the next [`notify`](Self::notify). Check the queue
    /// again after this call and before waiting.
    pub fn park_begin(&self) {
        self.parking.swap(true, Ordering::AcqRel);
    }

    /// The queue had something after all. Other waiters still need the flag.
    pub fn cancel_park(&self) {
        if self.waiters.load(Ordering::Acquire) == 0 {
            self.parking.swap(false, Ordering::AcqRel);
        }
    }

    /// Join the waiters. Check the queue again after this call, unless it
    /// says that the next [`notify`](Self::notify) still writes a byte.
    pub fn wait_begin(&self) -> bool {
        self.waiters.fetch_add(1, Ordering::AcqRel);
        self.parking.load(Ordering::Acquire)
    }

    /// Leave the waiters. The caller may have taken the byte, so pass one on.
    pub fn wait_end(&self) {
        if self.waiters.fetch_sub(1, Ordering::AcqRel) > 1 {
            self.write_byte();
        }
    }

    pub fn clear(&self) {
        let mut buf = [0u8; 64];
        loop {
            let ret = unsafe {
                libc::read(
                    self.read_fd,
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if ret > 0 {
                continue;
            }
            if ret < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            break;
        }
    }

    fn write_byte(&self) {
        let val: u8 = 1;
        loop {
            let ret =
                unsafe { libc::write(self.write_fd, (&raw const val).cast::<libc::c_void>(), 1) };
            if ret >= 0 {
                break;
            }
            if std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break;
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn create_pipe(fds: &mut [RawFd; 2]) -> i32 {
    unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn create_pipe(fds: &mut [RawFd; 2]) -> i32 {
    let ret = unsafe { libc::pipe(fds.as_mut_ptr()) };
    if ret != 0 {
        return ret;
    }

    for fd in *fds {
        unsafe {
            libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK);
            libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
    }
    0
}

impl Drop for PipeNotify {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.read_fd);
            libc::close(self.write_fd);
        }
    }
}
