//! Tagged C handles. Context and socket pointers lead with a tag, so entry
//! points reject the wrong handle type, a closed handle, or a foreign pointer
//! with libzmq's errno instead of reading it as the wrong type.

use std::ffi::{c_int, c_void};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use crate::context::OmqContext;
use crate::error::ENOTSOCK;
use crate::socket::OmqSocket;

// libzmq's ctx_t and socket_base_t tags.
const CONTEXT_TAG: u32 = 0xabad_cafe;
const SOCKET_TAG: u32 = 0xbadd_ecaf;
/// A socket that several threads may use at once. Its own tag, so that the
/// other types need no second check.
const SHARED_SOCKET_TAG: u32 = 0xbadd_ec5a;
const DEAD_TAG: u32 = 0xdead_beef;

#[repr(C)]
pub(crate) struct Handle<T> {
    tag: AtomicU32,
    value: Arc<T>,
}

fn into_raw<T>(tag: u32, value: Arc<T>) -> *mut c_void {
    let tag = AtomicU32::new(tag);
    Arc::into_raw(Arc::new(Handle { tag, value }))
        .cast_mut()
        .cast()
}

/// # Safety
///
/// `ptr` must be null or readable for a handle tag. Like libzmq, a stale
/// pointer is caught only while its memory still holds the dead tag.
unsafe fn get<'a, T>(ptr: *mut c_void, tag: u32) -> Option<&'a Handle<T>> {
    if ptr.is_null() {
        return None;
    }

    // SAFETY: the caller guarantees the tag is readable; it sits at offset 0.
    // Relaxed: threads that pass a handle on synchronize themselves.
    if unsafe { AtomicU32::from_ptr(ptr.cast()) }.load(Ordering::Relaxed) != tag {
        return None;
    }

    // SAFETY: the tag matched, so this is a live handle of this type.
    Some(unsafe { &*ptr.cast::<Handle<T>>() })
}

/// # Safety
///
/// As for [`get`]. On success the handle must not be used again.
unsafe fn take<T>(ptr: *mut c_void, tag: u32) -> Option<Arc<T>> {
    // SAFETY: forwarded caller contract.
    let handle = unsafe { get::<T>(ptr, tag) }?;
    // Only one of several threads that close a thread-safe socket gets it.
    // Relaxed: as in `get`.
    handle
        .tag
        .compare_exchange(tag, DEAD_TAG, Ordering::Relaxed, Ordering::Relaxed)
        .ok()?;
    let value = handle.value.clone();
    // SAFETY: the handle came from `into_raw`, and only this call ends it.
    drop(unsafe { Arc::from_raw(ptr.cast::<Handle<T>>()) });

    Some(value)
}

pub(crate) fn socket_into_raw(socket: Arc<OmqSocket>) -> *mut c_void {
    let tag = match socket.shared {
        Some(_) => SHARED_SOCKET_TAG,
        None => SOCKET_TAG,
    };
    into_raw(tag, socket)
}

/// The socket of a handle that the application passed to a call.
pub(crate) struct SocketRef<'a> {
    handle: &'a Handle<OmqSocket>,
    /// This is an owner of the handle, which so outlives a `zmq_close`
    /// meanwhile. Only for a thread-safe socket: no other thread uses a socket
    /// of the other types, so none can close it.
    owned: bool,
}

impl Deref for SocketRef<'_> {
    type Target = Arc<OmqSocket>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.handle.value
    }
}

impl Drop for SocketRef<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.owned {
            release_shared_socket(self.handle);
        }
    }
}

#[inline(never)]
fn release_shared_socket(handle: &Handle<OmqSocket>) {
    // SAFETY: `shared_socket` counted this owner.
    unsafe { Arc::decrement_strong_count(std::ptr::from_ref(handle)) };
}

/// Borrow a socket handle, or `ENOTSOCK`.
///
/// # Safety
///
/// `ptr` must be null or readable for a handle tag.
#[inline]
pub(crate) unsafe fn socket<'a>(ptr: *mut c_void) -> Result<SocketRef<'a>, c_int> {
    // SAFETY: forwarded caller contract.
    match unsafe { get::<OmqSocket>(ptr, SOCKET_TAG) } {
        Some(handle) => Ok(SocketRef {
            handle,
            owned: false,
        }),
        // SAFETY: forwarded caller contract.
        None => unsafe { shared_socket(ptr) },
    }
}

/// # Safety
///
/// As for [`socket`].
#[inline(never)]
unsafe fn shared_socket<'a>(ptr: *mut c_void) -> Result<SocketRef<'a>, c_int> {
    // SAFETY: forwarded caller contract.
    let handle = unsafe { get::<OmqSocket>(ptr, SHARED_SOCKET_TAG) }.ok_or(ENOTSOCK)?;
    // SAFETY: the tag matched, so this pointer is one of `into_raw`, and the
    // caller guarantees that it did not become stale since.
    unsafe { Arc::increment_strong_count(ptr.cast::<Handle<OmqSocket>>()) };
    Ok(SocketRef {
        handle,
        owned: true,
    })
}

/// End a socket handle and return its socket, or `ENOTSOCK`. The memory is
/// freed unless another thread still uses it.
///
/// # Safety
///
/// As for [`socket`]. On success `ptr` must not be used again.
pub(crate) unsafe fn take_socket(ptr: *mut c_void) -> Result<Arc<OmqSocket>, c_int> {
    // SAFETY: forwarded caller contract.
    unsafe { take(ptr, SOCKET_TAG).or_else(|| take(ptr, SHARED_SOCKET_TAG)) }.ok_or(ENOTSOCK)
}

pub(crate) fn context_into_raw(context: Arc<OmqContext>) -> *mut c_void {
    into_raw(CONTEXT_TAG, context)
}

/// Borrow a context handle, or `EFAULT`.
///
/// # Safety
///
/// `ptr` must be null or readable for a handle tag.
pub(crate) unsafe fn context<'a>(ptr: *mut c_void) -> Result<&'a Arc<OmqContext>, c_int> {
    // SAFETY: forwarded caller contract.
    let handle = unsafe { get(ptr, CONTEXT_TAG) }.ok_or(libc::EFAULT)?;
    Ok(&handle.value)
}

/// Free a context handle and return its context, or `EFAULT`.
///
/// # Safety
///
/// As for [`context`]. On success `ptr` must not be used again.
pub(crate) unsafe fn take_context(ptr: *mut c_void) -> Result<Arc<OmqContext>, c_int> {
    // SAFETY: forwarded caller contract.
    unsafe { take(ptr, CONTEXT_TAG) }.ok_or(libc::EFAULT)
}

/// A C object handed out as a plain box, without the shared [`Handle`].
///
/// # Safety
///
/// Implementors are `#[repr(C)]`, start with a `u32` tag, set it to `TAG`
/// while live, and reach C only through `Box::into_raw`.
pub(crate) unsafe trait Tagged {
    const TAG: u32;
}

/// Borrow a tagged object, or `EFAULT`.
///
/// # Safety
///
/// `ptr` must be null or readable for a handle tag. Like libzmq, a stale
/// pointer is caught only while its memory still holds the dead tag.
pub(crate) unsafe fn tagged<'a, T: Tagged>(ptr: *mut c_void) -> Result<&'a mut T, c_int> {
    // SAFETY: the caller guarantees the tag is readable; it sits at offset 0.
    if ptr.is_null() || unsafe { *ptr.cast::<u32>() } != T::TAG {
        return Err(libc::EFAULT);
    }

    // SAFETY: the tag matched, so this is a live object of this type.
    Ok(unsafe { &mut *ptr.cast::<T>() })
}

/// Free the tagged object in `slot` and null the slot, or `EFAULT`.
///
/// # Safety
///
/// `slot` must be null or writable, and its value as for [`tagged`].
pub(crate) unsafe fn destroy_tagged<T: Tagged>(slot: *mut *mut c_void) -> Result<(), c_int> {
    if slot.is_null() {
        return Err(libc::EFAULT);
    }

    // SAFETY: slot is non-null (checked above).
    let ptr = unsafe { *slot };
    // SAFETY: forwarded caller contract.
    unsafe { tagged::<T>(ptr) }?;
    // SAFETY: the tag matched, so ptr came from Box::into_raw. It is marked
    // dead before the memory is released.
    unsafe {
        std::ptr::write_volatile(ptr.cast::<u32>(), DEAD_TAG);
        drop(Box::from_raw(ptr.cast::<T>()));
        *slot = std::ptr::null_mut();
    }

    Ok(())
}

#[cfg(test)]
mod tests;
