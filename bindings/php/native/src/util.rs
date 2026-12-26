//! Value conversions and a scoped `zmq_msg_t`.

use std::borrow::Cow;
use std::ffi::{CString, c_int, c_void};

use ext_php_rs::prelude::*;
use ext_php_rs::types::Zval;

use ext_php_rs::exception::PhpException;
use ext_php_rs::zend::ce;
use omq_zmq::ZmqIovec;

use crate::errors::socket_misuse;

pub(crate) const ZMQ_SNDMORE: c_int = 2;

/// Run `f` over the bytes of a PHP value: strings without a copy, other
/// scalars through PHP's string conversion.
pub(crate) fn with_bytes<T>(value: &Zval, f: impl FnOnce(&[u8]) -> T) -> PhpResult<T> {
    // The common case, without the `Cow`.
    if let Some(string) = value.zend_str() {
        return Ok(f(string.as_bytes()));
    }

    to_bytes(value).map(|bytes| f(&bytes))
}

/// The bytes of a PHP value, as for [`with_bytes`].
pub(crate) fn to_bytes(value: &Zval) -> PhpResult<Cow<'_, [u8]>> {
    // `foreach ($parts as &$part)` leaves a reference in the array.
    let value = value.dereference();
    if let Some(string) = value.zend_str() {
        return Ok(Cow::Borrowed(string.as_bytes()));
    }
    if value.is_null() {
        return Ok(Cow::Borrowed(&[]));
    }

    // Scalars convert as PHP would; arrays, objects, and resources are a
    // TypeError, as with ext-zmq's string parameters.
    let string = value
        .is_scalar()
        .then(|| value.coerce_to_string())
        .flatten()
        .ok_or_else(|| {
            let kind = value.get_type();
            PhpException::new(
                format!("Argument must be of type string, {kind} given"),
                0,
                ce::type_error(),
            )
        })?;
    Ok(Cow::Owned(string.into_bytes()))
}

/// A part for [`send_whole`]. It must not outlive `bytes`.
pub(crate) fn buffer(bytes: &[u8]) -> ZmqIovec {
    ZmqIovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    }
}

/// Send all parts as one message, or none of them. The C library keeps the
/// parts it took when a later one fails, and puts them before the next message.
pub(crate) fn send_whole(socket: *mut c_void, parts: &mut [ZmqIovec], flags: c_int) -> c_int {
    omq_zmq::zmq_sendiov(socket, parts.as_mut_ptr(), parts.len(), flags | ZMQ_SNDMORE)
}

/// A PHP integer as a C int.
pub(crate) fn c_int_arg(value: i64, what: &str) -> PhpResult<c_int> {
    c_int::try_from(value).map_err(|_| socket_misuse(&format!("{what} is out of range")))
}

/// An endpoint for the C API; NUL bytes are rejected.
pub(crate) fn c_endpoint(dsn: &str) -> PhpResult<CString> {
    CString::new(dsn).map_err(|_| socket_misuse("Endpoint contains a NUL byte"))
}

const ZMQ_MSG_WORDS: usize = 64 / size_of::<usize>();

/// An initialized `zmq_msg_t`, closed on drop.
#[derive(Debug)]
pub(crate) struct Msg([usize; ZMQ_MSG_WORDS]);

impl Msg {
    pub(crate) fn new() -> Self {
        let mut msg = Self([0; ZMQ_MSG_WORDS]);
        // zmq_msg_init only fails for a null pointer.
        omq_zmq::zmq_msg_init(msg.as_mut_ptr());
        msg
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut omq_zmq::OmqMsgRepr {
        self.0.as_mut_ptr().cast()
    }

    fn as_ptr(&self) -> *const omq_zmq::OmqMsgRepr {
        self.0.as_ptr().cast()
    }

    /// The frame's bytes.
    pub(crate) fn as_bytes(&mut self) -> &[u8] {
        let len = omq_zmq::zmq_msg_size(self.as_ptr());
        let data = omq_zmq::zmq_msg_data(self.as_mut_ptr()).cast::<u8>();
        if data.is_null() || len == 0 {
            return &[];
        }

        // SAFETY: the message owns `len` bytes at `data` until it changes,
        // which needs `&mut self`.
        unsafe { std::slice::from_raw_parts(data, len) }
    }

    pub(crate) fn more(&self) -> bool {
        omq_zmq::zmq_msg_more(self.as_ptr()) != 0
    }
}

impl Drop for Msg {
    fn drop(&mut self) {
        omq_zmq::zmq_msg_close(self.as_mut_ptr());
    }
}
