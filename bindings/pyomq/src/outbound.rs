//! Message building for the send methods both socket classes share.

use std::sync::Arc;

use omq_tokio::{Message, SocketType};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::constants::SNDMORE;
use crate::conversions;
use crate::socket::SocketInner;

/// The pyzmq options of one send call.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SendArgs {
    pub(crate) flags: i32,
    pub(crate) copy: bool,
    pub(crate) track: bool,
}

/// A message ready to send, or `None` while an `SNDMORE` frame waits for the
/// rest, and the tracker to return.
pub(crate) type Outbound = (Option<Message>, Option<Py<PyAny>>);

impl SendArgs {
    fn reject_sndmore(self, message: &'static str) -> PyResult<()> {
        if self.flags & SNDMORE != 0 {
            return Err(PyValueError::new_err(message));
        }

        Ok(())
    }

    fn check_group(self, inner: &SocketInner) -> PyResult<()> {
        if !matches!(inner.socket_type, SocketType::Radio) {
            return Err(PyValueError::new_err(
                "group is only valid on RADIO sockets",
            ));
        }

        self.reject_sndmore("RADIO group send cannot use SNDMORE")
    }
}

/// One frame, with the group or routing id a `Frame` payload carries.
pub(crate) fn frame(
    inner: &Arc<SocketInner>,
    payload: &Bound<'_, PyAny>,
    args: SendArgs,
) -> PyResult<Outbound> {
    if matches!(inner.socket_type, SocketType::Radio) {
        let Some(group) = conversions::group_from_pyany(payload) else {
            return Err(PyValueError::new_err(
                "RADIO requires a group; pass group= or set Frame.group",
            ));
        };
        return group_frame(inner, payload, group, args);
    }

    let routing_id = conversions::routing_id_from_pyany(payload);
    if routing_id != 0 {
        return routed_frame(inner, payload, routing_id, args);
    }

    let (bytes, tracker) = conversions::payload_with_tracker(payload, args.copy, args.track)?;
    Ok((inner.build_or_buffer(bytes, args.flags), tracker))
}

pub(crate) fn group_frame(
    inner: &Arc<SocketInner>,
    payload: &Bound<'_, PyAny>,
    group: String,
    args: SendArgs,
) -> PyResult<Outbound> {
    args.check_group(inner)?;
    let (bytes, tracker) = conversions::payload_with_tracker(payload, args.copy, args.track)?;
    Ok((Some(Message::with_group(group, bytes)), tracker))
}

pub(crate) fn routed_frame(
    inner: &Arc<SocketInner>,
    payload: &Bound<'_, PyAny>,
    routing_id: u32,
    args: SendArgs,
) -> PyResult<Outbound> {
    args.reject_sndmore("routing_id send cannot use SNDMORE")?;
    let (bytes, tracker) = conversions::payload_with_tracker(payload, args.copy, args.track)?;
    let mut message = inner.build_or_buffer(bytes, args.flags);
    if routing_id != 0 {
        message = message.map(|message| message.with_routing_id(routing_id));
    }

    Ok((message, tracker))
}

pub(crate) fn multipart(
    inner: &Arc<SocketInner>,
    parts: &Bound<'_, PyAny>,
    args: SendArgs,
) -> PyResult<Outbound> {
    let (message, tracker) = if matches!(inner.socket_type, SocketType::Radio) {
        args.check_group(inner)?;
        conversions::radio_message_from_pyiterable(parts, args.copy, args.track)?
    } else {
        conversions::message_from_pyiterable(parts, args.copy, args.track)?
    };

    Ok((Some(message), tracker))
}

pub(crate) fn group_multipart(
    inner: &Arc<SocketInner>,
    parts: &Bound<'_, PyAny>,
    group: String,
    args: SendArgs,
) -> PyResult<Outbound> {
    args.check_group(inner)?;
    let (message, tracker) = conversions::message_from_pyiterable(parts, args.copy, args.track)?;
    if message.len() != 1 {
        return Err(PyValueError::new_err(
            "RADIO group send requires exactly one message part",
        ));
    }

    let body = message.part_bytes(0).expect("one-part message has a body");
    Ok((Some(Message::with_group(group, body)), tracker))
}

pub(crate) fn routed_multipart(
    parts: &Bound<'_, PyAny>,
    routing_id: u32,
    args: SendArgs,
) -> PyResult<Outbound> {
    let (message, tracker) = conversions::message_from_pyiterable(parts, args.copy, args.track)?;
    Ok((Some(message.with_routing_id(routing_id)), tracker))
}
