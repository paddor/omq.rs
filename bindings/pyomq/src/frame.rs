//! Python Frame/Message object backed by an OMQ payload.

use bytes::Bytes;
use omq_tokio::message::MAX_INLINE_PAYLOAD;
use omq_tokio::{Payload, PayloadMut};
use pyo3::basic::CompareOp;
use pyo3::exceptions::PyBufferError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyMemoryView};
use std::ffi::{c_int, c_void};

#[pyclass(module = "pyomq._native")]
pub struct Frame {
    data: FrameData,
    /// Shared bytes that read-only views from before a copy may still use.
    retired: Vec<Payload>,
    more: bool,
    routing_id: u32,
    group: Option<String>,
    tracker: Option<Py<PyAny>>,
}

/// A frame's bytes. Buffer views of bytes the frame alone owns are writable,
/// as in pyzmq. Shared bytes are copied for the first writable view.
enum FrameData {
    /// Bytes other owners may read: views are read-only. Always heap bytes,
    /// so moving the payload leaves views valid.
    Shared(Payload),
    /// Bytes the frame alone owns. `lent` once a view was exported: Python
    /// may write through it at any time.
    Owned { bytes: PayloadMut, lent: bool },
}

impl FrameData {
    fn new(payload: Payload) -> Self {
        match payload.try_into_mut() {
            Ok(bytes) => Self::Owned { bytes, lent: false },
            Err(payload) => Self::Shared(payload),
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Shared(payload) => payload.as_slice(),
            Self::Owned { bytes, .. } => bytes,
        }
    }

    /// Bytes for a send, and the data the frame keeps. Bytes a view may
    /// still change are copied; others are shared with the send.
    fn share(self) -> (Self, Bytes) {
        match self {
            Self::Shared(payload) => {
                let bytes = payload.as_bytes();
                (Self::Shared(payload), bytes)
            }
            // Inline bytes would move with the frame. Copying them is as
            // cheap as sharing.
            Self::Owned { bytes, lent } if lent || bytes.len() <= MAX_INLINE_PAYLOAD => {
                let copy = Bytes::copy_from_slice(&bytes);
                (Self::Owned { bytes, lent }, copy)
            }
            Self::Owned { bytes, .. } => Self::Shared(Payload::from(bytes)).share(),
        }
    }

    /// Pointer, length and read-only flag for a buffer view.
    fn export(&mut self) -> (*mut c_void, usize, bool) {
        match self {
            // The C API takes `*mut c_void`; the view is marked read-only.
            Self::Shared(payload) => {
                let bytes = payload.as_slice();
                (bytes.as_ptr().cast_mut().cast(), bytes.len(), true)
            }
            Self::Owned { bytes, lent } => {
                *lent = true;
                (bytes.as_mut_ptr().cast(), bytes.len(), false)
            }
        }
    }
}

impl Default for FrameData {
    fn default() -> Self {
        Self::Shared(Payload::new())
    }
}

impl Frame {
    fn with_data(data: FrameData, more: bool, routing_id: u32, group: Option<String>) -> Self {
        Self {
            data,
            retired: Vec::new(),
            more,
            routing_id,
            group,
            tracker: None,
        }
    }

    pub(crate) fn from_bytes(data: Bytes) -> Self {
        Self::with_data(FrameData::Shared(Payload::from_bytes(data)), false, 0, None)
    }

    pub(crate) fn from_payload_more(data: Payload, more: bool) -> Self {
        Self::with_data(FrameData::new(data), more, 0, None)
    }

    pub(crate) fn from_payload_more_routing(data: Payload, more: bool, routing_id: u32) -> Self {
        Self::with_data(FrameData::new(data), more, routing_id, None)
    }

    pub(crate) fn from_payload_more_routing_group(
        data: Payload,
        more: bool,
        routing_id: u32,
        group: String,
    ) -> Self {
        Self::with_data(FrameData::new(data), more, routing_id, Some(group))
    }

    /// The frame's bytes for a send or another frame. While a buffer view
    /// may write them, the result is a copy.
    pub(crate) fn share_bytes(&mut self) -> Bytes {
        let (data, bytes) = std::mem::take(&mut self.data).share();
        self.data = data;
        bytes
    }

    /// Own the frame's bytes for a writable view. Shared bytes are copied,
    /// and kept while read-only views exported before may point at them.
    fn make_owned(&mut self) {
        let FrameData::Shared(shared) = &mut self.data else {
            return;
        };

        let bytes = match std::mem::take(shared).try_into_mut() {
            Ok(bytes) => bytes,
            Err(shared) => {
                let copy = PayloadMut::from(shared.as_slice().to_vec());
                self.retired.push(shared);
                copy
            }
        };
        self.data = FrameData::Owned { bytes, lent: false };
    }

    fn data(&self) -> &[u8] {
        self.data.as_slice()
    }

    pub(crate) fn routing_id_value(&self) -> u32 {
        self.routing_id
    }

    pub(crate) fn group_value(&self) -> Option<String> {
        self.group.clone()
    }

    pub(crate) fn tracker_clone(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.tracker.as_ref().map(|tracker| tracker.clone_ref(py))
    }
}

#[pymethods]
impl Frame {
    #[new]
    #[pyo3(signature = (data=None, track=false, copy=None, copy_threshold=None))]
    fn new(
        py: Python<'_>,
        data: Option<&Bound<'_, PyAny>>,
        track: bool,
        copy: Option<bool>,
        copy_threshold: Option<usize>,
    ) -> PyResult<Self> {
        let mut frame = if let Some(data) = data {
            let bytes = crate::conversions::bytes_from_pyany(data, false)?;
            let copy = copy.unwrap_or(bytes.len() < copy_threshold.unwrap_or(65_536));
            if copy {
                // The copy is the frame's alone, so its views are writable.
                let bytes = PayloadMut::from(bytes.to_vec());
                Self::with_data(FrameData::Owned { bytes, lent: false }, false, 0, None)
            } else if track {
                let (bytes, tracker) = crate::tracker::track(py, bytes)?;
                let mut frame = Self::from_bytes(bytes);
                frame.tracker = Some(tracker);
                frame
            } else {
                Self::from_bytes(bytes)
            }
        } else {
            Self::from_payload_more(Payload::new(), false)
        };
        if track && frame.tracker.is_none() {
            frame.tracker = Some(crate::tracker::finished(py)?);
        }
        Ok(frame)
    }

    #[getter]
    fn bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.data())
    }

    #[getter]
    fn buffer<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyMemoryView>> {
        PyMemoryView::from(slf.as_any())
    }

    #[getter]
    fn more(&self) -> bool {
        self.more
    }

    #[getter]
    fn routing_id(&self) -> u32 {
        self.routing_id
    }

    #[setter]
    fn set_routing_id(&mut self, routing_id: u32) {
        self.routing_id = routing_id;
    }

    #[getter]
    fn group(&self) -> Option<String> {
        self.group.clone()
    }

    #[setter]
    fn set_group(&mut self, group: Option<String>) {
        self.group = group;
    }

    #[getter]
    fn tracker<'py>(&self, py: Python<'py>) -> Bound<'py, PyAny> {
        self.tracker.as_ref().map_or_else(
            || py.None().bind(py).clone(),
            |tracker| tracker.bind(py).clone(),
        )
    }

    fn _track_received(&mut self, py: Python<'_>) -> PyResult<()> {
        self.tracker = Some(crate::tracker::finished(py)?);
        Ok(())
    }

    fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.data())
    }

    fn __len__(&self) -> usize {
        self.data().len()
    }

    fn __bool__(&self) -> bool {
        !self.data().is_empty()
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let bytes_repr = PyBytes::new(py, self.data()).repr()?.to_string();
        Ok(format!("<zmq.Frame({bytes_repr})>"))
    }

    fn __richcmp__<'py>(
        &self,
        py: Python<'py>,
        other: &Bound<'py, PyAny>,
        op: CompareOp,
    ) -> PyResult<Bound<'py, PyAny>> {
        if matches!(op, CompareOp::Eq | CompareOp::Ne)
            && let Ok(other_frame) = other.cast::<Self>()
        {
            let eq = self.data() == other_frame.borrow().data();
            let result = if matches!(op, CompareOp::Eq) { eq } else { !eq };
            return Ok(PyBool::new(py, result).to_owned().into_any());
        }
        Ok(py.NotImplemented().bind(py).clone())
    }

    // No `__releasebuffer__`: NumPy then asks the frame for a writable
    // buffer instead of wrapping it in a read-only memoryview first.
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        if view.is_null() {
            return Err(PyBufferError::new_err("view is null"));
        }

        let mut frame = slf
            .try_borrow_mut()
            .map_err(|_| PyBufferError::new_err("Frame is in use"))?;
        if flags & ffi::PyBUF_WRITABLE == ffi::PyBUF_WRITABLE {
            frame.make_owned();
        }
        let (data, len, readonly) = frame.data.export();
        // SAFETY: `view` is non-null. `PyBuffer_FillInfo` stores a new
        // reference to `slf`, so the frame outlives the view. The frame never
        // replaces bytes it lent writable, and keeps shared bytes it replaced
        // in `retired`, so the view's bytes stay valid. Owned bytes are the
        // frame's alone; shared bytes are exported read-only.
        let result = unsafe {
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                data,
                len as ffi::Py_ssize_t,
                c_int::from(readonly),
                flags,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(PyErr::fetch(slf.py()))
        }
    }
}
