//! `zmq_socket_monitor` and related peer-state calls.

use super::OmqSocket;
use crate::error::{ETERM, c_try, fail, map_omq_err};
use std::ffi::{CStr, c_int, c_void};
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Start monitoring events on `sock`, publishing them as two-frame messages
/// on an inproc PAIR socket bound to `addr`.
///
/// Frame layout (libzmq v1 monitor protocol):
///   frame 1: `event_id` (`u16` LE) + value (`i32` LE) = 6 bytes
///   frame 2: endpoint string (UTF-8)
#[unsafe(no_mangle)]
pub extern "C" fn zmq_socket_monitor(
    sock_ptr: *mut c_void,
    addr: *const libc::c_char,
    events: c_int,
) -> c_int {
    if sock_ptr.is_null() {
        return fail(crate::error::ENOTSOCK);
    }

    // SAFETY: C callers pass null or a pointer from this API.
    let sock = c_try!(unsafe { crate::handle::socket(sock_ptr) });
    let Ok(events_mask) = u16::try_from(events) else {
        return fail(libc::EINVAL);
    };
    // addr == NULL means stop monitoring.
    if addr.is_null() {
        c_try!(stop_monitor(sock));
        return 0;
    }

    // SAFETY: addr is non-null (checked above); caller guarantees a valid C string.
    let Ok(addr_str) = unsafe { CStr::from_ptr(addr) }.to_str() else {
        return fail(libc::EINVAL);
    };

    let endpoint =
        c_try!(omq_tokio::Endpoint::from_str(addr_str).map_err(|error| map_omq_err(&error)));
    if !matches!(endpoint, omq_tokio::Endpoint::Inproc { .. }) {
        return fail(crate::error::EPROTONOSUPPORT);
    }

    // A new monitor replaces the old one.
    c_try!(stop_monitor(sock));

    let Some(monitor_ctx) = sock.ctx.io_context().cloned() else {
        return fail(ETERM);
    };

    let (attach, stream) = oneshot::channel();
    let attach = match sock.inner.get() {
        Some(inner) => {
            let _ = attach.send(inner.monitor());
            None
        }
        None => Some(attach),
    };
    let running = c_try!(crate::blocking::run(&sock.ctx, async move {
        // Create a PAIR socket for publishing events, bind it to addr.
        let pair = monitor_ctx.socket(
            omq_tokio::SocketType::Pair,
            omq_tokio::Options::default().linger(std::time::Duration::from_millis(100)),
        );
        pair.bind(endpoint).await?;

        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(forward_events(stream, pair, events_mask, stopped));
        Ok(RunningMonitor { stop, task, attach })
    }));
    let running = c_try!(running.map_err(|error: omq_tokio::Error| map_omq_err(&error)));

    match sock.monitor.lock() {
        Ok(mut monitor) => *monitor = Some(running),
        Err(_) => return fail(ETERM),
    }

    0
}

/// `ZMQ_EVENT_MONITOR_STOPPED`.
const MONITOR_STOPPED: u16 = 0x0400;

/// The task that publishes the events of a socket. It ends with the socket, or
/// when told to stop.
#[derive(Debug)]
pub(crate) struct RunningMonitor {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
    /// Takes the events of the backend socket once there is one. A monitor
    /// must not fix the options of its socket.
    attach: Option<oneshot::Sender<omq_tokio::MonitorStream>>,
}

/// Give a monitor that was started early the events of the new backend socket.
pub(super) fn attach_monitor(sock: &OmqSocket, inner: &omq_tokio::Socket) -> Result<(), c_int> {
    let mut running = sock.monitor.lock().map_err(|_| ETERM)?;
    if let Some(attach) = running.as_mut().and_then(|running| running.attach.take()) {
        let _ = attach.send(inner.monitor());
    }
    Ok(())
}

/// End the monitor of `sock`, if any. Its address is free afterwards, and it
/// has published `ZMQ_EVENT_MONITOR_STOPPED`.
fn stop_monitor(sock: &Arc<OmqSocket>) -> Result<(), c_int> {
    let running = sock.monitor.lock().map_err(|_| ETERM)?.take();
    let Some(RunningMonitor { stop, task, .. }) = running else {
        return Ok(());
    };
    let _ = stop.send(());
    crate::blocking::run(&sock.ctx, async move {
        let _ = task.await;
    })
}

async fn forward_events(
    stream: oneshot::Receiver<omq_tokio::MonitorStream>,
    pair: omq_tokio::Socket,
    events_mask: u16,
    stopped: oneshot::Receiver<()>,
) {
    let stopped = async {
        // A dropped sender is a closed socket, which reports its own end.
        if stopped.await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let events = async {
        let Ok(mut stream) = stream.await else {
            // Closed before it had a backend socket to report the end.
            return true;
        };
        while let Some(event) = next_monitor_event(&mut stream).await {
            if !publish_event(&pair, &event, events_mask).await {
                break;
            }
        }
        false
    };

    let stop = tokio::select! {
        biased;
        () = stopped => true,
        stop = events => stop,
    };
    if stop && events_mask & MONITOR_STOPPED != 0 {
        // Not `send`: nobody may be there to read, and the caller waits.
        let _ = pair.try_send(monitor_frame(MONITOR_STOPPED, 0, ""));
    }
    let _ = pair.close().await;
}

/// Whether the monitor goes on.
async fn publish_event(
    pair: &omq_tokio::Socket,
    event: &omq_tokio::MonitorEvent,
    events_mask: u16,
) -> bool {
    for (event_id, value, endpoint) in monitor_events_to_zmq(event) {
        if events_mask != 0xFFFF && (events_mask & event_id) == 0 {
            continue;
        }
        let frame = monitor_frame(event_id, value, &endpoint);
        if pair.send(frame).await.is_err() {
            return false;
        }
    }
    true
}

async fn next_monitor_event(
    stream: &mut omq_tokio::MonitorStream,
) -> Option<omq_tokio::MonitorEvent> {
    loop {
        match stream.recv().await {
            Ok(event) => return Some(event),
            Err(omq_tokio::MonitorRecvError::Lagged(_)) => {}
            Err(_) => return None,
        }
    }
}

/// Configure a version-1 socket monitor; other versions return ENOTSUP.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_socket_monitor_versioned(
    sock_ptr: *mut c_void,
    addr: *const libc::c_char,
    events: u64,
    event_version: c_int,
    _type: c_int,
) -> c_int {
    if event_version != 1 || events > c_int::MAX as u64 {
        return fail(crate::error::ENOTSUP);
    }

    zmq_socket_monitor(sock_ptr, addr, events as c_int)
}

/// Unsupported pipe-statistics request; return -1 with ENOTSUP for a valid socket.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_socket_monitor_pipes_stats(sock_ptr: *mut c_void) -> c_int {
    if sock_ptr.is_null() {
        return fail(crate::error::ENOTSOCK);
    }

    fail(crate::error::ENOTSUP)
}

/// Unsupported peer-state query; return -1 with ENOTSUP for a valid socket.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_socket_get_peer_state(
    socket: *mut c_void,
    _routing_id: *const c_void,
    _routing_id_size: usize,
) -> c_int {
    if socket.is_null() {
        return fail(crate::error::ENOTSOCK);
    }

    fail(crate::error::ENOTSUP)
}

/// A native delay records both a failed dial and its scheduled retry.
fn monitor_events_to_zmq(
    event: &omq_tokio::MonitorEvent,
) -> impl Iterator<Item = (u16, i32, String)> {
    let retry = if let omq_tokio::MonitorEvent::ConnectDelayed {
        endpoint, retry_in, ..
    } = event
    {
        let milliseconds = i32::try_from(retry_in.as_millis()).unwrap_or(i32::MAX);
        Some((0x0004, milliseconds, endpoint.to_string()))
    } else {
        None
    };
    [monitor_event_to_zmq(event), retry].into_iter().flatten()
}

fn monitor_event_to_zmq(ev: &omq_tokio::MonitorEvent) -> Option<(u16, i32, String)> {
    use omq_tokio::MonitorEvent;
    match ev {
        MonitorEvent::BindFailed { endpoint, failure } => {
            Some((0x0010, monitor_failure_errno(failure), endpoint.to_string()))
        }
        MonitorEvent::AcceptFailed {
            endpoint, failure, ..
        } => Some((0x0040, monitor_failure_errno(failure), endpoint.to_string())),
        MonitorEvent::EndpointClosed { endpoint } => Some((0x0080, 0, endpoint.to_string())),
        MonitorEvent::Listening { endpoint } => Some((0x0008, 0, endpoint.to_string())),
        MonitorEvent::Accepted { endpoint, .. } => Some((0x0020, 0, endpoint.to_string())),
        MonitorEvent::Connected { endpoint, .. } => Some((0x0001, 0, endpoint.to_string())),
        MonitorEvent::ConnectDelayed { endpoint, .. } => Some((0x0002, 0, endpoint.to_string())),
        MonitorEvent::HandshakeSucceeded { endpoint, .. } => {
            Some((0x1000, 0, endpoint.to_string()))
        }
        MonitorEvent::HandshakeFailed {
            endpoint,
            auth_status,
            ..
        } => {
            let (event, value) = auth_status.map_or((0x2000, 0), |status| {
                (0x4000, authentication_status_code(status))
            });
            Some((event, value, endpoint.to_string()))
        }
        MonitorEvent::Disconnected { endpoint, .. } => Some((0x0200, 0, endpoint.to_string())),
        MonitorEvent::Closed => Some((MONITOR_STOPPED, 0, String::new())),
        _ => None,
    }
}

fn monitor_frame(event_id: u16, value: i32, endpoint: &str) -> omq_tokio::Message {
    let mut header = [0u8; 6];
    header[0..2].copy_from_slice(&event_id.to_le_bytes());
    header[2..6].copy_from_slice(&value.to_le_bytes());

    omq_tokio::Message::multipart([
        bytes::Bytes::copy_from_slice(&header),
        bytes::Bytes::copy_from_slice(endpoint.as_bytes()),
    ])
}

fn monitor_failure_errno(failure: &omq_tokio::MonitorFailure) -> i32 {
    if failure.os_error.is_none() {
        match failure.kind {
            std::io::ErrorKind::InvalidInput => return libc::EINVAL,
            std::io::ErrorKind::Unsupported => return crate::error::EPROTONOSUPPORT,
            _ => {}
        }
    }
    let error = failure.os_error.map_or_else(
        || std::io::Error::from(failure.kind),
        std::io::Error::from_raw_os_error,
    );
    crate::error::map_io_err(&error)
}

fn authentication_status_code(status: omq_tokio::AuthenticationStatus) -> i32 {
    use omq_tokio::AuthenticationStatus;
    match status {
        AuthenticationStatus::Success => 200,
        AuthenticationStatus::TemporaryFailure => 300,
        AuthenticationStatus::Denied => 400,
        _ => 500,
    }
}

#[cfg(test)]
mod auth_tests;

#[cfg(test)]
mod lifecycle_tests;
