//! Native monitor events as the version 1 events of libzmq.

use std::collections::HashMap;
use std::ffi::c_int;

use omq_tokio::{AuthenticationStatus, DisconnectReason, Endpoint, MonitorEvent, PeerIdent};

use crate::error::EINPROGRESS;

const CONNECTED: u16 = 0x0001;
const CONNECT_DELAYED: u16 = 0x0002;
const CONNECT_RETRIED: u16 = 0x0004;
const LISTENING: u16 = 0x0008;
const BIND_FAILED: u16 = 0x0010;
const ACCEPTED: u16 = 0x0020;
const ACCEPT_FAILED: u16 = 0x0040;
const CLOSED: u16 = 0x0080;
const DISCONNECTED: u16 = 0x0200;
pub(super) const MONITOR_STOPPED: u16 = 0x0400;
const HANDSHAKE_FAILED_NO_DETAIL: u16 = 0x0800;
const HANDSHAKE_SUCCEEDED: u16 = 0x1000;
const HANDSHAKE_FAILED_PROTOCOL: u16 = 0x2000;
const HANDSHAKE_FAILED_AUTH: u16 = 0x4000;

const PROTOCOL_ERROR_ZMTP_UNSPECIFIED: i32 = 0x1000_0000;

/// A dial that waits for the peer.
const PENDING: Event = (CONNECT_DELAYED, EINPROGRESS);

/// Event and value.
pub(super) type Event = (u16, i32);

/// Native events say what happened, those of libzmq what a socket descriptor
/// did. One of the former can stand for several of the latter, and which ones
/// depends on what came before.
#[derive(Debug, Default)]
pub(super) struct Translator {
    /// Connections whose handshake goes on.
    shaking_hands: HashMap<u64, (Endpoint, PeerIdent)>,
    /// Dialed endpoints, and whether the last thing that happened there was the
    /// end of a connection.
    dialed: HashMap<Endpoint, bool>,
}

impl Translator {
    pub(super) fn translate(&mut self, event: &MonitorEvent) -> Vec<(Event, String)> {
        let translated = self
            .connection_events(event)
            .or_else(|| self.endpoint_events(event));
        if let Some((endpoint, events)) = translated {
            // Each handshake of a server connects to the ZAP handler. libzmq
            // reports nothing over inproc.
            if matches!(endpoint, Endpoint::Inproc { name } if name == crate::zap::NAME) {
                return Vec::new();
            }
            let endpoint = endpoint.to_string();
            return events.into_iter().map(|e| (e, endpoint.clone())).collect();
        }

        match event {
            MonitorEvent::Closed => vec![((MONITOR_STOPPED, 0), String::new())],
            _ => Vec::new(),
        }
    }

    /// Events of one connection, from its start to its end.
    fn connection_events<'a>(
        &mut self,
        event: &'a MonitorEvent,
    ) -> Option<(&'a Endpoint, Vec<Event>)> {
        Some(match event {
            MonitorEvent::Accepted {
                endpoint,
                peer_ident,
                connection_id,
            } => {
                self.opened(*connection_id, endpoint, peer_ident);
                (endpoint, vec![(ACCEPTED, 0)])
            }
            MonitorEvent::Connected {
                endpoint,
                peer_ident,
                connection_id,
            } => {
                self.opened(*connection_id, endpoint, peer_ident);
                self.dialed.insert(endpoint.clone(), false);
                (endpoint, dialed(endpoint, vec![(CONNECTED, 0)]))
            }
            MonitorEvent::HandshakeSucceeded { endpoint, peer } => {
                self.shaking_hands.remove(&peer.connection_id);
                (endpoint, vec![(HANDSHAKE_SUCCEEDED, 0)])
            }
            MonitorEvent::HandshakeFailed {
                endpoint,
                peer_ident,
                auth_status,
                reason,
            } => {
                let mut events = vec![handshake_failure(*auth_status, reason)];
                if self.forget(endpoint, peer_ident) {
                    self.dial_ended(endpoint);
                    events.push((DISCONNECTED, 0));
                }
                (endpoint, events)
            }
            MonitorEvent::Disconnected {
                endpoint,
                peer,
                reason,
            } => {
                // STREAM connections have no handshake that ends.
                self.shaking_hands.remove(&peer.connection_id);
                self.dial_ended(endpoint);
                // libzmq reports no end that the socket itself brought about.
                let local = matches!(reason, DisconnectReason::LocalClose);
                let events = if local {
                    vec![]
                } else {
                    vec![(DISCONNECTED, 0)]
                };
                (endpoint, events)
            }
            _ => return None,
        })
    }

    /// Events of a bound or dialed endpoint.
    fn endpoint_events<'a>(
        &mut self,
        event: &'a MonitorEvent,
    ) -> Option<(&'a Endpoint, Vec<Event>)> {
        Some(match event {
            MonitorEvent::BindFailed { endpoint, failure } => {
                (endpoint, vec![(BIND_FAILED, failure_errno(failure))])
            }
            MonitorEvent::AcceptFailed {
                endpoint, failure, ..
            } => (endpoint, vec![(ACCEPT_FAILED, failure_errno(failure))]),
            MonitorEvent::Listening { endpoint } => (endpoint, vec![(LISTENING, 0)]),
            MonitorEvent::ConnectDelayed {
                endpoint, retry_in, ..
            } => {
                let delay = i32::try_from(retry_in.as_millis()).unwrap_or(i32::MAX);
                let retry = (CONNECT_RETRIED, delay);
                let ended = self.dialed.insert(endpoint.clone(), false) == Some(true);
                let events = if ended {
                    vec![retry]
                } else {
                    dialed(endpoint, vec![(CLOSED, 0), retry])
                };
                (endpoint, events)
            }
            MonitorEvent::ConnectStopped { endpoint, .. } => {
                let ended = self.dialed.insert(endpoint.clone(), true) == Some(true);
                let failed = || dialed(endpoint, vec![(CLOSED, 0)]);
                (endpoint, if ended { vec![] } else { failed() })
            }
            MonitorEvent::EndpointClosed { endpoint } => {
                self.shaking_hands.retain(|_, open| open.0 != *endpoint);
                // An ended connection has no socket left to close.
                let ended = self.dialed.remove(endpoint) == Some(true);
                (endpoint, if ended { vec![] } else { vec![(CLOSED, 0)] })
            }
            _ => return None,
        })
    }

    fn opened(&mut self, connection_id: u64, endpoint: &Endpoint, peer: &PeerIdent) {
        self.shaking_hands
            .insert(connection_id, (endpoint.clone(), peer.clone()));
    }

    /// Whether a connection of `peer` was open and is in its handshake.
    fn forget(&mut self, endpoint: &Endpoint, peer: &PeerIdent) -> bool {
        let connection = self
            .shaking_hands
            .iter()
            .find(|(_, open)| (&open.0, &open.1) == (endpoint, peer))
            .map(|(&connection_id, _)| connection_id);

        connection.is_some_and(|id| self.shaking_hands.remove(&id).is_some())
    }

    fn dial_ended(&mut self, endpoint: &Endpoint) {
        if let Some(ended) = self.dialed.get_mut(endpoint) {
            *ended = true;
        }
    }
}

/// What became of a dial. It was pending before, except over local transports.
fn dialed(endpoint: &Endpoint, mut events: Vec<Event>) -> Vec<Event> {
    let local = matches!(
        endpoint,
        Endpoint::Ipc(_) | Endpoint::Shm(_) | Endpoint::Inproc { .. }
    );
    if !local {
        events.insert(0, PENDING);
    }
    events
}

fn handshake_failure(status: Option<AuthenticationStatus>, reason: &str) -> Event {
    if let Some(status) = status {
        return (HANDSHAKE_FAILED_AUTH, status_code(status));
    }

    // A client learns the status from the ERROR command of the server.
    match reason.rsplit_once("peer sent ERROR: ") {
        Some((_, "300")) => return (HANDSHAKE_FAILED_AUTH, 300),
        Some((_, "400")) => return (HANDSHAKE_FAILED_AUTH, 400),
        Some((_, "500")) => return (HANDSHAKE_FAILED_AUTH, 500),
        _ => {}
    }

    let os_error = reason
        .strip_suffix(')')
        .and_then(|reason| reason.rsplit_once("(os error "))
        .and_then(|(_, errno)| errno.parse().ok());
    if let Some(raw) = os_error {
        let error = std::io::Error::from_raw_os_error(raw);
        (HANDSHAKE_FAILED_NO_DETAIL, crate::error::map_io_err(&error))
    } else if reason.ends_with("timeout") {
        (HANDSHAKE_FAILED_NO_DETAIL, libc::ETIMEDOUT)
    } else if reason.starts_with("peer closed the connection") {
        (HANDSHAKE_FAILED_NO_DETAIL, libc::EPIPE)
    } else {
        (HANDSHAKE_FAILED_PROTOCOL, PROTOCOL_ERROR_ZMTP_UNSPECIFIED)
    }
}

pub(super) fn failure_errno(failure: &omq_tokio::MonitorFailure) -> c_int {
    if failure.os_error.is_none() {
        match failure.kind {
            std::io::ErrorKind::InvalidInput => return libc::EINVAL,
            // A peer that an accept filter refused.
            std::io::ErrorKind::PermissionDenied => return libc::EACCES,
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

fn status_code(status: AuthenticationStatus) -> i32 {
    match status {
        AuthenticationStatus::Success => 200,
        AuthenticationStatus::TemporaryFailure => 300,
        AuthenticationStatus::Denied => 400,
        _ => 500,
    }
}
