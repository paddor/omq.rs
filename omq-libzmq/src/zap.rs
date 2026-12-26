//! `ZeroMQ` Authentication Protocol (RFC 27), the side of the server.
//!
//! The handler is an ordinary REP or ROUTER socket that the application binds
//! to a reserved inproc name. As in libzmq, each handshake asks it over a
//! connection of its own, so a reply that comes too late reaches nobody.

use std::net::IpAddr;
use std::sync::Weak;
use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Message, SocketType};

use crate::context::OmqContext;

pub(crate) const ENDPOINT: &str = "inproc://zeromq.zap.01";
/// [`ENDPOINT`] without its transport.
pub(crate) const NAME: &str = "zeromq.zap.01";
const VERSION: &[u8] = b"1.0";
const REQUEST_ID: &[u8] = b"1";

/// Handshake facts sent to the ZAP handler in one request.
#[derive(Debug)]
pub(crate) struct ZapQuery<'a> {
    pub domain: &'a str,
    pub address: &'a str,
    pub identity: &'a [u8],
    pub peer: &'a omq_tokio::MechanismPeerInfo,
    /// What a peer gets while no handler is bound.
    pub without_handler: omq_tokio::AuthenticationStatus,
}

pub(crate) fn is_handler_bound(ctx: &OmqContext) -> bool {
    ctx.io_context().is_some_and(|io| io.is_inproc_bound(NAME))
}

/// Whether a socket of this type can answer the requests.
pub(crate) fn can_handle(socket_type: SocketType) -> bool {
    matches!(socket_type, SocketType::Rep | SocketType::Router)
}

/// Ask the bound ZAP handler to authorize one handshake. Blocks until it
/// replies or closes, the context ends, or `timeout` passes.
pub(crate) fn authorize(
    ctx: &Weak<OmqContext>,
    query: &ZapQuery<'_>,
    timeout: Duration,
) -> omq_tokio::AuthenticationResult {
    let Ok(request) = build_request(query.domain, query.address, query.identity, query.peer) else {
        return internal_error();
    };
    let Some(ctx) = ctx.upgrade() else {
        return no_answer();
    };
    let Some(io) = ctx.io_context().cloned() else {
        return no_answer();
    };
    if !io.is_inproc_bound(NAME) {
        return status_only(query.without_handler);
    }

    let reply = crate::blocking::run(&ctx, async move {
        tokio::time::timeout(timeout, ask_handler(&io, request)).await
    });

    match reply {
        Ok(Ok(Some(reply))) => {
            let frames: Vec<Bytes> = reply.iter().collect();
            parse_response(&frames).unwrap_or_else(|()| no_answer())
        }
        _ => no_answer(),
    }
}

/// Send `request` to the handler and wait for the reply. `None` if the handler
/// goes away without one.
async fn ask_handler(io: &omq_tokio::Context, request: Vec<Bytes>) -> Option<Message> {
    let options = omq_tokio::Options {
        send_hwm: 1,
        recv_hwm: 1,
        // Closes at once when it is dropped, also if nobody waits any more.
        linger: Some(Duration::ZERO),
        reconnect: omq_tokio::options::ReconnectPolicy::Disabled,
        ..omq_tokio::Options::default()
    };
    let socket = io.socket(SocketType::Dealer, options);
    // Returns with a ready peer, or without one if the handler has just gone.
    socket.connect(ENDPOINT).await.ok()?;
    socket.try_send(Message::multipart(request)).ok()?;

    loop {
        let seen = socket.connections_generation();
        if socket.ready_peer_count() == 0 {
            // The handler can reply and close at once.
            return socket.try_recv().ok();
        }
        tokio::select! {
            biased;
            reply = socket.recv() => return reply.ok(),
            changed = socket.connections_changed(seen) => {
                changed.ok()?;
            }
        }
    }
}

fn build_request(
    domain: &str,
    address: &str,
    identity: &[u8],
    peer: &omq_tokio::MechanismPeerInfo,
) -> Result<Vec<Bytes>, ()> {
    validate_ascii_string(domain.as_bytes())?;
    // The address frame carries an IP address. A peer without one, such as
    // an IPC peer, gets an empty frame, as in libzmq.
    let address = address
        .parse::<IpAddr>()
        .map(|address| address.to_string())
        .unwrap_or_default();

    if identity.len() > 255 {
        return Err(());
    }

    let (mechanism, credentials) = match peer.mechanism {
        omq_tokio::proto::MechanismName::NULL => (Bytes::from_static(b"NULL"), Vec::new()),
        omq_tokio::proto::MechanismName::PLAIN => {
            let username = peer.username.as_deref().ok_or(())?;
            let password = peer.password.as_deref().ok_or(())?;
            validate_vchar(username.as_bytes())?;
            validate_vchar(password.as_bytes())?;

            (
                Bytes::from_static(b"PLAIN"),
                vec![
                    Bytes::copy_from_slice(username.as_bytes()),
                    Bytes::copy_from_slice(password.as_bytes()),
                ],
            )
        }
        omq_tokio::proto::MechanismName::CURVE => (
            Bytes::from_static(b"CURVE"),
            vec![Bytes::copy_from_slice(&peer.public_key)],
        ),
        _ => return Err(()),
    };

    // The empty frame ends the envelope, as in a request from a REQ.
    let mut request = vec![
        Bytes::new(),
        Bytes::from_static(VERSION),
        Bytes::from_static(REQUEST_ID),
        Bytes::copy_from_slice(domain.as_bytes()),
        Bytes::from(address),
        Bytes::copy_from_slice(identity),
        mechanism,
    ];

    request.extend(credentials);
    Ok(request)
}

fn parse_response(response: &[Bytes]) -> Result<omq_tokio::AuthenticationResult, ()> {
    let [delimiter, version, request_id, status, _, user_id, metadata] = response else {
        return Err(());
    };
    if !delimiter.is_empty() || version != VERSION || request_id != REQUEST_ID {
        return Err(());
    }

    let status = match status.as_ref() {
        b"200" => omq_tokio::AuthenticationStatus::Success,
        b"300" => omq_tokio::AuthenticationStatus::TemporaryFailure,
        b"400" => omq_tokio::AuthenticationStatus::Denied,
        b"500" => omq_tokio::AuthenticationStatus::InternalError,
        _ => return Err(()),
    };

    let metadata = parse_metadata(metadata)?;
    if status != omq_tokio::AuthenticationStatus::Success {
        return Ok(status_only(status));
    }

    Ok(omq_tokio::AuthenticationResult {
        status,
        user_id: Some(user_id.clone()),
        metadata,
    })
}

fn parse_metadata(mut metadata: &[u8]) -> Result<Vec<(String, Bytes)>, ()> {
    let mut properties = Vec::new();
    while !metadata.is_empty() {
        let name_len = usize::from(metadata[0]);
        if name_len == 0 || metadata.len() < 1 + name_len + 4 {
            return Err(());
        }

        let name = &metadata[1..=name_len];
        if !name
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'+'))
        {
            return Err(());
        }

        let value_len = u32::from_be_bytes(
            metadata[1 + name_len..1 + name_len + 4]
                .try_into()
                .expect("four-byte length"),
        ) as usize;
        let value_start = 1 + name_len + 4;
        let value_end = value_start.checked_add(value_len).ok_or(())?;

        if metadata.len() < value_end {
            return Err(());
        }

        let name = String::from_utf8(name.to_vec()).expect("validated ASCII property name");
        properties.push((
            name,
            Bytes::copy_from_slice(&metadata[value_start..value_end]),
        ));
        metadata = &metadata[value_end..];
    }

    Ok(properties)
}

fn validate_ascii_string(value: &[u8]) -> Result<(), ()> {
    if value.len() > 255 || !value.is_ascii() {
        return Err(());
    }

    Ok(())
}

fn validate_vchar(value: &[u8]) -> Result<(), ()> {
    if value.len() > 255 || !value.iter().all(u8::is_ascii_graphic) {
        return Err(());
    }

    Ok(())
}

/// The handler is gone, silent or not understood. The connection closes without
/// an ERROR, as in libzmq. After one the client would never try again, also if
/// the handler only starts later.
fn no_answer() -> omq_tokio::AuthenticationResult {
    status_only(omq_tokio::AuthenticationStatus::TemporaryFailure)
}

fn internal_error() -> omq_tokio::AuthenticationResult {
    status_only(omq_tokio::AuthenticationStatus::InternalError)
}

fn status_only(status: omq_tokio::AuthenticationStatus) -> omq_tokio::AuthenticationResult {
    omq_tokio::AuthenticationResult {
        status,
        user_id: None,
        metadata: Vec::new(),
    }
}

#[cfg(test)]
mod tests;
