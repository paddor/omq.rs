use super::{
    IrohStream, Node,
    accept::{Accepted, Ready},
    network_error,
};
use omq_proto::{Error, IrohAddress, IrohOptions, Result, peer_text};
use std::sync::Arc;

#[cfg(test)]
mod tests;

impl Node {
    #[cfg(test)]
    pub(crate) async fn connect(
        self: &Arc<Self>,
        address: &IrohAddress,
        options: &IrohOptions,
    ) -> Result<IrohStream> {
        self.connect_with_buffers(address, options, super::Buffers::default())
            .await
    }

    pub(crate) async fn connect_with_buffers(
        self: &Arc<Self>,
        address: &IrohAddress,
        options: &IrohOptions,
        buffers: super::Buffers,
    ) -> Result<IrohStream> {
        let key = address
            .public_key()
            .ok_or_else(|| Error::InvalidEndpoint("cannot connect to an Iroh wildcard".into()))?;
        if key == self.public_key {
            return self.connect_local(address, buffers);
        }
        let id = iroh::PublicKey::from_bytes(&key).map_err(network_error)?;
        let mut target = iroh::EndpointAddr::new(id);
        if let Some(addr) = options.connect_addr {
            target = target.with_ip_addr(addr);
        }
        for relay in options.connect_relays() {
            target = target.with_relay_url(relay.parse().map_err(network_error)?);
        }
        let connection = Accepted(
            self.endpoint()
                .await?
                .connect_with_opts(target, &address.alpn(), buffers.connect_options())
                .await
                .map_err(|error| connect_error(error.into()))?
                .await
                .map_err(|error| connect_error(error.into()))?,
        );
        let (send, recv) = connection.0.open_bi().await.map_err(network_error)?;
        Ok(IrohStream::new(
            self.clone(),
            Ready {
                connection,
                send,
                recv,
            },
        ))
    }
}

fn connect_error(error: iroh::endpoint::ConnectError) -> Error {
    use iroh::endpoint::{ConnectError, ConnectingError};
    let handshake = match &error {
        ConnectError::Connecting {
            source: ConnectingError::HandshakeFailure { .. },
            ..
        } => true,
        ConnectError::Connecting {
            source: ConnectingError::ConnectionError { source, .. },
            ..
        }
        | ConnectError::Connection { source, .. } => {
            if let Some(kind) = retryable_close(source) {
                return std::io::Error::new(kind, peer_text::sanitize(&error.to_string())).into();
            }
            rejected_handshake(source)
        }
        _ => false,
    };
    if handshake {
        Error::HandshakeFailed(peer_text::sanitize(&error.to_string()))
    } else {
        network_error(error)
    }
}

fn retryable_close(error: &iroh::endpoint::ConnectionError) -> Option<std::io::ErrorKind> {
    use iroh::endpoint::{ConnectionError, TransportErrorCode as Code};
    let code = match error {
        ConnectionError::ConnectionClosed(frame) => frame.error_code,
        ConnectionError::TransportError(error) => error.code,
        _ => return None,
    };
    // TLS no_application_protocol (120) means the node is reachable but
    // this service is not bound yet. Match the local self-dial policy.
    if code == Code::CONNECTION_REFUSED || code == Code::crypto(120) {
        Some(std::io::ErrorKind::ConnectionRefused)
    } else if code == Code::NO_ERROR {
        Some(std::io::ErrorKind::ConnectionAborted)
    } else {
        None
    }
}

fn rejected_handshake(error: &iroh::endpoint::ConnectionError) -> bool {
    use iroh::endpoint::ConnectionError;
    matches!(
        error,
        ConnectionError::VersionMismatch
            | ConnectionError::TransportError(_)
            | ConnectionError::ConnectionClosed(_)
    )
}

impl Node {
    fn connect_local(
        self: &Arc<Self>,
        address: &IrohAddress,
        buffers: super::Buffers,
    ) -> Result<IrohStream> {
        let node = self
            .directory
            .lock()
            .get(&(self.public_key, address.service().to_owned()))
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "local Iroh service is not bound",
                )
            })?;
        let service = node
            .services
            .lock()
            .get(&address.alpn())
            .cloned()
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "local Iroh service is not bound",
                )
            })?;
        let (client, server) = buffers.local_pair(service.buffers);
        let setup = service.admit(std::time::Instant::now(), self.public_key)?;
        service
            .sender
            .try_send(super::admission::Queued {
                incoming: super::accept::Incoming::Local(server),
                setup,
            })
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "local Iroh service cannot accept",
                )
            })?;
        Ok(IrohStream::local(self.clone(), client))
    }
}
