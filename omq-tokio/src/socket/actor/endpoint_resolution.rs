//! Named endpoint resolution without blocking the socket actor.
//!
//! Initial bind/connect DNS errors go back to the API caller, except for a TCP
//! connect of the C library, which leaves the name to the dialer. A successful
//! connect retains the hostname for TLS and future reconnects. Later DNS
//! failures belong to the dialer's silent retry loop, never send/recv.

use omq_proto::Options;
use std::sync::Arc;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::dialer::FirstAttempt;
use super::{Endpoint, Error, InternalEvent, Result, Side, SocketDriver};
use crate::transport::setup::PendingHandshake;
use omq_proto::endpoint::Host;

const MAX_PENDING_ENDPOINTS: usize = 128;

pub(super) enum Ack {
    Bind(oneshot::Sender<Result<Endpoint>>),
    Connect(oneshot::Sender<Result<()>>),
}

impl Ack {
    fn side(&self) -> Side {
        match self {
            Self::Bind(_) => Side::Bind,
            Self::Connect(_) => Side::Connect,
        }
    }

    async fn canceled(&mut self) {
        match self {
            Self::Bind(ack) => ack.cancellation().await,
            Self::Connect(ack) => ack.cancellation().await,
        }
    }

    fn is_canceled(&self) -> bool {
        match self {
            Self::Bind(ack) => ack.is_canceled(),
            Self::Connect(ack) => ack.is_canceled(),
        }
    }

    fn error(self, error: Error) {
        match self {
            Self::Bind(ack) => {
                let _ = ack.send(Err(error));
            }
            Self::Connect(ack) => {
                let _ = ack.send(Err(error));
            }
        }
    }
}

pub(super) struct ResolvedEndpoint {
    pub(super) endpoint: Endpoint,
    pub(super) first: FirstAttempt,
}

pub(super) struct PendingEndpoint {
    options: Arc<Options>,
    pub(super) original: Endpoint,
    pub(super) side: Side,
    pub(super) cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for PendingEndpoint {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

pub(super) fn needs_dns(endpoint: &Endpoint) -> bool {
    if let Endpoint::Udp { host, .. } = endpoint {
        return matches!(host, Host::Name(_));
    }

    #[cfg(feature = "dart")]
    if let Endpoint::Dart { host, .. } = endpoint {
        return matches!(host, Host::Name(_));
    }

    if endpoint.is_tcp_family() {
        return matches!(
            endpoint.without_compression(),
            Endpoint::Tcp {
                host: Host::Name(_),
                ..
            }
        );
    }

    #[cfg(feature = "ws")]
    if endpoint.is_ws_family() {
        return matches!(
            endpoint.without_compression(),
            Endpoint::Ws {
                host: Host::Name(_),
                ..
            } | Endpoint::Wss {
                host: Host::Name(_),
                ..
            }
        );
    }

    #[cfg(feature = "quic")]
    if let Endpoint::Quic { host, .. } = endpoint {
        return matches!(host, Host::Name(_));
    }

    false
}

async fn bind_address(endpoint: Endpoint) -> Result<Endpoint> {
    if let Endpoint::Udp {
        host: Host::Name(host),
        port,
        group,
    } = &endpoint
    {
        let address = first(host, *port).await?;
        return Ok(Endpoint::Udp {
            host: Host::Ip(address.ip()),
            port: *port,
            group: group.clone(),
        });
    }

    #[cfg(feature = "dart")]
    if let Endpoint::Dart {
        host: Host::Name(host),
        port,
    } = &endpoint
    {
        let address = first(host, *port).await?;
        return Ok(Endpoint::Dart {
            host: Host::Ip(address.ip()),
            port: *port,
        });
    }

    if endpoint.is_tcp_family() {
        return tcp_bind_address(endpoint).await;
    }

    #[cfg(feature = "ws")]
    if endpoint.is_ws_family() {
        return ws_bind_address(endpoint).await;
    }

    #[cfg(feature = "quic")]
    if let Endpoint::Quic {
        host: Host::Name(host),
        port,
    } = &endpoint
    {
        let address = first(host, *port).await?;
        return Ok(Endpoint::Quic {
            host: Host::Ip(address.ip()),
            port: *port,
        });
    }

    unreachable!("only named network endpoints are dispatched")
}

/// Resolve the TCP host under any TCP-family wrapper (e.g. `lz4+tcp://`)
/// and keep the wrapper around the resolved address.
async fn tcp_bind_address(endpoint: Endpoint) -> Result<Endpoint> {
    let Endpoint::Tcp {
        host: Host::Name(host),
        port,
    } = endpoint.without_compression()
    else {
        unreachable!()
    };

    let address = first(&host, port).await?;
    Ok(endpoint.rewrap(Endpoint::Tcp {
        host: Host::Ip(address.ip()),
        port,
    }))
}

/// Resolve the WS/WSS host and keep scheme, path, and any wrapper.
#[cfg(feature = "ws")]
async fn ws_bind_address(endpoint: Endpoint) -> Result<Endpoint> {
    let (host, port, path, tls) = match endpoint.without_compression() {
        Endpoint::Ws {
            host: Host::Name(host),
            port,
            path,
        } => (host, port, path, false),
        Endpoint::Wss {
            host: Host::Name(host),
            port,
            path,
        } => (host, port, path, true),
        _ => unreachable!(),
    };

    let address = first(&host, port).await?;
    let host = Host::Ip(address.ip());

    let resolved = if tls {
        Endpoint::Wss { host, port, path }
    } else {
        Endpoint::Ws { host, port, path }
    };

    Ok(endpoint.rewrap(resolved))
}

async fn first(host: &str, port: u16) -> Result<SocketAddr> {
    Ok(crate::transport::dns::resolve_name(host, port).await?[0])
}

struct EndpointTask {
    id: u64,
    side: Side,
    endpoint: Endpoint,
    cancel: CancellationToken,
    admission: Option<crate::transport::setup::Admission>,
    setup_timeout: Option<Duration>,
    tx: tokio::sync::mpsc::Sender<InternalEvent>,
}

impl EndpointTask {
    async fn run(self, mut ack: Ack) {
        let result = tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(Error::Closed),
            () = ack.canceled() => Err(Error::Closed),
            result = self.prepare() => result,
        };

        let _ = self
            .tx
            .send(InternalEvent::EndpointResolved {
                id: self.id,
                ack,
                result,
            })
            .await;
    }

    async fn prepare(&self) -> Result<ResolvedEndpoint> {
        // Wait without holding the actor, then carry one peer setup credit
        // from DNS through connect, HTTP/TLS, and ZMTP.
        let admission = match &self.admission {
            Some(limit) => Some(PendingHandshake::from_socket(limit.acquire().await)),
            None => None,
        };

        let now = Instant::now();
        let first_deadline = self
            .setup_timeout
            .map(|timeout| {
                now.checked_add(timeout)
                    .ok_or_else(|| Error::HandshakeFailed("DNS timeout exceeds clock range".into()))
            })
            .transpose()?;
        let deadline = first_deadline
            .or_else(|| now.checked_add(omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT))
            .ok_or_else(|| Error::HandshakeFailed("DNS timeout exceeds clock range".into()))?;
        let endpoint = tokio::time::timeout_at(deadline.into(), self.resolve())
            .await
            .map_err(|_| Error::HandshakeFailed("DNS resolution timeout".into()))??;

        Ok(ResolvedEndpoint {
            endpoint,
            first: FirstAttempt {
                deadline: first_deadline,
                admission,
                ..FirstAttempt::default()
            },
        })
    }

    async fn resolve(&self) -> Result<Endpoint> {
        loop {
            let result = match self.side {
                Side::Bind => bind_address(self.endpoint.clone()).await,
                Side::Connect => {
                    #[cfg(feature = "dart")]
                    if matches!(self.endpoint, Endpoint::Dart { .. }) {
                        return bind_address(self.endpoint.clone()).await;
                    }

                    if matches!(self.endpoint, Endpoint::Udp { .. }) {
                        return bind_address(self.endpoint.clone()).await;
                    }

                    super::super::dispatch::preflight_connect_endpoint_resolution(&self.endpoint)
                        .await
                        .map(|()| self.endpoint.clone())
                }
            };

            if matches!(&result, Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            } else {
                return result;
            }
        }
    }
}

impl SocketDriver {
    fn resolution_error(&self, endpoint: Endpoint, ack: Ack, error: Error) {
        if matches!(ack, Ack::Bind(_)) {
            self.link
                .monitor
                .publish(omq_proto::MonitorEvent::BindFailed {
                    endpoint,
                    failure: (&error).into(),
                });
        }
        ack.error(error);
    }

    pub(super) fn start_endpoint_resolution(
        &mut self,
        endpoint: Endpoint,
        options: Arc<Options>,
        ack: Ack,
    ) {
        if self.endpoints.pending_endpoints.len() == MAX_PENDING_ENDPOINTS {
            self.resolution_error(
                endpoint,
                ack,
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "pending endpoint resolution limit reached",
                )),
            );

            return;
        }

        let side = ack.side();
        // Datagram targets have no handshake to admit.
        let admission = (side.is_connect()
            && self.socket_type != super::SocketType::Stream
            && !matches!(endpoint, Endpoint::Udp { .. }))
        .then(|| self.endpoints.dial_admission.clone());
        let setup_timeout = super::endpoints::dial_setup_timeout(&endpoint, &options);

        let Some(id) = self.alloc_id() else {
            self.resolution_error(endpoint, ack, Error::Config("peer ID exhausted".into()));
            return;
        };

        let cancel = self.link.cancel.child_token();
        let task_cancel = cancel.clone();
        let task_endpoint = endpoint.clone();
        let tx = self.mail.internal_tx.clone();

        let task = tokio::spawn(
            EndpointTask {
                id,
                side,
                endpoint: task_endpoint,
                cancel: task_cancel,
                admission,
                setup_timeout,
                tx,
            }
            .run(ack),
        );

        self.endpoints.pending_endpoints.insert(
            id,
            PendingEndpoint {
                options,
                original: endpoint,
                side,
                cancel,
                task,
            },
        );
    }

    /// Bind the resolved address of a named host. `unbind()` can then name
    /// the host the caller bound.
    async fn bind_resolved(
        &mut self,
        resolved: Endpoint,
        pending: &PendingEndpoint,
    ) -> Result<Endpoint> {
        #[cfg(feature = "dart")]
        if matches!(resolved, Endpoint::Dart { .. }) {
            let result = self
                .start_dart(
                    resolved,
                    pending.original.clone(),
                    pending.options.clone(),
                    Side::Bind,
                )
                .await;
            if let Err(error) = &result {
                self.link
                    .monitor
                    .publish(omq_proto::MonitorEvent::BindFailed {
                        endpoint: pending.original.clone(),
                        failure: error.into(),
                    });
            }
            return result;
        }
        let bound = self.bind(resolved, pending.options.clone()).await?;
        self.endpoints.note_bound(pending.original.clone(), &bound);
        Ok(bound)
    }

    pub(super) async fn finish_endpoint_resolution(
        &mut self,
        id: u64,
        ack: Ack,
        result: Result<ResolvedEndpoint>,
    ) {
        let Some(pending) = self.endpoints.pending_endpoints.remove(&id) else {
            return;
        };

        if pending.cancel.is_cancelled() || ack.is_canceled() || self.close.started {
            return;
        }

        match (ack, result) {
            (Ack::Bind(ack), Ok(resolved)) => {
                let _ = ack.send(self.bind_resolved(resolved.endpoint, &pending).await);
            }
            (Ack::Connect(ack), Ok(resolved)) => {
                if matches!(resolved.endpoint, Endpoint::Udp { .. }) {
                    let _ = ack.send(
                        self.start_dial_udp(
                            resolved.endpoint,
                            pending.original.clone(),
                            &pending.options,
                        )
                        .await,
                    );
                    return;
                }

                #[cfg(feature = "dart")]
                if matches!(resolved.endpoint, Endpoint::Dart { .. }) {
                    let _ = ack.send(
                        self.start_dart(
                            resolved.endpoint,
                            pending.original.clone(),
                            pending.options.clone(),
                            Side::Connect,
                        )
                        .await
                        .map(|_| ()),
                    );

                    return;
                }

                if !self.should_ignore_duplicate_connect(&resolved.endpoint) {
                    self.start_dial_task(
                        resolved.endpoint,
                        pending.options.clone(),
                        resolved.first.into(),
                    );
                }

                let _ = ack.send(Ok(()));
            }
            (ack, Err(error)) => self.resolution_error(pending.original.clone(), ack, error),
        }
    }

    pub(super) fn cancel_pending_endpoints(&self, endpoint: Option<(&Endpoint, Side)>) -> bool {
        let mut canceled = false;
        for pending in self.endpoints.pending_endpoints.values() {
            if endpoint
                .is_none_or(|(target, side)| target == &pending.original && side == pending.side)
            {
                pending.cancel.cancel();
                canceled = true;
            }
        }

        canceled
    }
}

#[cfg(test)]
mod tests;
