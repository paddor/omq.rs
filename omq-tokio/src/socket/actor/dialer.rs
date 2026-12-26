//! Reconnect attempts with bounded setup and cancelable actor handoff.

use omq_proto::Options;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{AnyConn, Endpoint, Error, InternalEvent, MonitorEvent, Result};
use crate::socket::dispatch::{InprocSetup, connect_any};
use crate::socket::monitor::MonitorPublisher;
use crate::transport::Canceled;
use crate::transport::backoff::{DialRetry, dial_with_backoff_from};
use crate::transport::inproc::ConnectSettle;
use crate::transport::setup::{DialSetup, PendingHandshake};

/// Setup budget carried from DNS resolution into a dialer's first attempt.
#[derive(Default)]
pub(super) struct FirstAttempt {
    pub(super) deadline: Option<std::time::Instant>,
    pub(super) admission: Option<PendingHandshake>,
    /// The caller's `connect`, waiting for an inproc peer to settle.
    pub(super) settle: ConnectSettle,
}

pub(super) struct DialTask {
    #[cfg(feature = "iroh")]
    pub(super) iroh_registry: Arc<crate::transport::iroh::Registry>,
    #[cfg(feature = "iroh")]
    pub(super) iroh_node: tokio::sync::OnceCell<Arc<crate::transport::iroh::Node>>,
    pub(super) endpoint: Endpoint,
    pub(super) options: Arc<Options>,
    pub(super) route_id: u64,
    pub(super) cancel: CancellationToken,
    pub(super) tx: mpsc::Sender<InternalEvent>,
    pub(super) monitor: MonitorPublisher,
    pub(super) inproc: InprocSetup,
    pub(super) setup: DialSetup,
    pub(super) first: FirstAttempt,
    pub(super) failed_attempts: Arc<AtomicU32>,
    /// Wait this long before the first retry: a peer refused the last.
    pub(super) first_delay: Option<std::time::Duration>,
    #[cfg_attr(not(feature = "quic"), expect(dead_code))]
    pub(super) io_pool: crate::context::IoPoolHandle,
    /// The data IO thread that served the route before.
    #[cfg_attr(not(feature = "quic"), expect(dead_code))]
    pub(super) io_thread: Option<usize>,
}

impl DialTask {
    pub(super) async fn run(mut self) {
        let mut first = std::mem::take(&mut self.first);
        // A redial carries its failed attempts so a peer lost before READY
        // keeps growing its backoff instead of retrying at once.
        let retry = DialRetry {
            policy: self.options.reconnect,
            stop_conn_refused: self.options.reconnect_stop_conn_refused,
            stop_handshake_failed: self.options.reconnect_stop_handshake_failed,
            attempt: self.failed_attempts.load(Ordering::Relaxed),
            first_delay: self.first_delay,
        };

        let result = dial_with_backoff_from(
            || self.attempt(std::mem::take(&mut first)),
            retry,
            &self.cancel,
            |retry_in, attempt| {
                self.failed_attempts.store(attempt, Ordering::Relaxed);
                self.monitor.publish(MonitorEvent::ConnectDelayed {
                    endpoint: self.endpoint.clone(),
                    retry_in,
                    attempt,
                });
            },
        )
        .await;

        match result {
            Ok(()) | Err(Canceled::Token) => {}
            Err(cause) => {
                let reason = match cause {
                    Canceled::StoppedHandshakeFailed(reason) => reason,
                    Canceled::StoppedConnRefused => "connection refused".into(),
                    Canceled::PolicyDisabled | Canceled::Token => "no reconnects".into(),
                };
                self.monitor.publish(MonitorEvent::ConnectStopped {
                    endpoint: self.endpoint.clone(),
                    reason: omq_proto::monitor::DisconnectReason::Error(reason),
                });
                self.give_up().await;
            }
        }
    }

    /// Let the actor drop the route, and with it what waits there.
    async fn give_up(&self) {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => {}
            _ = self.tx.send(InternalEvent::ConnectGaveUp {
                route_id: self.route_id,
            }) => {}
        }
    }

    /// Sockets may connect to an inproc name before one binds it. That is no
    /// failed attempt, so no reconnect delay follows. The `connect` returns
    /// meanwhile, and the `bind` can wait for this connection.
    async fn wait_for_bind(&self, first: &mut FirstAttempt) {
        let Endpoint::Inproc { name } = &self.endpoint else {
            return;
        };
        let Some(wait) = self.inproc.registry.wait_for_bind(name) else {
            return;
        };

        first.settle = ConnectSettle::default();
        if let Some(binder) = wait.bound().await {
            first.settle = ConnectSettle::both(binder);
        } else {
            self.give_up().await;
            // The route owns this task and ends it.
            std::future::pending::<()>().await;
        }
    }

    async fn attempt(&self, mut first: FirstAttempt) -> Result<()> {
        self.wait_for_bind(&mut first).await;
        #[cfg(feature = "iroh")]
        let iroh_node = if matches!(self.endpoint, Endpoint::Iroh(_)) {
            Some(
                self.iroh_node
                    .get_or_try_init(|| async { self.iroh_registry.acquire(&self.options.iroh) })
                    .await?,
            )
        } else {
            None
        };
        // Fix the absolute deadline once so carriers can enforce it after
        // their transport handshake completes.
        let deadline = self.setup.deadline(first.deadline)?;
        let (mut conn, state) = match self
            .setup
            .run_until(
                deadline,
                first.admission,
                connect_any(
                    &self.endpoint,
                    &self.options,
                    &self.inproc,
                    first.settle,
                    #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
                    crate::socket::dispatch::CarrierConnect {
                        #[cfg(feature = "iroh")]
                        iroh_node,
                        options: &self.options,
                        deadline,
                        #[cfg(feature = "quic")]
                        io_pool: &self.io_pool,
                        #[cfg(feature = "quic")]
                        io_thread: self.io_thread,
                    },
                ),
            )
            .await
        {
            Ok(connected) => connected,
            Err(error) => {
                self.report_setup_failure(&error);
                return Err(error);
            }
        };

        if let AnyConn::ByteStream { setup, .. } = &mut conn {
            *setup = state;
        }

        self.deliver(conn).await
    }

    /// TLS, certificate, and carrier setup failures stay internal to retry,
    /// but remain visible to monitors. Plain connect errors keep only
    /// `ConnectDelayed`.
    fn report_setup_failure(&self, error: &Error) {
        if matches!(
            error,
            Error::HandshakeFailed(_)
                | Error::AuthenticationFailed { .. }
                | Error::HandshakeRefused(_)
        ) {
            self.monitor
                .publish(crate::transport::setup::setup_failure_event(
                    self.endpoint.clone(),
                    crate::socket::dispatch::peer_ident_for_endpoint(&self.endpoint),
                    error,
                ));
        }
    }

    async fn deliver(&self, conn: AnyConn) -> Result<()> {
        let deadline = match &conn {
            AnyConn::ByteStream { setup, .. } => setup.as_ref().and_then(|s| s.deadline),
            AnyConn::Inproc { .. } => None,
        };

        let delivery = self.tx.send(InternalEvent::Connected {
            conn: Box::new(conn),
            endpoint: self.endpoint.clone(),
            route_id: self.route_id,
        });

        let delivered = if let Some(deadline) = deadline {
            tokio::time::timeout_at(deadline.into(), delivery)
                .await
                .map_err(|_| Error::HandshakeFailed("setup handoff timeout".into()))?
        } else {
            delivery.await
        };

        delivered.map_err(|_| Error::Closed)
    }
}
