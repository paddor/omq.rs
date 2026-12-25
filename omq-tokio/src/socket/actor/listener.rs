//! Bounded delivery of accepted transports to the socket actor.

use omq_proto::Options;
use std::sync::Arc;

use std::time::Duration;

use omq_proto::flow::DrainBudget;
use omq_proto::monitor::PeerIdent;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{AnyConn, Endpoint, InternalEvent, MonitorEvent};
use crate::socket::dispatch::AnyListener;
use crate::socket::monitor::MonitorPublisher;
use crate::transport::setup::{Admission, IP_DENIED, PendingHandshake, SetupState, ip_admitted};

pub(super) struct ListenerTask {
    pub(super) endpoint: Endpoint,
    pub(super) options: Arc<Options>,
    pub(super) cancel: CancellationToken,
    pub(super) tx: mpsc::Sender<InternalEvent>,
    pub(super) admission: Option<Admission>,
    pub(super) monitor: MonitorPublisher,
}

impl ListenerTask {
    pub(super) async fn run(self, mut listener: AnyListener) {
        let mut budget = DrainBudget::new(32, 128 * 1024);
        loop {
            if !budget.account(4096) {
                tokio::task::yield_now().await;
                budget.reset();
            }

            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                result = listener.accept() => match result {
                    Ok(mut conn) => {
                        if self.admit(&mut conn) && !self.deliver(conn).await {
                            return;
                        }
                    }
                    Err(omq_proto::Error::Closed) => return,
                    Err(error) => {
                        self.report_accept_error(&error);
                        // Raw accept errors (EMFILE etc.) must not spin.
                        tokio::select! {
                            biased;
                            () = self.cancel.cancelled() => return,
                            () = tokio::time::sleep(Duration::from_millis(50)) => {}
                        }
                    }
                }
            }
        }
    }

    fn report_accept_error(&self, error: &omq_proto::Error) {
        self.monitor.publish(MonitorEvent::AcceptFailed {
            endpoint: self.endpoint.clone(),
            peer_ident: None,
            failure: error.into(),
        });
    }

    fn admit(&self, conn: &mut AnyConn) -> bool {
        // TCP, STREAM, and compressed TCP. WS and QUIC peers passed the same
        // check before their setup started.
        if let PeerIdent::Socket(address) = conn.peer_ident()
            && !ip_admitted(self.options.ip_allowlist.as_ref(), address.ip())
        {
            self.reject(conn.peer_ident().clone(), IP_DENIED);
            return false;
        }

        if let AnyConn::ByteStream {
            setup, peer_ident, ..
        } = conn
            && setup.is_none()
            && let Some(limit) = &self.admission
        {
            let source = match peer_ident {
                PeerIdent::Socket(address) => Some(address.ip()),
                _ => None,
            };

            let Some(admission) = PendingHandshake::acquire(limit, None, source) else {
                self.reject(peer_ident.clone(), "socket pending-handshake limit reached");
                return false;
            };

            let deadline = match self.options.handshake_timeout {
                Some(timeout) => {
                    let Some(deadline) = std::time::Instant::now().checked_add(timeout) else {
                        self.reject(peer_ident.clone(), "setup timeout exceeds clock range");
                        return false;
                    };

                    Some(deadline)
                }
                None => None,
            };

            *setup = Some(SetupState {
                deadline,
                cancel: self.cancel.clone(),
                admission,
            });
        }

        true
    }

    /// Hand an accepted transport to the actor. Returns `false` once the
    /// socket is gone.
    async fn deliver(&self, conn: AnyConn) -> bool {
        let inproc = matches!(conn, AnyConn::Inproc { .. });
        let accepted = InternalEvent::Accepted {
            conn: Box::new(conn),
            endpoint: self.endpoint.clone(),
            options: self.options.clone(),
        };
        // An inproc client is connected already, and may have sent messages
        // and left. Dropping this end would lose them.
        if inproc {
            return tokio::select! {
                biased;
                sent = self.tx.send(accepted) => sent.is_ok(),
                () = self.cancel.cancelled() => false,
            };
        }

        match self.tx.try_send(accepted) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Closed(_)) => false,
            Err(mpsc::error::TrySendError::Full(InternalEvent::Accepted { conn, .. })) => {
                // Keep polling other setup deadlines when the actor is busy.
                // Dropping this transport releases admission; peers reconnect.
                self.reject(conn.peer_ident().clone(), "socket setup mailbox full");

                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => unreachable!(),
        }
    }

    fn reject(&self, peer_ident: PeerIdent, reason: &str) {
        self.monitor.publish(MonitorEvent::HandshakeFailed {
            auth_status: None,
            endpoint: self.endpoint.clone(),
            peer_ident,
            reason: reason.into(),
        });
    }
}

#[cfg(test)]
mod tests;
