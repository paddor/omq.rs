use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};

use omq_proto::{Endpoint, Error, MonitorEvent, PeerIdent, Result};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::accept::Incoming;
use crate::transport::setup::{AcceptSetup, Admission, PendingHandshake, SetupState};

#[derive(Debug)]
pub(super) struct Queued {
    pub(super) incoming: Incoming,
    pub(super) setup: SetupState,
}

pub(super) struct Service {
    pub(super) sender: mpsc::Sender<Queued>,
    pub(super) setup: OnceLock<AcceptSetup>,
    pub(super) buffers: OnceLock<super::Buffers>,
    pub(super) cancel: CancellationToken,
    admission: Admission,
    endpoint: Endpoint,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IrohService")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl Service {
    pub(super) fn new(sender: mpsc::Sender<Queued>, capacity: usize, endpoint: Endpoint) -> Self {
        Self {
            sender,
            setup: OnceLock::new(),
            buffers: OnceLock::new(),
            cancel: CancellationToken::new(),
            admission: Admission::new(capacity),
            endpoint,
        }
    }

    pub(super) fn timeout(&self) -> Duration {
        self.setup
            .get()
            .map_or(Duration::from_secs(10), |setup| setup.timeout)
    }

    pub(super) fn admit(&self, started: Instant, peer: [u8; 32]) -> Result<SetupState> {
        let result = self.reserve(started);
        if let Err(error) = &result {
            self.reject(peer, error);
        }
        result
    }

    fn reserve(&self, started: Instant) -> Result<SetupState> {
        if self.cancel.is_cancelled()
            || self
                .setup
                .get()
                .is_some_and(|setup| setup.cancel.is_cancelled())
        {
            return Err(Error::Closed);
        }
        let socket = self
            .setup
            .get()
            .map_or(&self.admission, |setup| &setup.admission);
        let admission =
            PendingHandshake::acquire(socket, self.setup.get().map(|_| &self.admission), None)
                .ok_or_else(|| {
                    Error::Io(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "Iroh pending-handshake limit reached",
                    ))
                })?;
        let deadline = started
            .checked_add(self.timeout())
            .filter(|deadline| *deadline > Instant::now())
            .ok_or(Error::Timeout)?;
        Ok(SetupState {
            deadline: Some(deadline),
            cancel: self
                .setup
                .get()
                .map_or_else(|| self.cancel.clone(), |setup| setup.cancel.child_token()),
            admission,
        })
    }

    pub(super) fn reject(&self, peer: [u8; 32], error: &Error) {
        if let Some(setup) = self.setup.get() {
            setup.monitor.publish(MonitorEvent::AcceptFailed {
                endpoint: self.endpoint.clone(),
                peer_ident: Some(PeerIdent::Iroh(peer)),
                failure: error.into(),
            });
            setup
                .monitor
                .publish(crate::transport::setup::setup_failure_event(
                    self.endpoint.clone(),
                    PeerIdent::Iroh(peer),
                    error,
                ));
        }
    }
}

#[cfg(test)]
mod tests;
