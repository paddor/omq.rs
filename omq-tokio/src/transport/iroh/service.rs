use std::sync::{Arc, Weak};

use omq_proto::{Endpoint, Error, IrohAddress, Result};
use tokio::sync::mpsc;

use super::{
    Node, Registry,
    accept::Incoming,
    admission::{Queued, Service},
};

/// Owns exactly one bound service. Established streams hold the node separately.
#[derive(Debug)]
pub(crate) struct Registration {
    pub(super) node: Arc<Node>,
    registry: Weak<Registry>,
    key: ([u8; 32], String),
    alpn: Vec<u8>,
    pub(crate) endpoint: Endpoint,
    service: Arc<Service>,
    pub(super) incoming: mpsc::Receiver<Queued>,
}

impl Registry {
    #[cfg(test)]
    pub(crate) fn reserve(
        self: &Arc<Self>,
        options: &omq_proto::IrohOptions,
        address: &IrohAddress,
        capacity: usize,
    ) -> Result<Registration> {
        self.reserve_configured(
            &omq_proto::Options {
                iroh: options.clone(),
                max_pending_handshakes: capacity,
                ..Default::default()
            },
            address,
            Self::test_setup(capacity),
        )
    }

    #[cfg(test)]
    pub(super) fn test_setup(capacity: usize) -> crate::transport::setup::AcceptSetup {
        crate::transport::setup::AcceptSetup {
            admission: crate::transport::setup::Admission::new(capacity),
            timeout: omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT,
            cancel: tokio_util::sync::CancellationToken::new(),
            monitor: crate::socket::monitor::MonitorPublisher::new(16),
            allowlist: None,
            io_pool: crate::context::IoPoolHandle::none(),
        }
    }

    pub(crate) fn reserve_configured(
        self: &Arc<Self>,
        options: &omq_proto::Options,
        address: &IrohAddress,
        setup: crate::transport::setup::AcceptSetup,
    ) -> Result<Registration> {
        let capacity = options.max_pending_handshakes;
        let buffers = super::Buffers::from(options);
        let options = &options.iroh;
        let public_key = options.public_key()?;
        if address.public_key().is_some_and(|key| key != public_key) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                "bind identity differs from configured Iroh key",
            )
            .into());
        }
        if capacity == 0 {
            return Err(Error::Config(
                "Iroh pending connection capacity must be nonzero".into(),
            ));
        }
        let key = (public_key, address.service().to_owned());
        let mut bindings = self.bindings.lock();
        if bindings.contains_key(&key) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                "Iroh service is already bound in this context",
            )
            .into());
        }
        let node = self.acquire(options)?;
        let resolved = IrohAddress::new(Some(public_key), address.service())?;
        let alpn = address.alpn();
        let (sender, incoming) = mpsc::channel(capacity);
        let endpoint = Endpoint::Iroh(resolved);
        let service = Arc::new(Service::new(
            sender,
            capacity,
            endpoint.clone(),
            setup,
            buffers,
        ));
        node.services.lock().insert(alpn.clone(), service.clone());
        bindings.insert(key.clone(), Arc::downgrade(&node));
        node.update_alpns();
        Ok(Registration {
            node,
            registry: Arc::downgrade(self),
            key,
            alpn,
            endpoint,
            service,
            incoming,
        })
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.service.cancel.cancel();
        // Keep unregister and rebind serialized so an old registration cannot
        // remove a newer listener's ALPN or sender.
        let registry = self.registry.upgrade();
        let mut bindings = registry.as_ref().map(|registry| registry.bindings.lock());
        self.node.services.lock().remove(&self.alpn);
        self.node.update_alpns();
        if let Some(bindings) = &mut bindings {
            bindings.remove(&self.key);
        }
    }
}

impl Registration {
    pub(crate) async fn initialize(&self) -> Result<()> {
        self.node.endpoint().await.map(|_| ())
    }
    #[cfg(test)]
    pub(crate) async fn accept(&mut self) -> Result<super::IrohStream> {
        self.accept_with_setup().await.map(|(stream, _)| stream)
    }
    pub(crate) async fn accept_with_setup(
        &mut self,
    ) -> Result<(super::IrohStream, crate::transport::setup::SetupState)> {
        let queued = self.incoming.recv().await.ok_or(Error::Closed)?;
        let stream = match queued.incoming {
            Incoming::Network(ready) => super::IrohStream::new(self.node.clone(), ready),
            Incoming::Local(io) => super::IrohStream::local(self.node.clone(), io),
        };
        Ok((stream, queued.setup))
    }
}
