use std::sync::{Arc, Weak};

use omq_proto::{Endpoint, Error, IrohAddress, IrohOptions, Result};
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
    pub(crate) fn reserve(
        self: &Arc<Self>,
        options: &IrohOptions,
        address: &IrohAddress,
        capacity: usize,
    ) -> Result<Registration> {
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
        let service = Arc::new(Service::new(sender, capacity, endpoint.clone()));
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
    pub(crate) fn configure(
        &self,
        setup: crate::transport::setup::AcceptSetup,
        buffers: super::Buffers,
    ) -> Result<()> {
        self.service
            .buffers
            .set(buffers)
            .map_err(|_| Error::Config("Iroh service buffers are already configured".into()))?;
        self.service
            .setup
            .set(setup)
            .map_err(|_| Error::Config("Iroh service setup is already configured".into()))
    }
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
