//! Per-context inproc name registry, bind, connect, and listener.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use futures::channel::oneshot;
use rustc_hash::FxHashMap;
use tokio::sync::mpsc;

use omq_proto::error::{Error, Result};
use omq_proto::inproc::InprocPeerSnapshot;

use super::relay::{RelayReceiver, RelaySender};
use super::settle::{ConnectSettle, InprocSettle, SettleGuard, SettleWaiter};
use super::{InprocPort, RecvConfig};
use crate::transport::setup::{Admission, PendingHandshake};

/// Capacity of each command and relay-data lane of one connection. The data
/// lane of a conflating socket holds one message.
pub const DEFAULT_INPROC_HWM: usize = 1024;

/// What `connect` / `accept` hand back to the `SocketDriver` instead
/// of a byte stream. `out` and `in_rx` carry commands and, for peers
/// without a direct route, relayed messages.
#[derive(Debug)]
pub struct InprocConn {
    /// Outbound commands and fallback messages.
    pub out: RelaySender,
    /// Incoming commands and fallback messages.
    pub in_rx: RelayReceiver,
    /// Peer socket type, metadata, and connection options.
    pub peer: InprocPeerSnapshot,
    /// The peer's send HWM, for sizing this socket's receive ring.
    pub(crate) peer_send_hwm: usize,
    /// The peer's receive HWM, its part of the ring for this socket's sends.
    pub(crate) peer_recv_hwm: usize,
    /// Port this socket opens for the peer's direct sends.
    pub(crate) inbound: Option<Arc<InprocPort>>,
    /// Port the peer opens for this socket's direct sends.
    pub(crate) outbound: Option<Arc<InprocPort>>,
    /// Callers waiting for either side's commands to apply.
    pub(crate) settle: SettleGuard,
    /// A `connect` or `bind` waiting until this side's first commands applied.
    pub(crate) connect_waiter: Option<SettleWaiter>,
    /// The place of an accepted connection until its peer is ready.
    pub(crate) admission: Option<PendingHandshake>,
}

/// Sent from `connect` to `accept` through the registry. Carries
/// the connector's snapshot, the read end of the lanes it sends on, and
/// a oneshot through which the listener returns its own to the connector.
pub(super) struct InprocConnectRequest {
    connector: InprocPeerSnapshot,
    connector_to_listener_rx: RelayReceiver,
    connector_config: RecvConfig,
    connector_to_listener_port: Arc<InprocPort>,
    listener_to_connector_port: Arc<InprocPort>,
    listener_settle: SettleGuard,
    /// A publishing connector's `connect`, waiting for the listener's
    /// subscriptions, or the listener's `bind`.
    listener_waiter: Option<SettleWaiter>,
    accept_ack: oneshot::Sender<InprocAck>,
}

struct InprocAck {
    listener: InprocPeerSnapshot,
    listener_to_connector_rx: RelayReceiver,
    listener_config: RecvConfig,
}

#[derive(Debug)]
struct InprocBinding {
    id: u64,
    tx: mpsc::Sender<InprocConnectRequest>,
    /// Completes once the dialers that waited for this binding are connected.
    connecting: Option<tokio::sync::oneshot::Receiver<()>>,
}

/// Per-context registry of bound inproc names -> request channel.
#[derive(Debug, Default)]
pub struct InprocRegistry {
    next_id: AtomicU64,
    names: Mutex<Names>,
}

#[derive(Debug, Default)]
struct Names {
    bound: FxHashMap<String, InprocBinding>,
    /// Dialers of names that are not bound, in the order in which they came.
    waiting: FxHashMap<String, BTreeMap<u64, oneshot::Sender<SettleWaiter>>>,
    /// The context ends, so nobody binds a name any more.
    ended: bool,
}

impl Names {
    fn is_bound(&self, name: &str) -> bool {
        self.bound
            .get(name)
            .is_some_and(|binding| !binding.tx.is_closed())
    }
}

impl InprocRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn names(&self) -> std::sync::MutexGuard<'_, Names> {
        self.names.lock().expect("inproc registry poisoned")
    }

    pub(crate) fn is_bound(&self, name: &str) -> bool {
        self.names().is_bound(name)
    }

    /// Wait for a bind of `name`. `None` if it is bound.
    pub(crate) fn wait_for_bind<'a>(&'a self, name: &'a str) -> Option<BindWait<'a>> {
        let mut names = self.names();
        if names.is_bound(name) {
            return None;
        }

        let id = self.next_id();
        let (waiting, bound) = oneshot::channel();
        // Without a place in the list, the wait ends at once.
        if !names.ended {
            let dialers = names.waiting.entry(name.to_string()).or_default();
            dialers.insert(id, waiting);
        }

        Some(BindWait {
            registry: self,
            name,
            id,
            bound,
        })
    }

    /// Take the signal that the dialers which waited for this binding are
    /// connected. `None` if there were none.
    pub(crate) fn take_connecting(&self, name: &str) -> Option<tokio::sync::oneshot::Receiver<()>> {
        self.names().bound.get_mut(name)?.connecting.take()
    }

    #[cfg(test)]
    pub(super) fn waiting_dialers(&self) -> usize {
        self.names().waiting.values().map(BTreeMap::len).sum()
    }

    /// The context ends: no dialer waits for a bind any more.
    pub(crate) fn end_waits(&self) {
        let waiting = {
            let mut names = self.names();
            names.ended = true;
            std::mem::take(&mut names.waiting)
        };
        drop(waiting);
    }
}

/// The place of a dialer that waits for a bind.
#[derive(Debug)]
pub(crate) struct BindWait<'a> {
    registry: &'a InprocRegistry,
    name: &'a str,
    id: u64,
    bound: oneshot::Receiver<SettleWaiter>,
}

impl BindWait<'_> {
    /// Returns what the binder waits for: hold it until the connection is up.
    /// `None` if nobody will bind the name.
    pub(crate) async fn bound(mut self) -> Option<SettleWaiter> {
        (&mut self.bound).await.ok()
    }
}

impl Drop for BindWait<'_> {
    fn drop(&mut self) {
        let Ok(mut names) = self.registry.names.lock() else {
            return;
        };
        if let Some(dialers) = names.waiting.get_mut(self.name) {
            dialers.remove(&self.id);
            if dialers.is_empty() {
                names.waiting.remove(self.name);
            }
        }
    }
}

pub(crate) fn standalone_registry() -> Arc<InprocRegistry> {
    static REGISTRY: std::sync::LazyLock<Arc<InprocRegistry>> =
        std::sync::LazyLock::new(|| Arc::new(InprocRegistry::new()));

    REGISTRY.clone()
}

/// Bind to `name`. The returned `InprocListener` yields one
/// `InprocConn` per accepted connector. `snapshot` is captured
/// here so we can hand it back to each connector synchronously
/// during `accept`. Dialers that wait for the name connect at once.
pub(crate) fn bind(
    registry: Arc<InprocRegistry>,
    name: &str,
    snapshot: InprocPeerSnapshot,
    config: RecvConfig,
) -> Result<InprocListener> {
    let (tx, rx) = mpsc::channel(32);
    let binding_id = registry.next_id();

    let waiting = {
        let mut names = registry.names();
        if names.is_bound(name) {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("inproc name already bound: {name}"),
            )));
        }

        let (waiter, connected) = SettleWaiter::new();
        let waiting = names.waiting.remove(name).map(|dialers| (dialers, waiter));
        let binding = InprocBinding {
            id: binding_id,
            tx,
            connecting: waiting.is_some().then_some(connected),
        };
        names.bound.insert(name.to_string(), binding);
        waiting
    };

    if let Some((dialers, waiter)) = waiting {
        for dialer in dialers.into_values() {
            let _ = dialer.send(waiter.clone());
        }
    }

    Ok(InprocListener {
        registry,
        binding_id,
        name: name.to_string(),
        endpoint: omq_proto::endpoint::Endpoint::Inproc {
            name: name.to_string(),
        },
        snapshot,
        config,
        incoming: rx,
        pending: None,
    })
}

pub(crate) async fn connect(
    registry: &InprocRegistry,
    name: &str,
    snapshot: InprocPeerSnapshot,
    config: RecvConfig,
    settle: ConnectSettle,
) -> Result<InprocConn> {
    let place = reserve_request(registry, name).await?;
    request_connection(place, name, snapshot, config, settle).await
}

/// Reserve a place for one request in the queue of the listener at `name`.
pub(super) async fn reserve_request(
    registry: &InprocRegistry,
    name: &str,
) -> Result<mpsc::OwnedPermit<InprocConnectRequest>> {
    let req_tx = {
        let names = registry.names();
        names.bound.get(name).map(|binding| binding.tx.clone())
    }
    .ok_or_else(|| Error::InvalidEndpoint(format!("no inproc binding: {name}")))?;

    req_tx
        .reserve_owned()
        .await
        .map_err(|_| Error::InvalidEndpoint(format!("inproc binding closed: {name}")))
}

/// Send the request and wait for the listener's answer.
pub(super) async fn request_connection(
    place: mpsc::OwnedPermit<InprocConnectRequest>,
    name: &str,
    snapshot: InprocPeerSnapshot,
    config: RecvConfig,
    settle: ConnectSettle,
) -> Result<InprocConn> {
    // Connector to listener. The listener opens the other direction.
    let (c2l_tx, c2l_rx) = config.relay();
    let (ack_tx, ack_rx) = oneshot::channel();
    let c2l_port = InprocPort::new();
    let l2c_port = InprocPort::new();
    let (connector_settle, listener_settle) = InprocSettle::pair();

    let request = InprocConnectRequest {
        connector: snapshot,
        connector_to_listener_rx: c2l_rx,
        connector_config: config,
        connector_to_listener_port: c2l_port.clone(),
        listener_to_connector_port: l2c_port.clone(),
        listener_settle,
        listener_waiter: settle.listener,
        accept_ack: ack_tx,
    };

    // The listener may have closed since. Nobody takes the request then, and
    // it ends with the queue, which lives as long as a sender does.
    drop(place.send(request));
    let ack = ack_rx
        .await
        .map_err(|_| Error::InvalidEndpoint(format!("inproc accept dropped: {name}")))?;

    Ok(InprocConn {
        out: c2l_tx,
        in_rx: ack.listener_to_connector_rx,
        peer: ack.listener,
        peer_send_hwm: ack.listener_config.send_hwm,
        peer_recv_hwm: ack.listener_config.recv_hwm,
        inbound: port_of(&config, l2c_port),
        outbound: port_of(&ack.listener_config, c2l_port),
        settle: connector_settle,
        connect_waiter: settle.connector,
        admission: None,
    })
}

/// The port of the socket with this configuration, if that receives through it.
fn port_of(receiver: &RecvConfig, port: Arc<InprocPort>) -> Option<Arc<InprocPort>> {
    port.set_conflates(receiver.conflate);
    receiver.direct.then_some(port)
}

/// Bound inproc listener. Releases its registry slot on drop.
#[derive(Debug)]
pub struct InprocListener {
    registry: Arc<InprocRegistry>,
    binding_id: u64,
    name: String,
    endpoint: omq_proto::endpoint::Endpoint,
    snapshot: InprocPeerSnapshot,
    config: RecvConfig,
    incoming: mpsc::Receiver<InprocConnectRequest>,
    /// Bounds the accepted connections whose peers are not ready.
    pending: Option<Admission>,
}

impl InprocListener {
    /// Inproc name this listener owns.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The endpoint this listener is bound to (always inproc).
    pub fn local_endpoint(&self) -> &omq_proto::endpoint::Endpoint {
        &self.endpoint
    }

    /// Let connectors wait while `limit` accepted peers are not ready.
    pub(crate) fn limit_pending(&mut self, limit: usize) {
        self.pending = Some(Admission::new(limit));
    }

    /// Accept the next incoming connector. Returns the connector's
    /// snapshot via the `InprocConn`. Acks back our own snapshot.
    pub async fn accept(&mut self) -> Result<InprocConn> {
        // First the place, for a request must not get lost if the caller stops
        // waiting for one.
        let admission = match &self.pending {
            Some(pending) => Some(PendingHandshake::from_socket(pending.acquire().await)),
            None => None,
        };
        let req = self.incoming.recv().await.ok_or(Error::Closed)?;
        let InprocConnectRequest {
            connector,
            connector_to_listener_rx,
            connector_config,
            connector_to_listener_port,
            listener_to_connector_port,
            listener_settle,
            listener_waiter,
            accept_ack,
        } = req;

        let (out, listener_to_connector_rx) = self.config.relay();
        let _ = accept_ack.send(InprocAck {
            listener: self.snapshot.clone(),
            listener_to_connector_rx,
            listener_config: self.config,
        });

        Ok(InprocConn {
            out,
            in_rx: connector_to_listener_rx,
            peer: connector,
            peer_send_hwm: connector_config.send_hwm,
            peer_recv_hwm: connector_config.recv_hwm,
            inbound: port_of(&self.config, connector_to_listener_port),
            outbound: port_of(&connector_config, listener_to_connector_port),
            settle: listener_settle,
            connect_waiter: listener_waiter,
            admission,
        })
    }
}

impl Drop for InprocListener {
    fn drop(&mut self) {
        if let Ok(mut names) = self.registry.names.lock()
            && names
                .bound
                .get(&self.name)
                .is_some_and(|binding| binding.id == self.binding_id)
        {
            names.bound.remove(&self.name);
        }
    }
}
