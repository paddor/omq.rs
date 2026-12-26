//! Per-context inproc name registry, bind, connect, and listener.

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
    /// A `connect` waiting until this side's first commands applied.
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
    /// subscriptions.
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
}

/// Per-context registry of bound inproc names -> request channel.
#[derive(Debug, Default)]
pub struct InprocRegistry {
    next_binding_id: AtomicU64,
    binds: Mutex<FxHashMap<String, InprocBinding>>,
}

impl InprocRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn next_binding_id(&self) -> u64 {
        self.next_binding_id.fetch_add(1, Ordering::Relaxed) + 1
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
/// during `accept`.
pub(crate) fn bind(
    registry: Arc<InprocRegistry>,
    name: &str,
    snapshot: InprocPeerSnapshot,
    config: RecvConfig,
) -> Result<InprocListener> {
    let (tx, rx) = mpsc::channel(32);
    let binding_id = registry.next_binding_id();

    {
        let mut reg = registry.binds.lock().expect("inproc registry poisoned");
        if let Some(existing) = reg.get(name)
            && !existing.tx.is_closed()
        {
            return Err(Error::InvalidEndpoint(format!(
                "inproc name already bound: {name}"
            )));
        }

        reg.insert(name.to_string(), InprocBinding { id: binding_id, tx });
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
        let reg = registry.binds.lock().expect("inproc registry poisoned");
        reg.get(name).map(|binding| binding.tx.clone())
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
    let (connector_waiter, listener_waiter) = match settle {
        ConnectSettle::None => (None, None),
        ConnectSettle::Connector(waiter) => (Some(waiter), None),
        ConnectSettle::Listener(waiter) => (None, Some(waiter)),
    };

    let request = InprocConnectRequest {
        connector: snapshot,
        connector_to_listener_rx: c2l_rx,
        connector_config: config,
        connector_to_listener_port: c2l_port.clone(),
        listener_to_connector_port: l2c_port.clone(),
        listener_settle,
        listener_waiter,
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
        connect_waiter: connector_waiter,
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
        if let Ok(mut reg) = self.registry.binds.lock()
            && reg
                .get(&self.name)
                .is_some_and(|binding| binding.id == self.binding_id)
        {
            reg.remove(&self.name);
        }
    }
}
