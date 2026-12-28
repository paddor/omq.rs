//! Transport dispatch types and bind / connect helpers.
//!
//! `AnyStream` is the common byte-stream half (TCP or IPC); inproc
//! has its own non-byte-stream Message-channel pair carried inside
//! `AnyConn::Inproc`. `AnyListener` wraps the same three transports
//! on the bind side. `bind_any` / `connect_any` are the dispatch
//! entry points the socket actor calls from its bind / dial paths.

mod stream;

use std::sync::Arc;

use omq_proto::endpoint::{Endpoint, Host};
use omq_proto::error::{Error, Result};

use crate::transport::std_listener::Adopted;
use crate::transport::{
    InprocConn, InprocPeerSnapshot, IpcTransport, Listener as _, PeerIdent, TcpTransport,
    Transport as _, inproc as inproc_transport,
};

pub(super) use omq_proto::message::generated_identity;
pub(crate) use stream::{AnyReadHalf, AnyStream, AnyWriteHalf, Migratable};

/// Per-attempt settings for carriers with TLS/HTTP setup.
#[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
#[derive(Debug, Clone, Copy)]
pub(super) struct CarrierConnect<'a> {
    #[cfg(feature = "iroh")]
    pub(super) iroh_node: Option<&'a Arc<crate::transport::iroh::Node>>,
    pub(super) options: &'a omq_proto::Options,
    /// Absolute setup deadline of this attempt.
    #[cfg_attr(not(feature = "quic"), expect(dead_code))]
    pub(super) deadline: Option<std::time::Instant>,
    /// Data IO runtimes; QUIC connects on the peer's assigned runtime.
    #[cfg(feature = "quic")]
    pub(super) io_pool: &'a crate::context::IoPoolHandle,
    /// The runtime that served the connect route before.
    #[cfg(feature = "quic")]
    pub(super) io_thread: Option<usize>,
}

/// What `bind_any` / `connect_any` hand back. Either a byte-stream
/// (TCP / IPC - runs the ZMTP codec via `ConnectionDriver`) or a
/// pre-paired Message channel (inproc - runs the codec-less
/// `InprocPeerDriver`).
pub(crate) enum AnyConn {
    ByteStream {
        stream: AnyStream,
        peer_ident: PeerIdent,
        leftover: bytes::Bytes,
        setup: Option<crate::transport::setup::SetupState>,
    },
    Inproc {
        conn: InprocConn,
        peer_ident: PeerIdent,
    },
}

impl std::fmt::Debug for AnyConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ByteStream { peer_ident, .. } => f
                .debug_struct("AnyConn::ByteStream")
                .field("peer_ident", peer_ident)
                .finish(),
            Self::Inproc { peer_ident, .. } => f
                .debug_struct("AnyConn::Inproc")
                .field("peer_ident", peer_ident)
                .finish(),
        }
    }
}

impl AnyConn {
    pub(crate) fn peer_ident(&self) -> &PeerIdent {
        match self {
            Self::ByteStream { peer_ident, .. } | Self::Inproc { peer_ident, .. } => peer_ident,
        }
    }
}

pub(super) struct BoundListener {
    pub(super) listener: AnyListener,
    pub(super) endpoint: Endpoint,
}

pub(super) enum AnyListener {
    #[cfg(feature = "iroh")]
    Iroh(crate::transport::iroh::Registration),
    Tcp(crate::transport::tcp::TcpListener),
    Inproc(crate::transport::InprocListener),
    Ipc(crate::transport::ipc::IpcListener),
    #[cfg(target_os = "linux")]
    Shm(crate::transport::ipc::IpcListener, Endpoint),
    #[cfg(feature = "ws")]
    Ws(crate::transport::ws::WsListener),
    #[cfg(feature = "quic")]
    Quic(Box<crate::transport::quic::QuicListener>),
}

impl AnyListener {
    pub(super) fn local_endpoint(&self) -> &Endpoint {
        match self {
            #[cfg(feature = "iroh")]
            Self::Iroh(l) => &l.endpoint,
            Self::Tcp(l) => l.local_endpoint(),
            Self::Inproc(l) => l.local_endpoint(),
            Self::Ipc(l) => l.local_endpoint(),
            #[cfg(target_os = "linux")]
            Self::Shm(_, endpoint) => endpoint,
            #[cfg(feature = "ws")]
            Self::Ws(l) => l.local_endpoint(),
            #[cfg(feature = "quic")]
            Self::Quic(l) => l.local_endpoint(),
        }
    }

    #[cfg(feature = "quic")]
    pub(super) fn quic_sockets(&self) -> Option<crate::transport::quic::ListenerSockets> {
        match self {
            Self::Quic(listener) => Some(listener.sockets()),
            _ => None,
        }
    }

    /// Bound the accepted inproc peers that are not ready. Other transports
    /// count theirs during setup.
    pub(super) fn limit_pending_inproc(&mut self, limit: usize) {
        if let Self::Inproc(listener) = self {
            listener.limit_pending(limit);
        }
    }

    pub(super) async fn accept(&mut self) -> Result<AnyConn> {
        match self {
            #[cfg(feature = "iroh")]
            Self::Iroh(l) => {
                let (stream, setup) = l.accept_with_setup().await?;
                let peer_ident = PeerIdent::Iroh(stream.remote_key());
                Ok(AnyConn::ByteStream {
                    stream: AnyStream::Iroh(Box::new(stream)),
                    peer_ident,
                    leftover: bytes::Bytes::new(),
                    setup: Some(setup),
                })
            }
            Self::Tcp(l) => l
                .accept()
                .await
                .map(|(s, peer_ident)| byte_stream(AnyStream::Tcp(s), peer_ident)),
            Self::Inproc(l) => {
                let peer_ident = PeerIdent::Inproc(l.name().to_string());
                let conn = l.accept().await?;
                Ok(AnyConn::Inproc { conn, peer_ident })
            }
            #[cfg(target_os = "linux")]
            Self::Shm(l, _) => l
                .accept()
                .await
                .map(|(s, peer_ident)| byte_stream(AnyStream::Ipc(s), peer_ident)),
            Self::Ipc(l) => l
                .accept()
                .await
                .map(|(s, peer_ident)| byte_stream(AnyStream::Ipc(s), peer_ident)),
            #[cfg(feature = "ws")]
            Self::Ws(l) => {
                let (accepted, addr, setup) = l.accept().await?;
                Ok(AnyConn::ByteStream {
                    stream: AnyStream::Ws(Box::new(accepted.transport)),
                    peer_ident: PeerIdent::Socket(addr),
                    leftover: accepted.leftover,
                    setup: Some(setup),
                })
            }
            #[cfg(feature = "quic")]
            Self::Quic(l) => {
                let (stream, addr, setup) = l.accept().await?;
                Ok(AnyConn::ByteStream {
                    stream: AnyStream::Quic(Box::new(stream)),
                    peer_ident: PeerIdent::Socket(addr),
                    leftover: bytes::Bytes::new(),
                    setup: Some(setup),
                })
            }
        }
    }
}

impl From<Adopted> for BoundListener {
    fn from(adopted: Adopted) -> Self {
        let listener = match adopted {
            Adopted::Tcp(listener) => AnyListener::Tcp(listener),
            #[cfg(unix)]
            Adopted::Ipc(listener) => AnyListener::Ipc(listener),
        };
        let endpoint = listener.local_endpoint().clone();
        Self { listener, endpoint }
    }
}

/// Listener settings for carriers with TLS/HTTP setup.
#[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
pub(super) struct CarrierAccept<'a> {
    #[cfg(feature = "iroh")]
    pub(super) iroh_registry: Arc<crate::transport::iroh::Registry>,
    pub(super) options: &'a omq_proto::Options,
    pub(super) setup: crate::transport::setup::AcceptSetup,
}

/// What a socket brings to inproc binds and connects.
pub(super) struct InprocSetup {
    pub(super) registry: Arc<inproc_transport::InprocRegistry>,
    pub(super) snapshot: InprocPeerSnapshot,
    pub(super) recv: inproc_transport::RecvConfig,
}

/// Bind dispatch: route an endpoint to its transport's listener and wrap it.
///
/// `lz4+tcp://` reuses the TCP listener; the per-connection
/// transform is installed by the actor based on the endpoint scheme.
pub(super) async fn bind_any(
    endpoint: &Endpoint,
    options: &omq_proto::Options,
    inproc: &InprocSetup,
    #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))] carrier: CarrierAccept<'_>,
) -> Result<BoundListener> {
    #[cfg(feature = "iroh")]
    if let Endpoint::Iroh(address) = endpoint {
        return bind_iroh(address, carrier).await;
    }
    if endpoint.is_tcp_family() {
        let listener = AnyListener::Tcp(
            TcpTransport::bind_with(&endpoint.without_compression(), options).await?,
        );
        let resolved = endpoint.rewrap(listener.local_endpoint().clone());
        return Ok(BoundListener {
            listener,
            endpoint: resolved,
        });
    }

    #[cfg(feature = "ws")]
    if endpoint.is_ws_family() {
        return bind_ws(endpoint, carrier).await;
    }

    #[cfg(feature = "quic")]
    if endpoint.is_quic_family() {
        let mut quic_listener =
            crate::transport::quic::bind(endpoint, carrier.setup, carrier.options).await?;
        let resolved = quic_listener.local_endpoint().clone();
        quic_listener.set_monitor_endpoint(resolved.clone());

        return Ok(BoundListener {
            listener: AnyListener::Quic(Box::new(quic_listener)),
            endpoint: resolved,
        });
    }

    #[cfg(target_os = "linux")]
    if let Endpoint::Shm(path) = endpoint {
        let listener =
            crate::transport::ipc::bind_shm(&Endpoint::Ipc(path.clone()), options.backlog)?;
        return Ok(BoundListener {
            listener: AnyListener::Shm(listener, endpoint.clone()),
            endpoint: endpoint.clone(),
        });
    }

    let listener = match endpoint {
        Endpoint::Inproc { name } => AnyListener::Inproc(inproc_transport::bind(
            inproc.registry.clone(),
            name,
            inproc.snapshot.clone(),
            inproc.recv,
        )?),
        Endpoint::Ipc(_) => {
            AnyListener::Ipc(IpcTransport::bind_with_backlog(endpoint, options.backlog).await?)
        }
        other => return Err(Error::UnsupportedScheme(other.scheme().to_string())),
    };

    let resolved = listener.local_endpoint().clone();
    Ok(BoundListener {
        listener,
        endpoint: resolved,
    })
}

/// Bind a WS/WSS listener. WSS needs the server certificate and key.
#[cfg(feature = "ws")]
async fn bind_ws(endpoint: &Endpoint, carrier: CarrierAccept<'_>) -> Result<BoundListener> {
    let plain = endpoint.without_compression();
    let wss_tls = &carrier.options.wss_tls;

    let tls_acc = if matches!(plain, Endpoint::Wss { .. }) {
        let cert = wss_tls.server_cert_pem.as_deref().ok_or_else(|| {
            Error::Protocol("wss:// bind requires server_cert_pem in WssTls options".into())
        })?;
        let key = wss_tls.server_key_pem.as_deref().ok_or_else(|| {
            Error::Protocol("wss:// bind requires server_key_pem in WssTls options".into())
        })?;

        Some(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(
            crate::transport::tls::server_config(cert, key)?,
        )))
    } else {
        None
    };

    let mut ws_listener =
        crate::transport::ws::bind(&plain, tls_acc, carrier.setup, carrier.options).await?;
    // Report the bound port and keep any wrapper (e.g. lz4+ws://).
    let resolved = endpoint.rewrap(ws_listener.local_endpoint().clone());
    ws_listener.set_monitor_endpoint(resolved.clone());

    Ok(BoundListener {
        listener: AnyListener::Ws(ws_listener),
        endpoint: resolved,
    })
}

/// Validate connect-side DNS synchronously before registering a dialer.
/// No socket connect happens here; reconnect attempts resolve again later.
pub(super) async fn preflight_connect_endpoint_resolution(endpoint: &Endpoint) -> Result<()> {
    if endpoint.is_tcp_family() {
        let plain = endpoint.without_compression();
        let Endpoint::Tcp { host, port } = &plain else {
            unreachable!();
        };

        return preflight_connect_host(host, *port).await;
    }

    #[cfg(feature = "ws")]
    if endpoint.is_ws_family() {
        let plain = endpoint.without_compression();
        let (host, port) = match &plain {
            Endpoint::Ws { host, port, .. } | Endpoint::Wss { host, port, .. } => (host, *port),
            _ => unreachable!(),
        };

        return preflight_connect_host(host, port).await;
    }

    #[cfg(feature = "quic")]
    if let Endpoint::Quic { host, port } = endpoint {
        return preflight_connect_host(host, *port).await;
    }

    match endpoint {
        #[cfg(feature = "iroh")]
        Endpoint::Iroh(_) => Ok(()),
        Endpoint::Inproc { .. } | Endpoint::Ipc(_) | Endpoint::Shm(_) => Ok(()),
        other => Err(Error::UnsupportedScheme(other.scheme().to_string())),
    }
}

async fn preflight_connect_host(host: &Host, port: u16) -> Result<()> {
    crate::transport::dns::connect_addrs(host, port)
        .await
        .map(|_| ())
}

/// Connect dispatch (single attempt). Used under `dial_with_backoff`.
pub(super) async fn connect_any(
    endpoint: &Endpoint,
    options: &omq_proto::Options,
    inproc: &InprocSetup,
    settle: inproc_transport::ConnectSettle,
    #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))] carrier: CarrierConnect<'_>,
) -> Result<AnyConn> {
    #[cfg(feature = "iroh")]
    if let Endpoint::Iroh(address) = endpoint {
        return connect_iroh(address, carrier).await;
    }
    if endpoint.is_tcp_family() {
        let s = TcpTransport::connect_with(&endpoint.without_compression(), options).await?;
        return Ok(byte_stream(
            AnyStream::Tcp(s),
            peer_ident_for_endpoint(endpoint),
        ));
    }

    #[cfg(feature = "ws")]
    if endpoint.is_ws_family() {
        return connect_ws(endpoint, carrier).await;
    }

    #[cfg(feature = "quic")]
    if endpoint.is_quic_family() {
        return connect_quic(endpoint, carrier).await;
    }

    // SHM sets up over a Unix stream; the actor wraps it after connect.
    #[cfg(target_os = "linux")]
    if let Endpoint::Shm(path) = endpoint {
        let stream = IpcTransport::connect(&Endpoint::Ipc(path.clone())).await?;
        return Ok(byte_stream(
            AnyStream::Ipc(stream),
            peer_ident_for_endpoint(endpoint),
        ));
    }

    match endpoint {
        Endpoint::Inproc { name } => {
            let conn = inproc_transport::connect(
                &inproc.registry,
                name,
                inproc.snapshot.clone(),
                inproc.recv,
                settle,
            )
            .await?;

            Ok(AnyConn::Inproc {
                conn,
                peer_ident: PeerIdent::Inproc(name.clone()),
            })
        }
        Endpoint::Ipc(_) => {
            let s = IpcTransport::connect(endpoint).await?;
            Ok(byte_stream(
                AnyStream::Ipc(s),
                peer_ident_for_endpoint(endpoint),
            ))
        }
        other => Err(Error::UnsupportedScheme(other.scheme().to_string())),
    }
}

/// Connect a WS/WSS transport. Bytes read past the HTTP upgrade belong to
/// the ZMTP stream.
#[cfg(feature = "ws")]
async fn connect_ws(endpoint: &Endpoint, carrier: CarrierConnect<'_>) -> Result<AnyConn> {
    let plain = endpoint.without_compression();
    let (host, port, path) = match &plain {
        Endpoint::Ws {
            host, port, path, ..
        }
        | Endpoint::Wss {
            host, port, path, ..
        } => (host, *port, path.as_str()),
        _ => unreachable!(),
    };

    let target = crate::transport::ws::WsTarget {
        host,
        port,
        path,
        tls: matches!(plain, Endpoint::Wss { .. }),
    };

    let connected = crate::transport::ws::connect(target, carrier.options).await?;

    Ok(AnyConn::ByteStream {
        stream: AnyStream::Ws(Box::new(connected.transport)),
        peer_ident: peer_ident_for_endpoint(endpoint),
        leftover: connected.leftover,
        setup: None,
    })
}

/// A connected byte stream with no buffered bytes or carrier setup state.
fn byte_stream(stream: AnyStream, peer_ident: PeerIdent) -> AnyConn {
    AnyConn::ByteStream {
        stream,
        peer_ident,
        leftover: bytes::Bytes::new(),
        setup: None,
    }
}

pub(super) fn peer_ident_for_endpoint(endpoint: &Endpoint) -> PeerIdent {
    match endpoint {
        Endpoint::Tcp { host, port } => PeerIdent::Path(format!("{host}:{port}")),
        Endpoint::Inproc { name } => PeerIdent::Inproc(name.clone()),
        #[cfg(feature = "iroh")]
        Endpoint::Iroh(address) => address
            .public_key()
            .map_or_else(|| PeerIdent::Path(endpoint.to_string()), PeerIdent::Iroh),
        other => PeerIdent::Path(other.to_string()),
    }
}

pub(super) fn peer_ident_socket_addr(ident: &PeerIdent) -> Option<std::net::SocketAddr> {
    match ident {
        PeerIdent::Socket(a) => Some(*a),
        _ => None,
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "iroh")]
async fn bind_iroh(
    address: &omq_proto::IrohAddress,
    carrier: CarrierAccept<'_>,
) -> Result<BoundListener> {
    let listener =
        carrier
            .iroh_registry
            .reserve_configured(carrier.options, address, carrier.setup)?;
    listener.initialize().await?;
    let resolved = listener.endpoint.clone();
    Ok(BoundListener {
        listener: AnyListener::Iroh(listener),
        endpoint: resolved,
    })
}

#[cfg(feature = "iroh")]
async fn connect_iroh(
    address: &omq_proto::IrohAddress,
    carrier: CarrierConnect<'_>,
) -> Result<AnyConn> {
    let node = carrier
        .iroh_node
        .ok_or_else(|| Error::Config("missing Iroh node reservation".into()))?;
    let stream = Box::pin(node.connect_with_buffers(
        address,
        &carrier.options.iroh,
        crate::transport::iroh::Buffers::from(carrier.options),
    ))
    .await?;
    let peer = PeerIdent::Iroh(stream.remote_key());
    Ok(byte_stream(AnyStream::Iroh(Box::new(stream)), peer))
}

#[cfg(feature = "quic")]
async fn connect_quic(endpoint: &Endpoint, carrier: CarrierConnect<'_>) -> Result<AnyConn> {
    let stream = crate::transport::quic::connect(
        endpoint,
        carrier.options,
        carrier.deadline,
        carrier.io_pool.reserve_thread_or(carrier.io_thread),
    )
    .await?;
    let peer_ident = PeerIdent::Socket(stream.remote_address());

    Ok(byte_stream(AnyStream::Quic(Box::new(stream)), peer_ident))
}
