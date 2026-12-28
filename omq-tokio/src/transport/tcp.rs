//! TCP transport.
//!
//! Binds `tcp://host:port`, supports IPv4 and IPv6 (bracketed), wildcard (`*`
//! for bind), DNS names, and port 0 (OS-assigned). `TCP_NODELAY` is always on
//! to match libzmq's default; Nagle is not what you want for ZMQ-style
//! message traffic.

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener as TokioTcpListener, TcpSocket, TcpStream};

use omq_proto::endpoint::{Endpoint, Host};
use omq_proto::error::{Error, Result};
use omq_proto::options::Options;

use super::{Listener, PeerIdent, Transport};

/// TCP transport with DNS resolution and nonblocking stream I/O.
#[derive(Debug)]
pub struct TcpTransport;

impl Transport for TcpTransport {
    type Stream = TcpStream;
    type Listener = TcpListener;

    fn scheme() -> &'static str {
        "tcp"
    }

    async fn bind(endpoint: &Endpoint) -> Result<Self::Listener> {
        Self::bind_with(endpoint, &Options::default()).await
    }

    async fn connect(endpoint: &Endpoint) -> Result<Self::Stream> {
        Self::connect_with(endpoint, &Options::default()).await
    }
}

impl TcpTransport {
    /// Connect with the socket buffer sizes of `options`.
    pub(crate) async fn connect_with(endpoint: &Endpoint, options: &Options) -> Result<TcpStream> {
        let Endpoint::Tcp { host, port } = endpoint else {
            return Err(Error::InvalidEndpoint(format!(
                "TCP transport got non-TCP endpoint: {endpoint}"
            )));
        };

        let addrs = super::dns::connect_addrs(host, *port).await?;
        let stream = connect_any(addrs, options).await?;
        stream.set_nodelay(true)?;
        Ok(stream)
    }

    /// Bind with the listen backlog and socket buffer sizes of `options`.
    pub(crate) async fn bind_with(endpoint: &Endpoint, options: &Options) -> Result<TcpListener> {
        let Endpoint::Tcp { host, port } = endpoint else {
            return Err(Error::InvalidEndpoint(format!(
                "TCP transport got non-TCP endpoint: {endpoint}"
            )));
        };

        let addr = super::dns::bind_addr(host, *port).await?;
        let listener = reuse_addr_bind(addr, options)?;
        let endpoint = endpoint_of(listener.local_addr()?);

        Ok(TcpListener {
            inner: listener,
            endpoint,
        })
    }
}

pub(crate) fn endpoint_of(local: SocketAddr) -> Endpoint {
    Endpoint::Tcp {
        host: Host::Ip(local.ip()),
        port: local.port(),
    }
}

/// Bound TCP listener.
#[derive(Debug)]
pub struct TcpListener {
    inner: TokioTcpListener,
    endpoint: Endpoint,
}

impl TcpListener {
    /// Accept on a socket that already listens. Its backlog stays, the buffer
    /// sizes of `options` apply as in [`reuse_addr_bind`].
    pub(crate) fn adopt(
        listener: std::net::TcpListener,
        endpoint: Endpoint,
        options: &Options,
    ) -> Result<Self> {
        listener.set_nonblocking(true)?;
        options.apply_bind_device(&listener)?;
        let _ = options.apply_socket_buffers(&listener);

        Ok(Self {
            inner: TokioTcpListener::from_std(listener)?,
            endpoint,
        })
    }
}

impl Listener for TcpListener {
    type Stream = TcpStream;

    fn local_endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    async fn accept(&mut self) -> Result<(Self::Stream, PeerIdent)> {
        let (stream, peer) = self.inner.accept().await?;
        // A peer that already reset can fail this. That is no accept
        // error: the listener must not back off for it.
        let _ = stream.set_nodelay(true);
        Ok((stream, PeerIdent::Socket(peer)))
    }
}

/// Listen on `addr` with the backlog and buffer sizes of `options`. Accepted
/// connections inherit the sizes. The TCP handshake settles the segment size
/// from them: with a smaller receive buffer set only afterward, a peer with
/// large segments, as on loopback, stalls after nearly every one.
pub(crate) fn reuse_addr_bind(addr: SocketAddr, options: &Options) -> Result<TokioTcpListener> {
    let domain = if addr.is_ipv4() {
        socket2::Domain::IPV4
    } else {
        socket2::Domain::IPV6
    };

    let sock = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    // On Windows, SO_REUSEADDR lets a second socket bind a port that is
    // still listening. Elsewhere it only allows rebinding past TIME_WAIT.
    #[cfg(not(windows))]
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    options.apply_bind_device(&sock)?;
    // Best effort: an OS may reject a size above its limit.
    let _ = options.apply_socket_buffers(&sock);
    // An IPv6 wildcard also takes IPv4. Windows does that on request only.
    if addr.is_ipv6() {
        let _ = sock.set_only_v6(false);
    }
    sock.bind(&addr.into())?;
    sock.listen(super::listen_backlog(options.backlog))?;

    Ok(TokioTcpListener::from_std(std::net::TcpListener::from(
        sock,
    ))?)
}

/// Dial `addrs` in order and return the first stream that connects. See
/// [`super::dns::first_connected`]: an address that drops SYNs does not
/// hold up the ones after it. The buffer sizes of `options` are set before the
/// handshake, as in [`reuse_addr_bind`].
pub(crate) async fn connect_any(addrs: Vec<SocketAddr>, options: &Options) -> Result<TcpStream> {
    super::dns::first_connected(addrs, |addr| async move {
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        options.apply_bind_device(&socket)?;
        let _ = options.apply_socket_buffers(&socket);
        reject_self_connect(socket.connect(addr).await?)
    })
    .await
    .map_err(|error| {
        Error::Io(error.unwrap_or_else(|| io::Error::other("no addresses to connect")))
    })
}

/// A dial to a free local port can get that same port as its source and
/// connect to itself (TCP simultaneous open). The handshake would then run
/// against the socket itself. Nothing listens on that port, so this reports
/// it as refused and the dialer retries.
pub(crate) fn reject_self_connect(stream: TcpStream) -> io::Result<TcpStream> {
    if let (Ok(local), Ok(peer)) = (stream.local_addr(), stream.peer_addr())
        && local == peer
    {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!("connection to {peer} connected to itself"),
        ));
    }

    Ok(stream)
}

#[cfg(test)]
mod tests;
