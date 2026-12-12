//! TCP transport.
//!
//! Binds `tcp://host:port`, supports IPv4 and IPv6 (bracketed), wildcard (`*`
//! for bind), DNS names, and port 0 (OS-assigned). `TCP_NODELAY` is always on
//! to match libzmq's default; Nagle is not what you want for ZMQ-style
//! message traffic.

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener as TokioTcpListener, TcpStream};

use omq_proto::endpoint::{Endpoint, Host};
use omq_proto::error::{Error, Result};
use omq_proto::options::DEFAULT_BACKLOG;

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
        Self::bind_with_backlog(endpoint, DEFAULT_BACKLOG).await
    }

    async fn connect(endpoint: &Endpoint) -> Result<Self::Stream> {
        let Endpoint::Tcp { host, port } = endpoint else {
            return Err(Error::InvalidEndpoint(format!(
                "TCP transport got non-TCP endpoint: {endpoint}"
            )));
        };

        let stream = connect_any(super::dns::connect_addrs(host, *port).await?).await?;
        stream.set_nodelay(true)?;
        Ok(stream)
    }
}

impl TcpTransport {
    /// Bind with a listen backlog of `backlog` connections.
    pub(crate) async fn bind_with_backlog(
        endpoint: &Endpoint,
        backlog: u32,
    ) -> Result<TcpListener> {
        let Endpoint::Tcp { host, port } = endpoint else {
            return Err(Error::InvalidEndpoint(format!(
                "TCP transport got non-TCP endpoint: {endpoint}"
            )));
        };

        let addr = super::dns::bind_addr(host, *port).await?;
        let listener = reuse_addr_bind(addr, backlog)?;
        let local = listener.local_addr()?;
        let bound = Endpoint::Tcp {
            host: Host::Ip(local.ip()),
            port: local.port(),
        };

        Ok(TcpListener {
            inner: listener,
            endpoint: bound,
        })
    }
}

/// Bound TCP listener.
#[derive(Debug)]
pub struct TcpListener {
    inner: TokioTcpListener,
    endpoint: Endpoint,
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

pub(crate) fn reuse_addr_bind(addr: SocketAddr, backlog: u32) -> Result<TokioTcpListener> {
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
    sock.bind(&addr.into())?;
    sock.listen(super::listen_backlog(backlog))?;

    Ok(TokioTcpListener::from_std(std::net::TcpListener::from(
        sock,
    ))?)
}

/// Dial `addrs` in order and return the first stream that connects. See
/// [`super::dns::first_connected`]: an address that drops SYNs does not
/// hold up the ones after it.
pub(crate) async fn connect_any(addrs: Vec<SocketAddr>) -> Result<TcpStream> {
    super::dns::first_connected(addrs, |addr| async move {
        reject_self_connect(TcpStream::connect(addr).await?)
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
