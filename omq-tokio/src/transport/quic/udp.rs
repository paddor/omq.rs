//! Quinn endpoint plus a handle on its UDP socket for kernel buffer sizes.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use omq_proto::{Error, Result};
use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, UdpPoller};
use tokio_util::sync::{CancellationToken, DropGuard};

/// One UDP socket and the Quinn endpoint driving it. Every QUIC connection
/// of the endpoint shares the socket and its kernel buffers.
pub(crate) struct UdpEndpoint {
    quinn: quinn::Endpoint,
    socket: Arc<Socket>,
    closed: CancellationToken,
}

impl UdpEndpoint {
    /// Wrap `socket` in a Quinn endpoint. Must run on the IO runtime that
    /// drives the endpoint.
    pub(super) fn new(
        socket: std::net::UdpSocket,
        config: quinn::EndpointConfig,
        server: Option<quinn::ServerConfig>,
    ) -> Result<Self> {
        let runtime = quinn::default_runtime()
            .ok_or_else(|| Error::Io(io::Error::other("no async runtime for QUIC")))?;
        let handle = socket.try_clone().map_err(Error::Io)?;
        let closed = CancellationToken::new();
        let socket = Arc::new(Socket {
            quinn: runtime.wrap_udp_socket(socket).map_err(Error::Io)?,
            handle,
            buffers: Mutex::new((0, 0)),
            _closed: closed.clone().drop_guard(),
        });
        let quinn =
            quinn::Endpoint::new_with_abstract_socket(config, server, socket.clone(), runtime)
                .map_err(Error::Io)?;

        Ok(Self {
            quinn,
            socket,
            closed,
        })
    }

    /// Canceled once the UDP socket is closed. Quinn's tasks still hold it
    /// for a moment after the endpoint is dropped.
    pub(super) fn closed(&self) -> CancellationToken {
        self.closed.clone()
    }

    /// Raise the socket's kernel buffers to the requested sizes. A size at
    /// or below an earlier request is ignored, so peers sharing the socket
    /// get the largest size any of them asked for. Best effort, as for TCP:
    /// Linux caps sizes at `net.core.rmem_max` / `net.core.wmem_max`, and
    /// BSD-derived systems reject sizes above `kern.ipc.maxsockbuf`, keeping
    /// the previous size.
    pub(super) fn raise_buffers(&self, recv: Option<usize>, send: Option<usize>) {
        let mut buffers = self.socket.buffers.lock().expect("UDP buffer sizes");
        let socket = socket2::SockRef::from(&self.socket.handle);

        if let Some(n) = recv
            && n > buffers.0
        {
            buffers.0 = n;
            let _ = socket.set_recv_buffer_size(n);
        }

        if let Some(n) = send
            && n > buffers.1
        {
            buffers.1 = n;
            let _ = socket.set_send_buffer_size(n);
        }
    }

    /// Kernel `SO_RCVBUF` and `SO_SNDBUF` as the socket reports them.
    #[cfg(test)]
    pub(super) fn buffer_sizes(&self) -> (usize, usize) {
        let socket = socket2::SockRef::from(&self.socket.handle);
        (
            socket.recv_buffer_size().unwrap(),
            socket.send_buffer_size().unwrap(),
        )
    }
}

impl std::ops::Deref for UdpEndpoint {
    type Target = quinn::Endpoint;

    fn deref(&self) -> &quinn::Endpoint {
        &self.quinn
    }
}

impl std::fmt::Debug for UdpEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UdpEndpoint")
            .field("local_addr", &self.quinn.local_addr().ok())
            .finish_non_exhaustive()
    }
}

/// The socket that Quinn uses. It reports its end, which Quinn does not.
#[derive(Debug)]
struct Socket {
    quinn: Arc<dyn AsyncUdpSocket>,
    /// Duplicate handle on the same socket. Quinn does not expose its own,
    /// and options set through either handle apply to both.
    handle: std::net::UdpSocket,
    /// Largest `SO_RCVBUF` and `SO_SNDBUF` requested so far.
    buffers: Mutex<(usize, usize)>,
    /// The last field, so both handles are closed when it is dropped.
    _closed: DropGuard,
}

impl AsyncUdpSocket for Socket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Poller {
            quinn: self.quinn.clone().create_io_poller(),
            _socket: self,
        })
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        self.quinn.try_send(transmit)
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [io::IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        self.quinn.poll_recv(cx, bufs, meta)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.quinn.local_addr()
    }

    fn max_transmit_segments(&self) -> usize {
        self.quinn.max_transmit_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.quinn.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.quinn.may_fragment()
    }
}

#[derive(Debug)]
struct Poller {
    quinn: Pin<Box<dyn UdpPoller>>,
    /// Released after Quinn's poller, which holds the socket too.
    _socket: Arc<Socket>,
}

impl UdpPoller for Poller {
    fn poll_writable(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.quinn.as_mut().poll_writable(cx)
    }
}
