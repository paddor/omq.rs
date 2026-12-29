use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{Node, accept::Ready};

/// One ZMTP byte stream over an authenticated QUIC connection.
pub(crate) struct NetworkStream {
    ready: Ready,
    node: Arc<Node>,
    shutdown: Shutdown,
}

enum Shutdown {
    Open,
    Waiting(BoxFuture<'static, io::Result<()>>),
    Done,
}

impl std::fmt::Debug for NetworkStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkStream")
            .field("remote_key", &self.remote_key())
            .finish_non_exhaustive()
    }
}

impl NetworkStream {
    pub(super) fn new(node: Arc<Node>, ready: Ready) -> Self {
        Self {
            ready,
            node,
            shutdown: Shutdown::Open,
        }
    }

    pub(crate) fn remote_key(&self) -> [u8; 32] {
        *self.ready.connection.0.remote_id().as_bytes()
    }

    pub(crate) fn local_key(&self) -> [u8; 32] {
        self.node.public_key
    }
}

impl AsyncRead for NetworkStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        AsyncRead::poll_read(Pin::new(&mut self.ready.recv), cx, buf)
            .map_err(super::sanitize_io_error)
    }
}

impl AsyncWrite for NetworkStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        AsyncWrite::poll_write(Pin::new(&mut self.ready.send), cx, buf)
            .map_err(super::sanitize_io_error)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_flush(Pin::new(&mut self.ready.send), cx).map_err(super::sanitize_io_error)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(self.shutdown, Shutdown::Open) {
            self.ready.send.finish().map_err(io::Error::other)?;
            let stopped = self.ready.send.stopped();
            let connection = self.ready.connection.0.clone();
            self.shutdown = Shutdown::Waiting(Box::pin(async move {
                use iroh::endpoint::{ConnectionError, StoppedError};
                match stopped.await {
                    Ok(None) => {}
                    Err(StoppedError::ConnectionLost(ConnectionError::ApplicationClosed(
                        close,
                    ))) if close.error_code.into_inner() == 0 => return Ok(()),
                    Err(error) => return Err(io::Error::other(super::sanitize_error(&error))),
                    Ok(Some(_)) => {
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "Iroh peer stopped the stream",
                        ));
                    }
                }
                // ACK alone does not prove the peer consumed queued data.
                // The connection driver bounds this wait with its linger deadline.
                connection.closed().await;
                Ok(())
            }));
        }
        let Shutdown::Waiting(shutdown) = &mut self.shutdown else {
            return Poll::Ready(Ok(()));
        };
        let result = std::task::ready!(shutdown.as_mut().poll(cx));
        self.shutdown = Shutdown::Done;
        Poll::Ready(result)
    }
}

/// Same-node sessions use a bounded byte stream and the normal ZMTP driver.
/// Their identity is established by the context-owned service registration.
#[derive(Debug)]
pub(crate) struct LocalStream {
    io: super::buffers::LocalIo,
    node: Arc<Node>,
}

impl AsyncRead for LocalStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for LocalStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[derive(Debug)]
pub(crate) enum IrohStream {
    Network(Box<NetworkStream>),
    Local(LocalStream),
}

impl IrohStream {
    pub(super) fn new(node: Arc<Node>, ready: Ready) -> Self {
        Self::Network(Box::new(NetworkStream::new(node, ready)))
    }
    pub(super) fn local(node: Arc<Node>, io: super::buffers::LocalIo) -> Self {
        Self::Local(LocalStream { io, node })
    }
    pub(crate) fn local_key(&self) -> [u8; 32] {
        match self {
            Self::Network(stream) => stream.local_key(),
            Self::Local(stream) => stream.node.public_key,
        }
    }
    pub(crate) fn remote_key(&self) -> [u8; 32] {
        match self {
            Self::Network(stream) => stream.remote_key(),
            Self::Local(stream) => stream.node.public_key,
        }
    }
}

crate::transport::delegate_async_io!(IrohStream { Network, Local });
