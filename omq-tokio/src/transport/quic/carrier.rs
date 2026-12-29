//! One concrete type per role for raw QUIC and WebTransport streams.
//!
//! Enum dispatch keeps both profiles on the same data/liveness code without
//! boxing or trait objects. WebTransport streams are Quinn streams behind the
//! session's stream-type prefix, so their costs match the raw profile.

use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::future::BoxFuture;
use omq_proto::peer_text;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Owner of the peer's QUIC connection or WebTransport session.
#[derive(Clone)]
pub(super) enum Carrier {
    Raw(quinn::Connection),
    #[cfg(feature = "webtransport")]
    Web(Box<omq_webtrans_quinn::Session>),
}

impl Carrier {
    pub(super) fn connection(&self) -> &quinn::Connection {
        match self {
            Self::Raw(connection) => connection,
            #[cfg(feature = "webtransport")]
            Self::Web(session) => session,
        }
    }

    pub(super) fn close(&self, code: u32) {
        match self {
            Self::Raw(connection) => connection.close(quinn::VarInt::from_u32(code), b""),
            // A normal close goes out as a session capsule, which the
            // session writes from a spawned task and then waits up to five
            // seconds for the peer to acknowledge.
            #[cfg(feature = "webtransport")]
            Self::Web(session)
                if code == super::code::NO_ERROR
                    && tokio::runtime::Handle::try_current().is_ok() =>
            {
                session.close(code, b"");
            }
            // An error close ends the connection at once, as raw QUIC
            // does: the peer may be the reason, and until the connection
            // closes its streams still carry data. Also without a runtime.
            #[cfg(feature = "webtransport")]
            Self::Web(session) => session.abort(code, b""),
        }
    }

    /// Completes once the connection is closed for any reason.
    pub(super) fn closed(&self) -> BoxFuture<'static, ()> {
        let connection = self.connection().clone();
        Box::pin(async move {
            connection.closed().await;
        })
    }

    /// Completes when the peer opens any further stream. `true` means a
    /// stream arrived; `false` means the connection ended.
    pub(super) async fn unexpected_stream(&self) -> bool {
        match self {
            Self::Raw(connection) => tokio::select! {
                stream = connection.accept_bi() => stream.is_ok(),
                stream = connection.accept_uni() => stream.is_ok(),
            },
            #[cfg(feature = "webtransport")]
            Self::Web(session) => tokio::select! {
                stream = session.accept_bi() => stream.is_ok(),
                stream = session.accept_uni() => stream.is_ok(),
            },
        }
    }
}

pub(super) enum SendHalf {
    Raw(quinn::SendStream),
    #[cfg(feature = "webtransport")]
    Web(omq_webtrans_quinn::SendStream),
}

pub(super) enum RecvHalf {
    Raw(quinn::RecvStream),
    #[cfg(feature = "webtransport")]
    Web(omq_webtrans_quinn::RecvStream),
}

/// Stream outcome after FIN.
pub(super) enum Completion {
    Acknowledged,
    PeerStopped,
    Failed(io::Error),
}

impl SendHalf {
    pub(super) fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self {
            Self::Raw(stream) => {
                AsyncWrite::poll_write(Pin::new(stream), cx, buf).map_err(peer_text::io_error)
            }
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => {
                AsyncWrite::poll_write(Pin::new(stream), cx, buf).map_err(peer_text::io_error)
            }
        }
    }

    /// Hand owned chunks to Quinn without copying them. Quinn empties each
    /// accepted chunk and trims a partly accepted one in place. Its write
    /// future changes nothing unless it resolves, so polling a fresh future
    /// once is cancel-safe.
    pub(super) fn poll_write_chunks(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [Bytes],
    ) -> Poll<io::Result<usize>> {
        match self {
            Self::Raw(stream) => pin!(stream.write_chunks(bufs))
                .poll(cx)
                .map_ok(|written| written.bytes)
                .map_err(|e| peer_text::io_error(e.into())),
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => pin!(stream.write_chunks(bufs))
                .poll(cx)
                .map_ok(|written| written.bytes)
                .map_err(|e| io::Error::other(peer_text::describe(&e))),
        }
    }

    pub(super) fn finish(&mut self) -> io::Result<()> {
        match self {
            Self::Raw(stream) => stream.finish().map_err(io::Error::other),
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => stream.finish().map_err(io::Error::other),
        }
    }

    /// The stream's outcome after FIN. Quinn keeps the wake registration
    /// in its stopped future, so the caller holds this future across polls:
    /// a new one per poll would lose the wake for the acknowledgment.
    pub(super) fn stopped(&self) -> BoxFuture<'static, Completion> {
        match self {
            Self::Raw(stream) => {
                let stopped = stream.stopped();
                Box::pin(async move {
                    match stopped.await {
                        Ok(None) => Completion::Acknowledged,
                        Ok(Some(_)) => Completion::PeerStopped,
                        Err(e) => Completion::Failed(io::Error::other(peer_text::describe(&e))),
                    }
                })
            }
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => {
                let stopped = stream.stopped();
                Box::pin(async move {
                    match stopped.await {
                        Ok(None) => Completion::Acknowledged,
                        Ok(Some(_)) => Completion::PeerStopped,
                        Err(e) => Completion::Failed(io::Error::other(peer_text::describe(&e))),
                    }
                })
            }
        }
    }
}

impl RecvHalf {
    pub(super) fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self {
            Self::Raw(stream) => {
                AsyncRead::poll_read(Pin::new(stream), cx, buf).map_err(peer_text::io_error)
            }
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => {
                AsyncRead::poll_read(Pin::new(stream), cx, buf).map_err(peer_text::io_error)
            }
        }
    }
}

pub(super) enum CtlRead {
    Data(usize),
    Finished,
    Lost,
    Failed,
}

impl SendHalf {
    pub(super) fn raise_priority(&self) {
        match self {
            Self::Raw(stream) => {
                let _ = stream.set_priority(1);
            }
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => {
                let _ = stream.set_priority(1);
            }
        }
    }

    /// Cancel-safe: both stream types admit bytes atomically.
    pub(super) async fn write(&mut self, buf: &[u8]) -> Option<usize> {
        match self {
            Self::Raw(stream) => stream.write(buf).await.ok(),
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => stream.write(buf).await.ok(),
        }
    }
}

impl RecvHalf {
    /// Cancel-safe partial read.
    pub(super) async fn read(&mut self, buf: &mut [u8]) -> CtlRead {
        match self {
            Self::Raw(stream) => match stream.read(buf).await {
                Ok(Some(n)) => CtlRead::Data(n),
                Ok(None) => CtlRead::Finished,
                Err(quinn::ReadError::ConnectionLost(_)) => CtlRead::Lost,
                Err(_) => CtlRead::Failed,
            },
            #[cfg(feature = "webtransport")]
            Self::Web(stream) => match stream.read(buf).await {
                Ok(Some(n)) => CtlRead::Data(n),
                Ok(None) => CtlRead::Finished,
                Err(omq_webtrans_quinn::ReadError::SessionError(_)) => CtlRead::Lost,
                Err(_) => CtlRead::Failed,
            },
        }
    }

    /// Read exactly `buf.len()` bytes during setup.
    pub(super) async fn read_exact(&mut self, buf: &mut [u8]) -> omq_proto::Result<()> {
        let mut filled = 0;
        while filled < buf.len() {
            match self.read(&mut buf[filled..]).await {
                CtlRead::Data(n) => filled += n,
                _ => {
                    return Err(omq_proto::Error::HandshakeFailed(
                        "QUIC stream ended during role preface".into(),
                    ));
                }
            }
        }

        Ok(())
    }
}
