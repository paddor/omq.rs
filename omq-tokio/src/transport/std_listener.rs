//! Listening sockets that the application opened itself.

use omq_proto::endpoint::Endpoint;
#[cfg(unix)]
use omq_proto::endpoint::IpcPath;
#[cfg(unix)]
use omq_proto::error::Error;
use omq_proto::error::Result;
use omq_proto::options::Options;

/// A listening socket for [`Socket::bind_listener`](crate::Socket::bind_listener):
/// a [`std::net::TcpListener`], or on Unix a `std::os::unix::net::UnixListener`.
#[derive(Debug)]
pub struct StdListener(Inner);

#[derive(Debug)]
enum Inner {
    Tcp(std::net::TcpListener),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixListener),
}

/// The transport that accepts on a [`StdListener`].
#[derive(Debug)]
pub(crate) enum Adopted {
    Tcp(super::tcp::TcpListener),
    #[cfg(unix)]
    Ipc(super::ipc::IpcListener),
}

impl From<std::net::TcpListener> for StdListener {
    fn from(listener: std::net::TcpListener) -> Self {
        Self(Inner::Tcp(listener))
    }
}

#[cfg(unix)]
impl From<std::os::unix::net::UnixListener> for StdListener {
    fn from(listener: std::os::unix::net::UnixListener) -> Self {
        Self(Inner::Unix(listener))
    }
}

impl StdListener {
    /// The endpoint that peers connect to.
    pub(crate) fn endpoint(&self) -> Result<Endpoint> {
        match &self.0 {
            Inner::Tcp(listener) => Ok(super::tcp::endpoint_of(listener.local_addr()?)),
            #[cfg(unix)]
            Inner::Unix(listener) => ipc_path(&listener.local_addr()?).map(Endpoint::Ipc),
        }
    }

    /// Accept on this socket from now on. Registers it with the current
    /// runtime.
    pub(crate) fn adopt(self, endpoint: Endpoint, options: &Options) -> Result<Adopted> {
        match self.0 {
            Inner::Tcp(listener) => {
                super::tcp::TcpListener::adopt(listener, endpoint, options).map(Adopted::Tcp)
            }
            #[cfg(unix)]
            Inner::Unix(listener) => {
                super::ipc::IpcListener::adopt(listener, endpoint).map(Adopted::Ipc)
            }
        }
    }
}

#[cfg(unix)]
fn ipc_path(address: &std::os::unix::net::SocketAddr) -> Result<IpcPath> {
    if let Some(path) = address.as_pathname() {
        return Ok(IpcPath::Filesystem(path.to_path_buf()));
    }

    #[cfg(target_os = "linux")]
    if let Some(name) = std::os::linux::net::SocketAddrExt::as_abstract_name(address)
        && let Ok(name) = std::str::from_utf8(name)
    {
        return Ok(IpcPath::Abstract(name.to_owned()));
    }

    Err(Error::InvalidEndpoint(format!(
        "no ipc:// endpoint for a listener at {address:?}"
    )))
}
