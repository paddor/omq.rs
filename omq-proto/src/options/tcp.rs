//! TCP and OS socket settings applied after connect or accept.

use super::Options;
use crate::socket_ref::SocketRef;
use std::time::Duration;

/// TCP keepalive policy. `Default` leaves the OS defaults alone (matches
/// libzmq's `ZMQ_TCP_KEEPALIVE = -1`); `Disabled` clears `SO_KEEPALIVE`;
/// `Enabled` sets `SO_KEEPALIVE` and the timing knobs that are `Some`. A
/// `None` knob keeps the OS default, as an unset libzmq knob does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeepAlive {
    /// OS defaults; nothing applied to the socket.
    #[default]
    Default,
    /// Explicitly disable `SO_KEEPALIVE`.
    Disabled,
    /// Enable `SO_KEEPALIVE` and set the given timing knobs.
    Enabled {
        /// Idle time before the first probe is sent (`TCP_KEEPIDLE`).
        idle: Option<Duration>,
        /// Interval between probes (`TCP_KEEPINTVL`).
        intvl: Option<Duration>,
        /// Failed probes before declaring the connection dead (`TCP_KEEPCNT`).
        cnt: Option<u32>,
    },
}

impl Options {
    #[must_use]
    /// Set TCP keepalive behavior.
    pub fn tcp_keepalive(mut self, k: KeepAlive) -> Self {
        self.tcp_keepalive = k;
        self
    }

    #[must_use]
    /// Set `TCP_USER_TIMEOUT` for TCP streams. See the
    /// [`tcp_user_timeout`](Self::tcp_user_timeout) field for the trade-off.
    pub fn tcp_user_timeout(mut self, timeout: Duration) -> Self {
        self.tcp_user_timeout = Some(timeout);
        self
    }

    #[must_use]
    /// Set OS receive buffer size for TCP/IPC streams and QUIC UDP sockets.
    pub fn recv_buffer_size(mut self, bytes: usize) -> Self {
        self.recv_buffer_size = Some(bytes);
        self
    }

    #[must_use]
    /// Set OS send buffer size for TCP/IPC streams and QUIC UDP sockets.
    pub fn send_buffer_size(mut self, bytes: usize) -> Self {
        self.send_buffer_size = Some(bytes);
        self
    }

    #[must_use]
    /// Set the listen backlog of TCP, WebSocket and IPC listeners.
    pub fn backlog(mut self, connections: u32) -> Self {
        self.backlog = connections;
        self
    }

    /// Apply `SO_RCVBUF` and `SO_SNDBUF` to a connected socket.
    pub fn apply_socket_buffers<S: SocketRef>(&self, sock: &S) -> std::io::Result<()> {
        let sref = sock.as_socket_ref();
        if let Some(n) = self.recv_buffer_size {
            sref.set_recv_buffer_size(n)?;
        }

        if let Some(n) = self.send_buffer_size {
            sref.set_send_buffer_size(n)?;
        }

        Ok(())
    }

    /// Bind a socket to the network interface `bind_device`, if there is one.
    /// To be called before `bind` or `connect`.
    #[doc(hidden)]
    pub fn apply_bind_device<S: SocketRef>(&self, sock: &S) -> std::io::Result<()> {
        let Some(device) = &self.bind_device else {
            return Ok(());
        };

        #[cfg(any(target_os = "linux", target_os = "android"))]
        return sock.as_socket_ref().bind_device(Some(device));

        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        {
            let _ = (sock, device);
            Err(std::io::ErrorKind::Unsupported.into())
        }
    }

    /// Apply [`Self::tcp_user_timeout`] to a connected TCP socket. No-op
    /// where the OS has no `TCP_USER_TIMEOUT`.
    pub fn apply_tcp_user_timeout<S: SocketRef>(&self, sock: &S) -> std::io::Result<()> {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(timeout) = self.tcp_user_timeout {
            sock.as_socket_ref().set_tcp_user_timeout(Some(timeout))?;
        }

        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let _ = sock;
        Ok(())
    }
}

impl KeepAlive {
    /// Apply this keepalive policy to a connected TCP socket after
    /// `connect`/`accept` so the option is in effect for the
    /// connection's lifetime.
    pub fn apply<S: SocketRef>(&self, sock: &S) -> std::io::Result<()> {
        let sref = sock.as_socket_ref();
        match self {
            KeepAlive::Default => Ok(()),
            KeepAlive::Disabled => sref.set_keepalive(false),
            KeepAlive::Enabled { idle, intvl, cnt } => {
                let mut ka = socket2::TcpKeepalive::new();
                if let Some(idle) = idle {
                    ka = ka.with_time(*idle);
                }

                if let Some(intvl) = intvl {
                    ka = ka.with_interval(*intvl);
                }

                if let Some(cnt) = cnt {
                    ka = ka.with_retries(*cnt);
                }

                sref.set_tcp_keepalive(&ka)
            }
        }
    }
}
