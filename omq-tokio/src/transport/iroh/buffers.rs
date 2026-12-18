use iroh::endpoint::{ConnectOptions, Connection, VarInt};
use tokio::io::{DuplexStream, Join};

pub(super) type LocalIo = Join<DuplexStream, DuplexStream>;

// Match noq's default single-stream receive allowance, while bounding total
// connection credit so a service-specific limit can take effect immediately.
pub(super) const DEFAULT_RECEIVE_WINDOW: u32 = 1_250_000;

/// Receive limits and local-pipe capacity for a session.
/// Network sends retain Iroh's endpoint default until its public API supports
/// changing the send window on accepted connections.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Buffers {
    send: Option<usize>,
    recv: Option<usize>,
}

impl From<&omq_proto::Options> for Buffers {
    fn from(options: &omq_proto::Options) -> Self {
        Self {
            send: options.send_buffer_size.filter(|size| *size > 0),
            recv: options.recv_buffer_size.filter(|size| *size > 0),
        }
    }
}

impl Buffers {
    pub(super) fn connect_options(self) -> ConnectOptions {
        let mut config = super::config::transport_config();
        if let Some(size) = self.recv {
            let window = VarInt::from_u64(size as u64).unwrap_or(VarInt::MAX);
            config = config.receive_window(window).stream_receive_window(window);
        }
        ConnectOptions::new().with_transport_config(config.build())
    }

    pub(super) fn apply(self, connection: &Connection) {
        let size = self
            .recv
            .map_or(u64::from(DEFAULT_RECEIVE_WINDOW), |size| size as u64);
        // Accepted connections start with zero stream credit until ALPN routing.
        connection.set_receive_window(VarInt::from_u64(size).unwrap_or(VarInt::MAX));
    }

    pub(super) fn local_pair(self, server: Self) -> (LocalIo, LocalIo) {
        let client_to_server = capacity(self.send, server.recv);
        let server_to_client = capacity(server.send, self.recv);
        // Each retained endpoint owns its opposite peer's closure signal.
        // Generic split halves would keep the pipe alive when its writer drops.
        let (client_write, server_read) = tokio::io::duplex(client_to_server);
        let (server_write, client_read) = tokio::io::duplex(server_to_client);
        (
            tokio::io::join(client_read, client_write),
            tokio::io::join(server_read, server_write),
        )
    }
}

fn capacity(send: Option<usize>, recv: Option<usize>) -> usize {
    send.unwrap_or(64 * 1024).min(recv.unwrap_or(64 * 1024))
}

#[cfg(test)]
mod tests;
