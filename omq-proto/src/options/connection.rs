//! Connection lifecycle: identity, reconnect, heartbeats, handshakes, linger.

use std::time::Duration;

use bytes::Bytes;

use super::Options;

/// Reconnection policy applied after a lost connection on `connect()` sockets.
/// Receiving a fatal handshake ERROR stops automatic retries under every policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReconnectPolicy {
    /// No reconnect; the connection is dropped permanently on failure, or
    /// when another one takes over its peer's identity.
    Disabled,
    /// Retry at a constant interval.
    Fixed(Duration),
    /// Exponential backoff, doubling on each retry.
    Exponential {
        /// Initial retry interval.
        min: Duration,
        /// Maximum retry interval.
        max: Duration,
    },
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        // Constant 100ms matches libzmq's `ZMQ_RECONNECT_IVL` default.
        // Users who want exponential backoff opt in via
        // `Options::reconnect(ReconnectPolicy::Exponential { .. })`.
        Self::Fixed(Duration::from_millis(100))
    }
}

impl Options {
    /// Set close linger to a finite duration.
    ///
    /// `Duration::ZERO` means drop queued outbound messages immediately.
    /// Non-zero values keep endpoints alive so queued sends can drain to
    /// existing or late peers before the deadline. A connected peer that sends
    /// has the same time to read what was written: when the connection goes away,
    /// it can lose the rest.
    #[must_use]
    pub fn linger(mut self, d: Duration) -> Self {
        self.linger = Some(d);
        self
    }

    /// Wait forever for queued outbound messages to drain on close/drop.
    ///
    /// This can wait forever if queued messages have no peer and no peer ever
    /// arrives, or if the application of a connected peer does not receive. Use
    /// finite linger for services that need bounded shutdown.
    ///
    /// Once everything is written, a peer has 10 seconds to read it, or a minute
    /// from the last message it sent over `ws://` and `wss://`. After that, a peer
    /// that still sends can lose what it has not read. Set a finite linger to give
    /// it more time.
    ///
    /// The peer may be another socket that closes with full queues. Two such
    /// sockets give up their input after 10 seconds, and then take each other's
    /// output.
    ///
    /// With heartbeats, a peer that takes no output and sends nothing for the
    /// heartbeat timeout, but at least 10 seconds, counts as dead. It loses what
    /// it has not read.
    #[must_use]
    pub fn linger_forever(mut self) -> Self {
        self.linger = None;
        self
    }

    #[must_use]
    /// Set the ZMTP identity advertised during handshake.
    pub fn identity(mut self, id: impl Into<Bytes>) -> Self {
        self.identity = id.into();
        self
    }

    #[must_use]
    /// Set reconnect behavior for connect-side peers.
    pub fn reconnect(mut self, policy: ReconnectPolicy) -> Self {
        self.reconnect = policy;
        self
    }

    #[must_use]
    /// Stop reconnecting when the remote side refuses the connection.
    pub fn reconnect_stop_conn_refused(mut self, stop: bool) -> Self {
        self.reconnect_stop_conn_refused = stop;
        self
    }

    /// Stop reconnecting if transport or ZMTP setup fails before READY.
    #[must_use]
    pub fn reconnect_stop_handshake_failed(mut self, stop: bool) -> Self {
        self.reconnect_stop_handshake_failed = stop;
        self
    }

    /// Keep reconnecting when a peer refuses the handshake with an ERROR,
    /// `delay` after each refusal. For peers that change their mind, such as
    /// a CURVE server whose authenticator learns of keys while it runs. A
    /// refusal still counts as a failure that `reconnect_stop_handshake_failed`
    /// stops at. No effect with [`ReconnectPolicy::Disabled`].
    #[must_use]
    pub fn reconnect_after_refusal(mut self, delay: Duration) -> Self {
        self.reconnect_after_refusal = Some(delay);
        self
    }

    #[must_use]
    /// Set interval between heartbeat PING commands.
    pub fn heartbeat_interval(mut self, d: Duration) -> Self {
        self.heartbeat_interval = Some(d);
        self
    }

    #[must_use]
    /// Set heartbeat TTL advertised to peers.
    pub fn heartbeat_ttl(mut self, d: Duration) -> Self {
        self.heartbeat_ttl = Some(d);
        self
    }

    #[must_use]
    /// Set max time to wait for peer heartbeat traffic before disconnecting.
    pub fn heartbeat_timeout(mut self, d: Duration) -> Self {
        self.heartbeat_timeout = Some(d);
        self
    }

    /// Set max time allowed to complete the ZMTP handshake.
    ///
    /// For encrypted mechanisms this also controls how long a stalled peer can
    /// occupy one `max_pending_handshakes` slot.
    #[must_use]
    pub fn handshake_timeout(mut self, d: Duration) -> Self {
        self.handshake_timeout = Some(d);
        self
    }

    /// Set max simultaneous inbound byte-stream handshakes.
    ///
    /// This caps pre-auth TCP/IPC resource use. If full, new accepted peers
    /// are rejected before a peer driver is spawned and monitors receive
    /// `HandshakeFailed`.
    #[must_use]
    pub fn max_pending_handshakes(mut self, n: usize) -> Self {
        self.max_pending_handshakes = n;
        self
    }
}
