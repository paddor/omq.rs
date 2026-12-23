use std::{fmt, net::SocketAddr};

use crate::{Error, Result, proto::z85};

/// Local node relay policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IrohRelayMode {
    /// Direct UDP only.
    Disabled,
    /// Iroh's public relay map.
    #[default]
    Default,
    /// The configured private relay URL.
    Custom,
}

/// Ways to look up a peer's addresses. Each one also publishes the addresses
/// of this node. All are on by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IrohDiscovery {
    /// n0's public DNS and Pkarr servers.
    pub dns: bool,
    /// Multicast DNS on the local network.
    pub mdns: bool,
    /// The public Mainline DHT.
    pub dht: bool,
}

impl IrohDiscovery {
    /// No discovery.
    pub const NONE: Self = Self {
        dns: false,
        mdns: false,
        dht: false,
    };

    /// Every discovery service.
    pub const ALL: Self = Self {
        dns: true,
        mdns: true,
        dht: true,
    };
}

impl Default for IrohDiscovery {
    fn default() -> Self {
        Self::ALL
    }
}

/// Per-endpoint Iroh configuration. The secret is never included in debug output.
///
/// The defaults use public infrastructure: n0's relays, and address discovery
/// through n0's DNS, mDNS and the Mainline DHT. Set `discovery` to
/// [`IrohDiscovery::NONE`] and `relay_mode` to [`IrohRelayMode::Disabled`] to
/// use none of it.
///
/// Binding needs a secret key. A socket that only connects can go without one:
/// it generates a temporary key and keeps it until it closes.
#[derive(Clone)]
pub struct IrohOptions {
    /// Inbound admission callback using the verified Iroh node identity.
    /// Runs on the backend blocking pool before ZMTP READY.
    ///
    /// Iroh listeners apply neither the socket mechanism's authenticator nor
    /// [`Options::ip_allowlist`](crate::Options::ip_allowlist). Binding a
    /// socket that has either fails unless this callback is set.
    pub authenticator: Option<crate::Authenticator>,
    secret_key: Option<std::sync::Arc<iroh_base::SecretKey>>,
    /// Discovery services to use. All are on by default.
    pub discovery: IrohDiscovery,
    /// Home relay selection. Uses n0's public relays by default.
    pub relay_mode: IrohRelayMode,
    relay_url: String,
    /// Optional direct peer address, used only for outgoing connections.
    pub connect_addr: Option<SocketAddr>,
    connect_relay: String,
    /// Generate a five-byte routing ID if no explicit identity was configured.
    pub random_routing_id: bool,
    /// Permit a second node with the same key and different network settings.
    pub handover: bool,
}

impl Default for IrohOptions {
    fn default() -> Self {
        Self {
            authenticator: None,
            secret_key: None,
            discovery: IrohDiscovery::ALL,
            relay_mode: IrohRelayMode::Default,
            relay_url: String::new(),
            connect_addr: None,
            connect_relay: String::new(),
            random_routing_id: false,
            handover: false,
        }
    }
}

impl fmt::Debug for IrohOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IrohOptions")
            .field("authenticator", &self.authenticator)
            .field(
                "secret_key",
                &self.secret_key.as_deref().map(|_| "[REDACTED]"),
            )
            .field("discovery", &self.discovery)
            .field("relay_mode", &self.relay_mode)
            .field("relay_url", &self.relay_url)
            .field("connect_addr", &self.connect_addr)
            .field("connect_relay", &self.connect_relay)
            .field("random_routing_id", &self.random_routing_id)
            .field("handover", &self.handover)
            .finish()
    }
}

impl IrohOptions {
    /// Set a binary 32-byte or Z85 40-byte seed (optionally NUL terminated).
    /// An all-zero seed clears the identity.
    ///
    /// # Errors
    /// Rejects malformed encodings without changing the current identity.
    pub fn set_secret_key(&mut self, value: &[u8]) -> Result<()> {
        let mut bytes = zeroize::Zeroizing::new([0_u8; 32]);
        if value.len() == 32 {
            bytes.copy_from_slice(value);
        } else {
            let text = match value {
                [text @ .., 0] if value.len() == 41 => text,
                text if text.len() == 40 => text,
                _ => return Err(invalid("secret key length")),
            };
            let text = std::str::from_utf8(text).map_err(|_| invalid("secret key encoding"))?;
            let decoded = zeroize::Zeroizing::new(
                z85::decode(text).map_err(|_| invalid("secret key encoding"))?,
            );
            if decoded.len() != bytes.len() {
                return Err(invalid("secret key length"));
            }
            bytes.copy_from_slice(&decoded);
        }
        self.secret_key = (*bytes != [0; 32])
            .then(|| std::sync::Arc::new(iroh_base::SecretKey::from_bytes(&bytes)));
        Ok(())
    }

    /// Return the configured seed. Treat the returned bytes as secret material.
    #[must_use]
    pub fn secret_key(&self) -> Option<[u8; 32]> {
        self.secret_key
            .as_deref()
            .map(iroh_base::SecretKey::to_bytes)
    }

    /// Derive the socket's authenticated node identity.
    ///
    /// # Errors
    /// Fails when no nonzero secret key is configured.
    pub fn public_key(&self) -> Result<[u8; 32]> {
        self.secret_key
            .as_ref()
            .map(|key| *key.public().as_bytes())
            .ok_or_else(|| invalid("secret key is required"))
    }

    /// Normalized local relay URL, or empty for none.
    #[must_use]
    pub fn relay_url(&self) -> &str {
        &self.relay_url
    }

    /// Configure a custom relay, preserving an explicitly disabled relay policy.
    /// Clearing the URL restores the default relay policy.
    ///
    /// # Errors
    /// Rejects invalid HTTP(S) URLs without changing the configuration.
    pub fn set_relay_url(&mut self, value: &str) -> Result<()> {
        let normalized = normalize_url(value)?;
        if normalized.is_empty() {
            self.relay_mode = IrohRelayMode::Default;
        } else if self.relay_mode != IrohRelayMode::Disabled {
            self.relay_mode = IrohRelayMode::Custom;
        }
        self.relay_url = normalized;
        Ok(())
    }

    /// Normalized remote relay hint, or empty for none.
    #[must_use]
    pub fn connect_relay(&self) -> &str {
        &self.connect_relay
    }

    /// Set or clear the outgoing peer's relay hint.
    ///
    /// # Errors
    /// Rejects invalid HTTP(S) URLs without changing the hint.
    pub fn set_connect_relay(&mut self, value: &str) -> Result<()> {
        self.connect_relay = normalize_url(value)?;
        Ok(())
    }

    /// Validate an Iroh bind/connect snapshot before starting network work.
    ///
    /// # Errors
    /// Rejects missing keys and incomplete custom relays.
    pub fn validate_endpoint(&self) -> Result<()> {
        self.public_key()?;
        if self.relay_mode == IrohRelayMode::Custom && self.relay_url.is_empty() {
            return Err(invalid("custom relay requires a URL"));
        }
        Ok(())
    }
}

fn normalize_url(value: &str) -> Result<String> {
    if value.is_empty() {
        return Ok(String::new());
    }
    let url: iroh_base::RelayUrl = value.parse().map_err(|_| invalid("relay URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(invalid("relay URL must use HTTP(S) and have a host"));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

fn invalid(reason: &str) -> Error {
    Error::Config(format!("Iroh: {reason}"))
}

#[cfg(test)]
mod tests;
