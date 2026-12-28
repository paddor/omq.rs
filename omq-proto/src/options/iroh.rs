use std::{collections::BTreeSet, fmt, net::SocketAddr};

use crate::{Error, Result, proto::z85};

/// Local node relay policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IrohRelayMode {
    /// Direct UDP only.
    Disabled,
    /// Iroh's public relay map.
    #[default]
    Default,
    /// The configured private relay URL or comma-separated list of URLs.
    Custom,
}

/// How an Iroh discovery service participates in address lookup.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IrohDiscoveryMode {
    /// Neither resolve nor publish through this service.
    #[default]
    Off,
    /// Resolve peer addresses without publishing this node's own addresses.
    Passive,
    /// Resolve peer addresses and publish this node's own addresses.
    Active,
}

impl IrohDiscoveryMode {
    /// Returns `true` when this service resolves peer addresses.
    #[must_use]
    pub const fn resolves(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// Returns `true` when this service publishes this node's addresses.
    #[must_use]
    pub const fn publishes(self) -> bool {
        matches!(self, Self::Active)
    }
}

/// Ways to look up and publish peer addresses. All are active by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IrohDiscovery {
    /// n0's public DNS and Pkarr servers.
    pub dns: IrohDiscoveryMode,
    /// Multicast DNS on the local network.
    pub mdns: IrohDiscoveryMode,
    /// The public Mainline DHT.
    pub dht: IrohDiscoveryMode,
}

impl IrohDiscovery {
    /// No discovery.
    pub const NONE: Self = Self {
        dns: IrohDiscoveryMode::Off,
        mdns: IrohDiscoveryMode::Off,
        dht: IrohDiscoveryMode::Off,
    };

    /// Resolve peers through every discovery service without publishing this node.
    pub const PASSIVE: Self = Self {
        dns: IrohDiscoveryMode::Passive,
        mdns: IrohDiscoveryMode::Passive,
        dht: IrohDiscoveryMode::Passive,
    };

    /// Every discovery service active (resolving and publishing).
    pub const ALL: Self = Self {
        dns: IrohDiscoveryMode::Active,
        mdns: IrohDiscoveryMode::Active,
        dht: IrohDiscoveryMode::Active,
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
/// Binding and connecting both need a secret key.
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

    /// Normalized local relay URL or comma-separated list, or empty for none.
    #[must_use]
    pub fn relay_url(&self) -> &str {
        &self.relay_url
    }

    /// Iterator over configured local relay URLs.
    pub fn relay_urls(&self) -> impl Iterator<Item = &str> {
        split_normalized(&self.relay_url)
    }

    /// Configure a custom relay URL or comma-separated list of relay URLs,
    /// preserving an explicitly disabled relay policy. Clearing the URL
    /// restores the default relay policy. Individual URLs cannot contain
    /// literal commas.
    ///
    /// # Errors
    /// Rejects invalid HTTP(S) URLs without changing the configuration.
    pub fn set_relay_url(&mut self, value: &str) -> Result<()> {
        let normalized = normalize_urls(value)?;
        if normalized.is_empty() {
            self.relay_mode = IrohRelayMode::Default;
        } else if self.relay_mode != IrohRelayMode::Disabled {
            self.relay_mode = IrohRelayMode::Custom;
        }
        self.relay_url = normalized;
        Ok(())
    }

    /// Normalized remote relay hint or comma-separated list, or empty for none.
    #[must_use]
    pub fn connect_relay(&self) -> &str {
        &self.connect_relay
    }

    /// Iterator over configured outgoing peer relay hints.
    pub fn connect_relays(&self) -> impl Iterator<Item = &str> {
        split_normalized(&self.connect_relay)
    }

    /// Set or clear the outgoing peer's relay hint or comma-separated list of
    /// hints. Individual URLs cannot contain literal commas.
    ///
    /// # Errors
    /// Rejects invalid HTTP(S) URLs without changing the hint.
    pub fn set_connect_relay(&mut self, value: &str) -> Result<()> {
        self.connect_relay = normalize_urls(value)?;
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

fn split_normalized(value: &str) -> impl Iterator<Item = &str> {
    value.split(',').filter(|entry| !entry.is_empty())
}

fn normalize_single_url(value: &str) -> Result<iroh_base::RelayUrl> {
    if value.is_empty() || !value.contains("://") || value.chars().any(char::is_whitespace) {
        return Err(invalid("relay URL"));
    }
    let url: iroh_base::RelayUrl = value.parse().map_err(|_| invalid("relay URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(invalid("relay URL must use HTTP(S) and have a host"));
    }
    url.as_str()
        .trim_end_matches('/')
        .parse()
        .map_err(|_| invalid("relay URL"))
}

fn normalize_urls(value: &str) -> Result<String> {
    if value.is_empty() {
        return Ok(String::new());
    }
    let mut urls = BTreeSet::new();
    for entry in value.split(',') {
        urls.insert(normalize_single_url(entry.trim())?);
    }
    Ok(urls
        .iter()
        .map(|url| url.as_str().trim_end_matches('/'))
        .collect::<Vec<_>>()
        .join(","))
}

fn invalid(reason: &str) -> Error {
    Error::Config(format!("Iroh: {reason}"))
}

#[cfg(test)]
mod tests;
