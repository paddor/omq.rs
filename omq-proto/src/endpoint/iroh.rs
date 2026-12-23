use std::fmt;

use crate::{Error, Result, proto::z85};

/// A validated node identity (or bind wildcard) and literal Iroh service.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IrohAddress {
    public_key: Option<[u8; 32]>,
    service: String,
}

impl IrohAddress {
    /// Construct an address. `None` selects the bind-only wildcard.
    ///
    /// # Errors
    /// Rejects invalid Ed25519 keys, services over 248 bytes, or `*` in a service.
    pub fn new(public_key: Option<[u8; 32]>, service: &str) -> Result<Self> {
        if let Some(key) = public_key {
            iroh_base::PublicKey::from_bytes(&key)
                .map_err(|_| Error::InvalidEndpoint("invalid Iroh public key".into()))?;
        }
        let service = if service.is_empty() {
            "default"
        } else {
            service
        };
        if service.len() > 248 || service.contains('*') {
            return Err(Error::InvalidEndpoint("invalid Iroh service".into()));
        }
        Ok(Self {
            public_key,
            service: service.to_owned(),
        })
    }

    /// Remote node, or `None` for a bind wildcard.
    #[must_use]
    pub fn public_key(&self) -> Option<[u8; 32]> {
        self.public_key
    }

    /// Service name, with the implicit default made explicit.
    #[must_use]
    pub fn service(&self) -> &str {
        &self.service
    }

    /// TLS application protocol for this service.
    #[must_use]
    pub fn alpn(&self) -> Vec<u8> {
        let mut alpn = b"zmtp/3/".to_vec();
        alpn.extend_from_slice(self.service.as_bytes());
        alpn
    }

    pub(super) fn parse(rest: &str) -> Result<Self> {
        let wildcard = rest
            .strip_prefix("*/")
            .filter(|service| !service.contains('*'));
        // Z85 itself contains '/', ':' and '*'. Try the fixed-width key first,
        // when a service separator follows it. A bare "*/" + 38 bytes
        // denotes a wildcard service. Display always emits an explicit suffix
        // for concrete keys, including keys beginning with "*/".
        if let Some(key) = rest.get(..40)
            && let Some(suffix) = rest.get(40..)
            && (suffix.starts_with('/') || (suffix.is_empty() && wildcard.is_none()))
            && let Ok(decoded) = z85::decode(key)
            && let Ok(bytes) = <[u8; 32]>::try_from(decoded.as_slice())
            && (wildcard.is_none() || iroh_base::PublicKey::from_bytes(&bytes).is_ok())
        {
            return Self::new(Some(bytes), suffix.strip_prefix('/').unwrap_or(suffix));
        }
        if rest == "*" {
            return Self::new(None, "default");
        }
        if let Some(service) = wildcard {
            return Self::new(None, service);
        }
        Err(Error::InvalidEndpoint(format!(
            "invalid Iroh address: {rest}"
        )))
    }
}

impl fmt::Display for IrohAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.public_key {
            Some(key) => {
                let encoded = z85::encode(&key).map_err(|_| fmt::Error)?;
                write!(f, "{encoded}/{}", self.service)
            }
            None => write!(f, "*/{}", self.service),
        }
    }
}
