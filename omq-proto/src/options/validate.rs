//! Option validation against ZMTP and transport limits.

use super::{MAX_QUEUE_CAPACITY, Options, ReconnectPolicy};
#[cfg(any(feature = "plain", feature = "curve"))]
use crate::proto::mechanism::MechanismSetup;
use crate::proto::transform::MAX_DICT_BYTES;

const ZSTD_LEVEL_MIN: i32 = -7;

const ZSTD_LEVEL_MAX: i32 = 4;

/// ZMTP PING encodes TTL as tenths of a second in a `u16`.
const MAX_HEARTBEAT_TTL_MS: u128 = 6_553_500;

impl Options {
    /// Validate socket construction before an endpoint transport is selected.
    /// Iroh ignores ZMTP security settings, so sockets with an Iroh identity
    /// defer those settings' validation until an ordinary endpoint is used.
    /// Endpoint setup must still call [`Self::validate`] on its snapshot.
    ///
    /// # Errors
    /// Rejects invalid transport-independent settings, and invalid security
    /// settings when no Iroh identity is configured.
    #[doc(hidden)]
    pub fn validate_socket(&self) -> crate::error::Result<()> {
        #[cfg(feature = "iroh")]
        if self.iroh.public_key().is_ok() {
            let mut options = self.clone();
            options.mechanism = crate::MechanismSetup::Null;
            return options.validate();
        }
        self.validate()
    }

    /// Check that an Iroh bind does not bypass the socket's access rules.
    /// Iroh applies neither the mechanism's authenticator nor the IP
    /// allowlist, so a socket with either needs an Iroh authenticator.
    ///
    /// # Errors
    /// Rejects such a socket when no Iroh authenticator is configured.
    #[cfg(feature = "iroh")]
    #[doc(hidden)]
    pub fn validate_iroh_bind(&self) -> crate::error::Result<()> {
        if self.iroh.authenticator.is_some() {
            return Ok(());
        }

        let rule = if self.mechanism.has_authenticator() {
            "the mechanism's authenticator"
        } else if self.ip_allowlist.is_some() {
            "the IP allowlist"
        } else {
            return Ok(());
        };
        Err(crate::error::Error::Config(format!(
            "iroh:// does not apply {rule}; set an Iroh authenticator to bind"
        )))
    }

    /// Check ZMTP protocol limits that would cause hard-to-debug wire
    /// failures if violated. Called from `Socket::new` in both backends.
    pub fn validate(&self) -> crate::error::Result<()> {
        self.validate_identity()?;
        if let Some(ttl) = self.heartbeat_ttl
            && ttl.as_millis() > MAX_HEARTBEAT_TTL_MS
        {
            return Err(crate::error::Error::Config(format!(
                "heartbeat_ttl {ttl:?} exceeds ZMTP maximum of 6553.5s"
            )));
        }

        if self.max_pending_handshakes == 0 {
            return Err(crate::error::Error::Config(
                "max_pending_handshakes must be greater than zero".into(),
            ));
        }

        if self.max_message_parts == Some(0) {
            return Err(crate::error::Error::Config(
                "max_message_parts must be greater than zero".into(),
            ));
        }
        if !(1..=MAX_QUEUE_CAPACITY).contains(&self.monitor_capacity) {
            return Err(crate::error::Error::Config(format!(
                "monitor_capacity must be in 1..={MAX_QUEUE_CAPACITY}"
            )));
        }

        self.validate_reconnect()?;
        self.validate_peer_limits()?;
        #[cfg(feature = "quic")]
        self.quic.validate()?;
        #[cfg(feature = "dart")]
        self.dart.validate()?;

        #[cfg(feature = "ws")]
        if self.ws.max_ready_peers == 0 {
            return Err(crate::error::Error::Config(
                "ws.max_ready_peers must be greater than zero".into(),
            ));
        }

        self.validate_recv_rate_limits()?;

        // Every dial computes `now + handshake_timeout`; one that overflows
        // the clock would fail each attempt before any I/O.
        if self
            .handshake_timeout
            .is_some_and(|timeout| std::time::Instant::now().checked_add(timeout).is_none())
        {
            return Err(crate::error::Error::Config(
                "handshake_timeout exceeds the clock range".into(),
            ));
        }
        if self.handshake_timeout.is_none() && self.mechanism.has_frame_transform() {
            return Err(crate::error::Error::Config(
                "encrypted mechanisms require handshake_timeout".into(),
            ));
        }

        self.validate_compression()?;
        #[cfg(feature = "plain")]
        self.validate_plain_credentials()?;
        #[cfg(feature = "curve")]
        self.validate_curve()?;

        Ok(())
    }

    fn validate_identity(&self) -> crate::error::Result<()> {
        let id_len = self.identity.len();
        if id_len > 255 {
            return Err(crate::error::Error::Config(format!(
                "identity length {id_len} exceeds ZMTP limit of 255 bytes"
            )));
        }

        Ok(())
    }

    fn validate_compression(&self) -> crate::error::Result<()> {
        if let Some(ref dict) = self.compression_dict
            && (dict.is_empty() || dict.len() > MAX_DICT_BYTES)
        {
            return Err(crate::error::Error::Config(format!(
                "compression dict must be 1..={MAX_DICT_BYTES} bytes, got {}",
                dict.len()
            )));
        }

        if let Some(level) = self.compression_level
            && !(ZSTD_LEVEL_MIN..=ZSTD_LEVEL_MAX).contains(&level)
        {
            return Err(crate::error::Error::Config(format!(
                "zstd compression level must be {ZSTD_LEVEL_MIN}..={ZSTD_LEVEL_MAX}, got {level}",
            )));
        }

        if let Some((min, max)) = self.compression_level_range
            && !(ZSTD_LEVEL_MIN <= min && min <= max && max <= ZSTD_LEVEL_MAX)
        {
            return Err(crate::error::Error::Config(format!(
                "zstd compression level range must be within {ZSTD_LEVEL_MIN}..={ZSTD_LEVEL_MAX} with min <= max, got {min}..={max}",
            )));
        }

        Ok(())
    }

    /// PLAIN sends each credential with a one-byte length (RFC 24).
    #[cfg(feature = "plain")]
    fn validate_plain_credentials(&self) -> crate::error::Result<()> {
        if let MechanismSetup::PlainClient {
            ref username,
            ref password,
        } = self.mechanism
        {
            if username.len() > 255 || !username.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err(crate::error::Error::Config(format!(
                    "PLAIN username must contain at most 255 ASCII VCHAR bytes, got {} bytes",
                    username.len(),
                )));
            }

            if password.len() > 255 || !password.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err(crate::error::Error::Config(format!(
                    "PLAIN password must contain at most 255 ASCII VCHAR bytes, got {} bytes",
                    password.len(),
                )));
            }
        }

        Ok(())
    }

    #[cfg(feature = "curve")]
    fn validate_curve(&self) -> crate::error::Result<()> {
        // CRYPT keys are valid by construction, its CURVE keys may not be.
        #[cfg(feature = "crypt")]
        let fallback = self.mechanism.curve_fallback();
        #[cfg(feature = "crypt")]
        let mechanism = fallback.as_ref().unwrap_or(&self.mechanism);
        #[cfg(not(feature = "crypt"))]
        let mechanism = &self.mechanism;

        if let MechanismSetup::CurveServer { our_keypair, .. }
        | MechanismSetup::CurveClient { our_keypair, .. } = mechanism
            && our_keypair.secret.derive_public() != our_keypair.public
        {
            return Err(crate::error::Error::Config(
                "CURVE public key does not match secret key".into(),
            ));
        }

        if let MechanismSetup::CurveServer { ref options, .. } = self.mechanism
            && options.cookie_lifetime.is_zero()
        {
            return Err(crate::error::Error::Config(
                "CURVE cookie lifetime must be greater than zero".into(),
            ));
        }

        Ok(())
    }

    fn validate_reconnect(&self) -> crate::error::Result<()> {
        let zero_reconnect = match self.reconnect {
            ReconnectPolicy::Disabled => false,
            ReconnectPolicy::Fixed(interval) => interval.is_zero(),
            ReconnectPolicy::Exponential { min, max } => min.is_zero() || max.is_zero(),
        };

        if zero_reconnect {
            // A zero delay redials in a tight loop against a refusing peer.
            return Err(crate::error::Error::Config(
                "reconnect intervals must be greater than zero; use ReconnectPolicy::Disabled \
                 to stop reconnecting"
                    .into(),
            ));
        }

        Ok(())
    }

    fn validate_peer_limits(&self) -> crate::error::Result<()> {
        if self.peer_send_queue_capacity > 1usize << (usize::BITS - 2) {
            return Err(crate::error::Error::Config(
                "peer_send_queue_capacity exceeds the supported ring capacity".into(),
            ));
        }

        for (name, limit) in [
            ("peer_max_senders", self.peer_max_senders),
            ("peer_max_peers", self.peer_max_peers),
        ] {
            if limit == usize::MAX {
                return Err(crate::error::Error::Config(format!(
                    "{name} must leave room for the internal registrar"
                )));
            }
        }

        for (name, limit) in [
            (
                "peer_send_queue_capacity",
                Some(self.peer_send_queue_capacity),
            ),
            ("peer_max_senders", Some(self.peer_max_senders)),
            ("peer_max_peers", Some(self.peer_max_peers)),
            ("peer_recv_max_messages", Some(self.peer_recv_max_messages)),
            ("peer_send_max_bytes", self.peer_send_max_bytes),
            ("peer_recv_max_bytes", self.peer_recv_max_bytes),
        ] {
            if limit == Some(0) {
                return Err(crate::error::Error::Config(format!(
                    "{name} must be greater than zero"
                )));
            }
        }

        Ok(())
    }

    fn validate_recv_rate_limits(&self) -> crate::error::Result<()> {
        for (name, limit) in [
            ("recv_rate_limit", self.recv_rate_limit),
            ("recv_ip_rate_limit", self.recv_ip_rate_limit),
        ] {
            if let Some(limit) = limit
                && (limit.messages_per_second == 0 || limit.burst == 0)
            {
                return Err(crate::error::Error::Config(format!(
                    "{name} rate and burst must be greater than zero"
                )));
            }
        }

        Ok(())
    }
}
