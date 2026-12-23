//! Per-endpoint options: capture at bind or connect, and setup checks.

use omq_proto::{IpAllowlist, Options};
use std::sync::Arc;
use std::time::Duration;

use super::{Endpoint, EndpointOverrides, Error, Result, SocketDriver, SocketType};

/// Time a connection has for carrier setup and the handshake. A carrier
/// that needs a finite deadline gets the default when none is set.
pub(super) fn setup_timeout(endpoint: &Endpoint, options: &Options) -> Option<Duration> {
    options.handshake_timeout.or_else(|| {
        needs_finite_setup(endpoint).then_some(omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT)
    })
}

fn needs_finite_setup(endpoint: &Endpoint) -> bool {
    #[cfg(feature = "quic")]
    if endpoint.is_quic_family() {
        return true;
    }

    #[cfg(feature = "iroh")]
    if matches!(endpoint, Endpoint::Iroh(_)) {
        return true;
    }

    let _ = endpoint;
    false
}

/// Apply what every Iroh endpoint needs. This replaces the mechanism, so
/// checks that depend on the configured one must run before it.
#[cfg(feature = "iroh")]
fn finish_iroh_options(mut options: Options) -> Result<Arc<Options>> {
    options.iroh.validate_endpoint()?;
    options.mechanism = omq_proto::MechanismConfig::Null;
    if options.identity.is_empty() {
        options.identity = if options.iroh.random_routing_id {
            let mut id = [0_u8; 5];
            id[1..].copy_from_slice(&rand::random::<u32>().to_ne_bytes());
            bytes::Bytes::copy_from_slice(&id)
        } else {
            bytes::Bytes::copy_from_slice(&options.iroh.public_key()?)
        };
    }
    Ok(Arc::new(options))
}

impl SocketDriver {
    /// Capture the options of one bind.
    #[cfg_attr(not(feature = "iroh"), expect(clippy::unnecessary_wraps))]
    pub(super) fn capture_bind_options(
        &self,
        endpoint: &Endpoint,
        overrides: EndpointOverrides,
    ) -> Result<Arc<Options>> {
        #[cfg(feature = "iroh")]
        if matches!(endpoint, Endpoint::Iroh(_)) {
            let options = self.capture_iroh_options(overrides);
            options.validate_iroh_bind()?;
            return finish_iroh_options(options);
        }

        let _ = endpoint;
        Ok(self.capture_endpoint_options(overrides))
    }

    /// Capture the options of one connect.
    #[cfg_attr(not(feature = "iroh"), expect(clippy::unnecessary_wraps))]
    pub(super) fn capture_connect_options(
        &mut self,
        endpoint: &Endpoint,
        overrides: EndpointOverrides,
    ) -> Result<Arc<Options>> {
        #[cfg(feature = "iroh")]
        if matches!(endpoint, Endpoint::Iroh(_)) {
            let mut options = self.capture_iroh_options(overrides);
            self.ensure_iroh_dial_key(&mut options.iroh)?;
            return finish_iroh_options(options);
        }

        let _ = endpoint;
        Ok(self.capture_endpoint_options(overrides))
    }

    /// Capture the socket's options, or the Iroh snapshot that replaces them.
    #[cfg(feature = "iroh")]
    fn capture_iroh_options(&self, mut overrides: EndpointOverrides) -> Options {
        let snapshot = overrides.iroh.take();
        let mut options = Arc::unwrap_or_clone(self.capture_endpoint_options(overrides));
        if let Some(snapshot) = snapshot {
            let receive_pool = options.recv_payload_pool.take();
            options = *snapshot;
            options.recv_payload_pool = receive_pool;
        }
        options
    }

    /// Give a connect without a configured key the socket's temporary one.
    /// All connects of the socket share it, so peers see one identity.
    #[cfg(feature = "iroh")]
    fn ensure_iroh_dial_key(&mut self, options: &mut omq_proto::IrohOptions) -> Result<()> {
        if options.public_key().is_ok() {
            return Ok(());
        }

        let key = self
            .iroh_dial_key
            .get_or_insert_with(|| zeroize::Zeroizing::new(rand::random()));
        options.set_secret_key(key.as_slice())
    }

    /// Replace the IP allowlist that later binds capture. Bound IP endpoints
    /// keep the list they captured, so a change while one exists fails.
    pub(super) fn set_ip_allowlist(&mut self, allowlist: Option<IpAllowlist>) -> Result<()> {
        if self.endpoints.has_ip_listener() {
            return Err(Error::Config(
                "IP allowlist cannot change while an IP endpoint is bound".into(),
            ));
        }

        self.options.ip_allowlist = allowlist;
        Ok(())
    }

    pub(super) fn capture_endpoint_options(&self, overrides: EndpointOverrides) -> Arc<Options> {
        let compression = overrides.compression;
        let mut options = self.options.clone();
        options.recv_payload_pool = self.resources.payload_pools.receive();

        if let Some(compression) = compression {
            options.compression_dict = compression.dict;
            options.compression_auto_train = compression.auto_train;
            options.compression_threshold = compression.threshold;
            options.compression_level = compression.level;
            options.compression_level_range = compression.level_range;
            options.compression_dict_capacity = compression.dict_capacity;
        }

        if let Some(dict) = &options.compression_dict
            && dict.len() <= 8192
        {
            options.compression_dict = Some(bytes::Bytes::copy_from_slice(dict));
        }

        Arc::new(options)
    }

    pub(super) fn validate_setup_options(
        &self,
        endpoint: &Endpoint,
        options: &Options,
    ) -> Result<()> {
        options.validate()?;
        if matches!(endpoint, Endpoint::Shm(_)) {
            #[cfg(not(target_os = "linux"))]
            return Err(Error::UnsupportedScheme("shm requires Linux".into()));

            #[cfg(target_os = "linux")]
            {
                if !omq_shm::supports(self.socket_type) {
                    return Err(Error::Config(
                        "shm:// does not support STREAM sockets".into(),
                    ));
                }

                if !matches!(options.mechanism, omq_proto::MechanismConfig::Null) {
                    return Err(Error::Config("shm:// requires the NULL mechanism".into()));
                }
            }
        }

        #[cfg(feature = "dart")]
        if matches!(endpoint, Endpoint::Dart { .. }) {
            return self.validate_dart_options(options);
        }

        // Validate the effective mechanism before DNS or carrier setup. The
        // codec factory repeats this check for standalone sans-I/O callers.
        let compression =
            omq_proto::proto::transform::CompressionKind::for_endpoint_with_mechanism(
                endpoint,
                &options.mechanism,
            )?;

        if compression.is_some() && self.socket_type == SocketType::Stream {
            return Err(Error::Config(
                "OMQ compression is not supported on STREAM sockets".into(),
            ));
        }

        let _ = crate::engine::codec::CodecSetup::for_endpoint(endpoint, options)
            .map_err(|error| Error::Config(format!("invalid codec configuration: {error}")))?;

        #[cfg(feature = "ws")]
        if endpoint.is_ws_family() {
            if let Endpoint::Ws { host, path, .. } | Endpoint::Wss { host, path, .. } =
                &endpoint.without_compression()
            {
                omq_proto::proto::ws_handshake::validate_ws_address(host, path)?;
            }

            if options
                .handshake_timeout
                .and_then(|timeout| std::time::Instant::now().checked_add(timeout))
                .is_none()
            {
                return Err(Error::Protocol(
                    "WS/WSS requires a finite handshake_timeout".into(),
                ));
            }
        }

        #[cfg(not(feature = "ws"))]
        let _ = endpoint;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
