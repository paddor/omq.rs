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

/// Transports that connect without the ZMTP mechanism, whatever it is.
/// The others apply it or refuse one they cannot.
#[cfg(feature = "curve")]
fn ignores_mechanism(endpoint: &Endpoint) -> bool {
    #[cfg(feature = "iroh")]
    if matches!(endpoint, Endpoint::Iroh(_)) {
        return true;
    }

    matches!(endpoint, Endpoint::Udp { .. })
}

/// Set the limits that a socket type has by default.
pub(crate) fn apply_type_defaults(socket_type: SocketType, options: &mut Options) {
    if socket_type == SocketType::Peer {
        options
            .max_message_size
            .get_or_insert(omq_proto::options::DEFAULT_PEER_MAX_BYTES);
    }
}

/// Transports whose connections share UDP sockets, so one endpoint cannot
/// choose the network interface.
fn shares_socket(endpoint: &Endpoint) -> bool {
    match endpoint {
        #[cfg(feature = "quic")]
        Endpoint::Quic { .. } => true,
        #[cfg(feature = "iroh")]
        Endpoint::Iroh(_) => true,
        #[cfg(feature = "dart")]
        Endpoint::Dart { .. } => true,
        _ => false,
    }
}

/// The options for a transport without ZMTP greetings, which CRYPT needs
/// to agree on a mechanism. It uses the CURVE keys, if there are any.
#[cfg(all(feature = "crypt", feature = "ws"))]
fn without_greetings(mut options: Arc<Options>) -> Result<Arc<Options>> {
    use omq_proto::MechanismSetup;

    if let MechanismSetup::CryptServer { .. } | MechanismSetup::CryptClient { .. } =
        &options.mechanism
    {
        let curve = options.mechanism.curve_fallback().ok_or_else(|| {
            Error::Config("CRYPT over WebSocket requires CURVE fallback keys".into())
        })?;
        Arc::make_mut(&mut options).mechanism = curve;
    }

    Ok(options)
}

impl SocketDriver {
    /// Capture the options of one bind.
    pub(super) fn capture_bind_options(
        &self,
        endpoint: &Endpoint,
        overrides: EndpointOverrides,
    ) -> Result<Arc<Options>> {
        // Before the capture, which replaces the mechanism with NULL.
        #[cfg(feature = "iroh")]
        if matches!(endpoint, Endpoint::Iroh(_)) {
            overrides
                .iroh
                .as_deref()
                .unwrap_or(&self.options)
                .validate_iroh_bind()?;
        }

        self.capture_transport_options(endpoint, overrides)
    }

    /// Capture the options of one connect.
    pub(super) fn capture_connect_options(
        &self,
        endpoint: &Endpoint,
        #[cfg_attr(not(feature = "curve"), expect(unused_mut))] mut overrides: EndpointOverrides,
    ) -> Result<Arc<Options>> {
        #[cfg(feature = "curve")]
        if let Some(server_public) = overrides.curve_server_key.take() {
            let mechanism = self.curve_connect_mechanism(endpoint, *server_public)?;
            let mut options = self.capture_transport_options(endpoint, overrides)?;
            Arc::make_mut(&mut options).mechanism = mechanism;
            return Ok(options);
        }

        self.capture_transport_options(endpoint, overrides)
    }

    /// The mechanism of one connect to the CURVE server `server_public`,
    /// with the socket's own keypair. A socket without CURVE has none.
    #[cfg(feature = "curve")]
    fn curve_connect_mechanism(
        &self,
        endpoint: &Endpoint,
        server_public: omq_proto::CurvePublicKey,
    ) -> Result<omq_proto::MechanismSetup> {
        use omq_proto::MechanismSetup;

        let (MechanismSetup::CurveServer { our_keypair, .. }
        | MechanismSetup::CurveClient { our_keypair, .. }) = &self.options.mechanism
        else {
            return Err(Error::Config(
                "a CURVE server key requires a socket with a CURVE mechanism".into(),
            ));
        };

        if self.socket_type == SocketType::Stream || ignores_mechanism(endpoint) {
            return Err(Error::Config(format!(
                "a CURVE server key does not apply to {endpoint} on a {:?} socket",
                self.socket_type
            )));
        }

        Ok(MechanismSetup::CurveClient {
            our_keypair: our_keypair.clone(),
            server_public,
        })
    }

    #[cfg_attr(
        not(any(feature = "iroh", all(feature = "crypt", feature = "ws"))),
        expect(clippy::unnecessary_wraps)
    )]
    fn capture_transport_options(
        &self,
        endpoint: &Endpoint,
        #[cfg_attr(not(feature = "iroh"), expect(unused_mut))] mut overrides: EndpointOverrides,
    ) -> Result<Arc<Options>> {
        #[cfg(feature = "iroh")]
        let iroh = overrides.iroh.take();
        let options = self.capture_endpoint_options(overrides);
        #[cfg(feature = "iroh")]
        if matches!(endpoint, Endpoint::Iroh(_)) {
            let mut options = options.as_ref().clone();
            if let Some(snapshot) = iroh {
                let receive_pool = options.recv_payload_pool.take();
                options = *snapshot;
                options.recv_payload_pool = receive_pool;
            }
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
            return Ok(Arc::new(options));
        }
        #[cfg(all(feature = "crypt", feature = "ws"))]
        if endpoint.is_ws_family() {
            return without_greetings(options);
        }

        let _ = endpoint;
        Ok(options)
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

    /// `options` of one endpoint, with the socket's own where all endpoints
    /// share the queues and routes that these shape.
    fn with_shared_options(&self, mut options: Options) -> Options {
        apply_type_defaults(self.socket_type, &mut options);
        Options {
            conflate: self.options.conflate,
            on_mute: self.options.on_mute,
            workload_profile: self.options.workload_profile,
            ..options
        }
    }

    pub(super) fn capture_endpoint_options(&self, overrides: EndpointOverrides) -> Arc<Options> {
        let compression = overrides.compression;
        let mut options = match overrides.options {
            Some(options) => self.with_shared_options(*options),
            None => self.options.clone(),
        };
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
        if options.bind_device.is_some() && shares_socket(endpoint) {
            return Err(Error::Config(format!(
                "{} cannot use one network interface",
                endpoint.scheme()
            )));
        }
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
