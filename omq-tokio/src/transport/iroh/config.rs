use std::time::Duration;

use iroh::{
    RelayMode, SecretKey,
    address_lookup::{DnsAddressLookup, PkarrPublisher, PkarrResolver},
    endpoint::{Builder, QuicTransportConfig, QuicTransportConfigBuilder, VarInt, presets},
};
use omq_proto::{Error, IrohOptions, IrohRelayMode, Result};

pub(super) fn builder(options: &IrohOptions) -> Result<Builder> {
    options.validate_endpoint()?;
    let secret = zeroize::Zeroizing::new(
        options
            .secret_key()
            .ok_or_else(|| Error::Config("Iroh secret key is required".into()))?,
    );
    let relay = match options.relay_mode {
        IrohRelayMode::Disabled => RelayMode::Disabled,
        IrohRelayMode::Default => RelayMode::Default,
        IrohRelayMode::Custom => {
            let urls: Vec<iroh::RelayUrl> = options
                .relay_urls()
                .map(|url| url.parse().map_err(super::network_error))
                .collect::<Result<_>>()?;
            RelayMode::custom(urls)
        }
    };
    let mut builder = iroh::Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&secret))
        .relay_mode(relay)
        // Select the service's receive window after TLS identifies its ALPN.
        // CRYPTO frames do not consume stream credit, so TLS can finish at zero.
        .transport_config(transport_config().receive_window(0_u32.into()).build());
    if options.discovery.dns.resolves() {
        if options.discovery.dns.publishes() {
            builder = builder.address_lookup(PkarrPublisher::n0_dns());
        }
        builder = builder
            .address_lookup(PkarrResolver::n0_dns())
            .address_lookup(DnsAddressLookup::n0_dns());
    }
    if options.discovery.mdns.resolves() {
        builder = builder.address_lookup(
            iroh_mdns_address_lookup::MdnsAddressLookup::builder()
                .advertise(options.discovery.mdns.publishes()),
        );
    }
    if options.discovery.dht.resolves() {
        let key = options
            .discovery
            .dht
            .publishes()
            .then(|| SecretKey::from_bytes(&secret));
        builder = builder.address_lookup(super::dht::DeferredDht::new(key));
    }
    Ok(builder)
}

pub(super) fn transport_config() -> QuicTransportConfigBuilder {
    QuicTransportConfig::builder()
        .max_concurrent_uni_streams(0_u32.into())
        .max_concurrent_bidi_streams(1_u32.into())
        .keep_alive_interval(Duration::from_secs(5))
        .max_idle_timeout(None)
        .receive_window(super::buffers::DEFAULT_RECEIVE_WINDOW.into())
        .stream_receive_window(VarInt::MAX)
}
