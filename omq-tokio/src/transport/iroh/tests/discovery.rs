use super::*;

#[tokio::test]
async fn discovery_settings_install_only_the_selected_lookup_services() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        for seed in 0..8_u8 {
            let discovery = IrohDiscovery {
                dns: seed & 1 != 0,
                mdns: seed & 2 != 0,
                dht: seed & 4 != 0,
            };
            // DNS adds a publisher and two resolvers.
            let count = usize::from(discovery.dns) * 3
                + usize::from(discovery.mdns)
                + usize::from(discovery.dht);
            let registry = Registry::default();
            let mut config = options(110 + seed);
            config.discovery = discovery;
            let node = registry.acquire(&config).unwrap();
            let endpoint = node.endpoint().await.unwrap();
            let lookups = endpoint.address_lookup().unwrap();
            assert_eq!(lookups.len(), count, "{discovery:?}");
            assert_eq!(lookups.is_empty(), discovery == IrohDiscovery::NONE);
            // Construction must not depend on a response from public discovery
            // infrastructure. Close each fixture before starting the next one.
            lookups.clear();
            node.close().await;
        }
    })
    .await
    .unwrap();
}
