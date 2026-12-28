use super::*;

fn expected_lookup_count(discovery: IrohDiscovery) -> usize {
    // Active DNS adds a publisher and two resolvers; passive DNS adds only the two resolvers.
    let dns = match discovery.dns {
        IrohDiscoveryMode::Off => 0,
        IrohDiscoveryMode::Passive => 2,
        IrohDiscoveryMode::Active => 3,
    };
    dns + usize::from(discovery.mdns.resolves()) + usize::from(discovery.dht.resolves())
}

#[tokio::test]
async fn discovery_settings_install_only_the_selected_lookup_services() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let modes = [
            IrohDiscoveryMode::Off,
            IrohDiscoveryMode::Passive,
            IrohDiscoveryMode::Active,
        ];
        let cases = [
            IrohDiscovery::NONE,
            IrohDiscovery::PASSIVE,
            IrohDiscovery::ALL,
            IrohDiscovery {
                dns: IrohDiscoveryMode::Passive,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                dns: IrohDiscoveryMode::Active,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                mdns: IrohDiscoveryMode::Passive,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                mdns: IrohDiscoveryMode::Active,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                dht: IrohDiscoveryMode::Passive,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                dht: IrohDiscoveryMode::Active,
                ..IrohDiscovery::NONE
            },
            IrohDiscovery {
                dns: modes[2],
                mdns: modes[1],
                dht: modes[0],
            },
        ];
        for (idx, discovery) in cases.into_iter().enumerate() {
            let count = expected_lookup_count(discovery);
            let registry = Registry::default();
            let mut config = options(110 + idx as u8);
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
