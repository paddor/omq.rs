use super::*;

#[tokio::test]
async fn discovery_bitmasks_install_only_the_selected_lookup_services() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        for (flags, count) in [
            (0, 0),
            (1, 3),
            (2, 1),
            (3, 4),
            (4, 1),
            (5, 4),
            (6, 2),
            (7, 5),
        ] {
            let registry = Registry::default();
            let mut config = options(110 + flags);
            config.discovery = flags;
            let node = registry.acquire(&config).unwrap();
            let endpoint = node.endpoint().await.unwrap();
            let lookups = endpoint.address_lookup().unwrap();
            assert_eq!(lookups.len(), count, "discovery flags {flags}");
            assert_eq!(lookups.is_empty(), flags == 0);
            // Construction must not depend on a response from public discovery
            // infrastructure. Close each fixture before starting the next one.
            lookups.clear();
            node.close().await;
        }
    })
    .await
    .unwrap();
}
