use super::codes::DEFAULT_HANDSHAKE_IVL_MS;
use super::*;

#[cfg(feature = "quic")]
#[test]
fn quic_overlay_debug_redacts_private_key() {
    let overlay = QuicOverlay {
        key_pem: Some(b"private-key-sentinel".to_vec()),
        ..Default::default()
    };
    let debug = format!("{overlay:?}");
    assert!(debug.contains("key_pem: Some(\"<redacted>\")"));
    assert!(!debug.contains("private-key-sentinel"));
}

#[test]
fn overlay_debug_redacts_mechanism_secrets() {
    let cases = [
        MechanismOverlay::PlainServerCredentials {
            credentials: vec![("alice".into(), "password-sentinel".into())],
        },
        MechanismOverlay::PlainClient {
            username: "alice".into(),
            password: "password-sentinel".into(),
        },
        MechanismOverlay::CurveServer {
            secret_key: [0xAA; 32],
        },
    ];

    for mechanism in cases {
        let debug = format!(
            "{:?}",
            SocketOverlay {
                mechanism,
                ..Default::default()
            }
        );
        assert!(!debug.contains("password-sentinel"));
        assert!(!debug.contains("[170, 170"));
    }
}

#[test]
fn overlay_debug_redacts_wss_private_key() {
    let overlay = SocketOverlay {
        wss: WssOverlay {
            key_pem: Some(SecretBytes(b"private-key-sentinel".to_vec())),
            ..Default::default()
        },
        ..Default::default()
    };
    let debug = format!("{overlay:?}");
    assert!(debug.contains("key_pem: Some(<redacted>)"));
    assert!(!debug.contains("private-key-sentinel"));
}

#[test]
fn handshake_ivl_is_milliseconds_in_options() {
    let overlay = SocketOverlay {
        reconnect: ReconnectOverlay {
            handshake_ivl: Some(Duration::from_millis(10)),
            ..Default::default()
        },
        ..Default::default()
    };

    assert_eq!(
        overlay.to_options().handshake_timeout,
        Some(Duration::from_millis(10))
    );
}

#[test]
fn default_handshake_ivl_is_materialized() {
    let overlay = SocketOverlay::default();

    assert_eq!(
        overlay.to_options().handshake_timeout,
        Some(Duration::from_millis(DEFAULT_HANDSHAKE_IVL_MS as u64))
    );
    assert_eq!(
        overlay.to_options().handshake_timeout,
        omq_tokio::Options::default().handshake_timeout
    );
}

#[test]
fn default_linger_matches_libzmq_forever() {
    let overlay = SocketOverlay::default();

    assert_eq!(overlay.linger_ms(), -1);
    assert_eq!(overlay.effective_linger(), None);
    assert_eq!(overlay.to_options().linger, None);
}

#[test]
fn explicit_linger_zero_maps_to_native_zero() {
    let overlay = SocketOverlay {
        linger: LingerSetting::Finite(Duration::ZERO),
        ..Default::default()
    };

    assert_eq!(overlay.linger_ms(), 0);
    assert_eq!(overlay.effective_linger(), Some(Duration::ZERO));
    assert_eq!(overlay.to_options().linger, Some(Duration::ZERO));
}

#[test]
fn zero_hwm_maps_to_the_largest_queue_bound() {
    let overlay = SocketOverlay {
        send_hwm: Some(0),
        recv_hwm: Some(0),
        ..Default::default()
    };
    let largest = omq_tokio::options::MAX_QUEUE_CAPACITY;

    let options = overlay.to_options();
    assert_eq!(options.send_queue_capacity(), largest);
    assert_eq!(options.recv_queue_capacity(), largest);
}

#[test]
fn arena_threshold_maps_to_backend_options() {
    let default_overlay = SocketOverlay::default();
    assert_eq!(default_overlay.to_options().arena_threshold, None);

    let overlay = SocketOverlay {
        arena_threshold: Some(2048),
        ..Default::default()
    };
    assert_eq!(overlay.to_options().arena_threshold, Some(2048));
}

#[test]
fn backlog_maps_to_backend_options() {
    let defaults = SocketOverlay::default().to_options();
    assert_eq!(defaults.backlog, omq_tokio::options::DEFAULT_BACKLOG);

    let overlay = SocketOverlay {
        backlog: 4096,
        ..Default::default()
    };
    assert_eq!(overlay.to_options().backlog, 4096);
}

#[test]
fn peer_limits_map_to_backend_options() {
    let defaults = SocketOverlay::default().to_options();
    assert_eq!(defaults.max_message_parts, Some(65_536));
    assert_eq!(defaults.max_peer_subscriptions, Some(1 << 20));

    let overlay = SocketOverlay {
        limits: PeerLimitsOverlay {
            max_message_parts: 7,
            max_peer_subscriptions: -1,
        },
        ..Default::default()
    };
    let opts = overlay.to_options();
    assert_eq!(opts.max_message_parts, Some(7));
    assert_eq!(opts.max_peer_subscriptions, None);
}

#[test]
fn compression_fields_map_to_backend_options() {
    let overlay = SocketOverlay {
        compression: CompressionOverlay {
            level: Some(1),
            dict: Some(Bytes::from_static(b"dict")),
            auto_train: true,
        },
        ..Default::default()
    };

    let opts = overlay.to_options();

    assert_eq!(opts.compression_level, Some(1));
    assert_eq!(opts.compression_dict.as_deref(), Some(&b"dict"[..]));
    assert!(opts.compression_auto_train);
}

#[test]
fn on_mute_maps_to_backend_options() {
    let overlay = SocketOverlay {
        on_mute: OnMute::DropOldest,
        ..Default::default()
    };

    assert_eq!(overlay.to_options().on_mute, OnMute::DropOldest);
}

#[test]
fn xpub_verbose_flags_map_to_backend_options() {
    let overlay = SocketOverlay {
        xpub_verbose: true,
        xpub_verboser: true,
        ..Default::default()
    };
    let opts = overlay.to_options();

    assert!(opts.xpub_verbose);
    assert!(opts.xpub_verboser);
}

#[test]
fn unset_keepalive_knobs_keep_the_os_defaults() {
    let mut overlay = SocketOverlay::default();
    overlay.tcp.keepalive = 1;
    overlay.tcp.idle = Some(Duration::from_secs(30));
    let opts = overlay.to_options();

    assert_eq!(
        opts.tcp_keepalive,
        KeepAlive::Enabled {
            idle: Some(Duration::from_secs(30)),
            intvl: None,
            cnt: None,
        }
    );
}

#[test]
fn workload_profile_defaults_to_backend_socket_type_selection() {
    let overlay = SocketOverlay::default();

    assert_eq!(overlay.to_options().workload_profile, None);
}

#[test]
fn workload_profile_maps_to_backend_options() {
    let overlay = SocketOverlay {
        workload_profile: Some(WorkloadProfile::Latency),
        ..Default::default()
    };

    assert_eq!(
        overlay.to_options().workload_profile,
        Some(WorkloadProfile::Latency)
    );
}

#[test]
fn connect_timeout_caps_handshake_ivl_in_milliseconds() {
    let overlay = SocketOverlay {
        reconnect: ReconnectOverlay {
            handshake_ivl: Some(Duration::from_secs(30)),
            connect_timeout: 10,
            ..Default::default()
        },
        ..Default::default()
    };

    assert_eq!(
        overlay.to_options().handshake_timeout,
        Some(Duration::from_millis(10))
    );
}

#[test]
fn fixed_option_lists_are_disjoint() {
    use super::codes::{
        EMPTY_BYTES, EMPTY_STRING, ONE_I32, READ_ONLY, ZERO_I32, ZERO_I64, is_ignored_on_set,
    };

    let lists = [
        ONE_I32,
        ZERO_I32,
        ZERO_I64,
        EMPTY_STRING,
        EMPTY_BYTES,
        READ_ONLY,
    ];

    let mut seen = std::collections::HashSet::new();
    for code in lists.iter().flat_map(|list| list.iter()) {
        assert!(seen.insert(*code), "option {code} listed twice");
        assert_ne!(is_ignored_on_set(*code), READ_ONLY.contains(code));
    }

    assert_eq!(seen.len(), 60);
}

#[test]
fn c_router_handover_never_bypasses_principal_checks() {
    use omq_tokio::RouterHandover::{Reject, SamePrincipal};
    assert_eq!(
        SocketOverlay::default().to_options().router_handover,
        SamePrincipal
    );
    for (router_handover, expected) in [(true, SamePrincipal), (false, Reject)] {
        let overlay = SocketOverlay {
            router_handover,
            ..Default::default()
        };
        assert_eq!(overlay.to_options().router_handover, expected);
    }
}
