use super::*;

fn endpoint_argument(value: impl TryInto<Endpoint, Error: Into<Error>>) -> Result<Endpoint> {
    value.try_into().map_err(Into::into)
}

#[test]
fn endpoint_argument_conversions_accept_strings_and_typed_values() {
    for uri in [
        "tcp://127.0.0.1:5555",
        "inproc://service",
        "udp://localhost:5555",
    ] {
        let owned_uri = uri.to_owned();
        let endpoint: Endpoint = uri.parse().unwrap();
        assert_eq!(Endpoint::try_from(uri).unwrap(), endpoint);
        assert_eq!(Endpoint::try_from(owned_uri.clone()).unwrap(), endpoint);
        assert_eq!(Endpoint::try_from(&owned_uri).unwrap(), endpoint);
        assert_eq!(Endpoint::from(&endpoint), endpoint);

        let moved = endpoint_argument(endpoint.clone()).unwrap();
        assert_eq!(moved, endpoint);
    }
}

#[test]
fn bracketed_ipv6_accepts_wildcard_port() {
    let endpoint: Endpoint = "tcp://[::1]:*".parse().unwrap();
    assert_eq!(
        endpoint,
        Endpoint::Tcp {
            host: Host::Ip("::1".parse().unwrap()),
            port: 0,
        }
    );
}

#[test]
fn endpoint_argument_conversions_preserve_validation_errors() {
    for uri in [
        "",
        "not-an-endpoint",
        "tcp://127.0.0.1",
        "tcp://127.0.0.1:65536",
        "unknown://host",
    ] {
        let owned_uri = uri.to_owned();
        let expected = uri.parse::<Endpoint>().unwrap_err().to_string();
        assert_eq!(Endpoint::try_from(uri).unwrap_err().to_string(), expected);
        assert_eq!(
            Endpoint::try_from(owned_uri.clone())
                .unwrap_err()
                .to_string(),
            expected
        );
        assert_eq!(
            Endpoint::try_from(&owned_uri).unwrap_err().to_string(),
            expected
        );
    }
}

#[test]
fn owned_endpoint_argument_preserves_its_storage() {
    let endpoint = Endpoint::Inproc {
        name: "service".to_owned(),
    };

    let Endpoint::Inproc { name } = &endpoint else {
        unreachable!()
    };

    let storage = name.as_ptr();
    let moved = endpoint_argument(endpoint).unwrap();

    let Endpoint::Inproc { name } = moved else {
        unreachable!()
    };

    assert_eq!(name.as_ptr(), storage);
}

#[test]
fn tcp_endpoint_parses() {
    let ep: Endpoint = "tcp://localhost:5555".parse().unwrap();
    assert_eq!(ep.scheme(), "tcp");
    assert!(ep.is_tcp_family());
}

#[test]
fn inproc_endpoint_parses() {
    let ep: Endpoint = "inproc://service".parse().unwrap();
    assert_eq!(ep.scheme(), "inproc");
    assert!(matches!(ep, Endpoint::Inproc { name } if name == "service"));
}

#[test]
fn endpoint_display_roundtrip() {
    let endpoints = vec![
        "tcp://localhost:5555",
        "tcp://my_service:5555",
        "inproc://test",
        "udp://localhost:5555",
    ];

    for ep_str in endpoints {
        let ep: Endpoint = ep_str.parse().unwrap();
        assert_eq!(ep.to_string(), ep_str);
    }
}

#[test]
#[cfg(unix)]
fn unix_ipc_filesystem() {
    let ep: Endpoint = "ipc:///tmp/socket".parse().unwrap();
    assert_eq!(ep.scheme(), "ipc");
    let ep_str = ep.to_string();
    assert!(ep_str.starts_with("ipc://"));
}

#[test]
#[cfg(unix)]
fn unix_ipc_abstract_namespace() {
    let ep: Endpoint = "ipc://@myservice".parse().unwrap();
    assert_eq!(ep.scheme(), "ipc");
    assert_eq!(ep.to_string(), "ipc://@myservice");
}

#[test]
#[cfg(target_os = "windows")]
fn windows_ipc_named_pipe() {
    let ep: Endpoint = "ipc://myservice".parse().unwrap();
    assert_eq!(ep.scheme(), "ipc");
    assert_eq!(ep.to_string(), "ipc://myservice");
}

#[test]
#[cfg(target_os = "windows")]
fn windows_ipc_validates_reserved_names() {
    // Reserved names should be rejected
    let reserved = ["CON", "PRN", "AUX", "NUL", "COM1", "LPT1"];
    for name in &reserved {
        let result: Result<Endpoint> = format!("ipc://{name}").parse();
        assert!(result.is_err(), "Reserved name '{name}' should be rejected");
    }
}

#[test]
#[cfg(target_os = "windows")]
fn windows_ipc_validates_invalid_chars() {
    let invalid_names = vec!["my<pipe", "my|pipe", "my:pipe", "my?pipe", "my*pipe"];
    for name in invalid_names {
        let result: Result<Endpoint> = format!("ipc://{name}").parse();
        assert!(
            result.is_err(),
            "Name '{name}' with invalid chars should be rejected"
        );
    }
}

#[test]
#[cfg(target_os = "windows")]
fn windows_ipc_valid_names() {
    let valid_names = vec!["myservice", "Service123", "my_service", "my-service"];
    for name in valid_names {
        let ep: Endpoint = format!("ipc://{name}").parse().unwrap();
        assert_eq!(ep.scheme(), "ipc");
    }
}

#[test]
fn endpoint_spec_with_bind_role() {
    let spec: EndpointSpec = "@tcp://localhost:5555".parse().unwrap();
    assert_eq!(spec.role, EndpointRole::Bind);
    assert_eq!(spec.to_string(), "@tcp://localhost:5555");
}

#[test]
fn endpoint_spec_with_connect_role() {
    let spec: EndpointSpec = ">tcp://localhost:5555".parse().unwrap();
    assert_eq!(spec.role, EndpointRole::Connect);
    assert_eq!(spec.to_string(), ">tcp://localhost:5555");
}

#[test]
fn endpoint_spec_with_default_role() {
    let spec: EndpointSpec = "tcp://localhost:5555".parse().unwrap();
    assert_eq!(spec.role, EndpointRole::Default);
    assert_eq!(spec.to_string(), "tcp://localhost:5555");
}

#[test]
fn invalid_endpoint_missing_scheme() {
    let result: Result<Endpoint> = "localhost:5555".parse();
    assert!(result.is_err());
}

#[test]
fn invalid_endpoint_unknown_scheme() {
    let result: Result<Endpoint> = "unknown://localhost:5555".parse();
    assert!(result.is_err());
}

#[cfg(feature = "iroh")]
mod iroh {
    use super::*;

    fn key() -> String {
        // RFC 8032 test vector 1 public key.
        let bytes = [
            0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64,
            0x07, 0x3a, 0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68,
            0xf7, 0x07, 0x51, 0x1a,
        ];
        crate::proto::z85::encode(&bytes).unwrap()
    }

    #[test]
    fn canonical_scheme_and_default_service() {
        for input in [
            format!("iroh://{}", key()),
            format!("IROH://{}/", key()),
            format!("IrOh://{}/default", key()),
        ] {
            let ep: Endpoint = input.parse().unwrap();
            assert_eq!(ep.scheme(), "iroh");
            assert_eq!(ep.to_string(), format!("iroh://{}/default", key()));
        }
        for uri in ["iroh://*", "iroh://*/"] {
            assert_eq!(
                uri.parse::<Endpoint>().unwrap().to_string(),
                "iroh://*/default"
            );
        }
    }

    #[test]
    fn service_is_literal_utf8_with_byte_limit() {
        for service in [
            "path/to/service?x=1%20",
            "hello:world",
            &"a".repeat(248),
            &"\u{e9}".repeat(124),
        ] {
            let uri = format!("iroh://{}/{service}", key());
            assert_eq!(uri.parse::<Endpoint>().unwrap().to_string(), uri);
        }
        for service in ["*", "a*b", &"a".repeat(249), &"\u{e9}".repeat(125)] {
            assert!(
                format!("iroh://{}/{service}", key())
                    .parse::<Endpoint>()
                    .is_err()
            );
        }
    }

    #[test]
    fn wildcard_services_that_look_like_z85_round_trip() {
        for c in ['a', 'b'] {
            let service = c.to_string().repeat(38);
            let uri = format!("iroh://*/{service}");
            let Endpoint::Iroh(address) = uri.parse().unwrap() else {
                panic!()
            };
            assert_eq!(address.public_key(), None);
            assert_eq!(address.service(), service);
        }
    }

    #[test]
    fn key_delimiters_are_not_uri_separators() {
        let mut found = [false; 3];
        for n in 1_u32..20_000 {
            let mut seed = [0; 32];
            seed[..4].copy_from_slice(&n.to_le_bytes());
            let key = iroh_base::SecretKey::from_bytes(&seed).public();
            let encoded = crate::proto::z85::encode(key.as_bytes()).unwrap();
            found[0] |= encoded.contains('/');
            found[1] |= encoded.contains(':');
            found[2] |= encoded.starts_with("*/");
            let uri = format!("iroh://{encoded}/service");
            let endpoint: Endpoint = uri.parse().unwrap();
            assert_eq!(endpoint.to_string(), uri);
            let Endpoint::Iroh(address) = endpoint else {
                panic!("wrong carrier")
            };
            assert_eq!(address.public_key(), Some(*key.as_bytes()));
            assert_eq!(address.service(), "service");
            assert_eq!(address.alpn(), b"zmtp/3/service");
            if found.into_iter().all(|present| present) {
                break;
            }
        }
        assert_eq!(found, [true; 3]);
    }

    #[test]
    fn constructor_rejects_invalid_curve_points() {
        let invalid = (0_u8..=255)
            .map(|b| [b; 32])
            .find(|key| iroh_base::PublicKey::from_bytes(key).is_err())
            .unwrap();
        assert!(IrohAddress::new(Some(invalid), "service").is_err());
        let encoded = crate::proto::z85::encode(&invalid).unwrap();
        assert!(
            format!("iroh://{encoded}/service")
                .parse::<Endpoint>()
                .is_err()
        );
        assert!(IrohAddress::new(None, "*").is_err());
        assert_eq!(IrohAddress::new(None, "").unwrap().service(), "default");
        assert_eq!(
            IrohAddress::new(None, &"a".repeat(248))
                .unwrap()
                .alpn()
                .len(),
            255
        );
    }

    #[test]
    fn malformed_keys_and_delimiters_are_rejected() {
        for rest in [
            "",
            "short",
            "*/bad*",
            &"0".repeat(39),
            &"0".repeat(41),
            &"#".repeat(40),
            &format!("{}x/service", key()),
            &"\u{e9}".repeat(20),
        ] {
            assert!(
                matches!(
                    format!("iroh://{rest}").parse::<Endpoint>(),
                    Err(Error::InvalidEndpoint(_))
                ),
                "{rest}"
            );
        }
    }
}
