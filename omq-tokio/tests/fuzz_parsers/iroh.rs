use super::*;
use omq_tokio::{Endpoint, IrohAddress, IrohOptions};

#[test]
fn fuzz_iroh_literal_service_and_key_roundtrip() {
    let mut rng = rng();
    let mut options = IrohOptions::default();
    for _ in 0..iters() / 10 {
        let mut secret: [u8; 32] = rng.random();
        secret[0] |= 1;
        options.set_secret_key(&secret).unwrap();
        let key = options.public_key().unwrap();
        let length = rng.random_range(0..=260);
        let service: String = (0..length)
            .map(|_| match rng.random_range(0..8) {
                0 => '\u{e9}',
                1 => '\u{1f600}',
                2 => '/',
                3 => '%',
                4 => '?',
                5 => ':',
                _ => rng.random_range(b'a'..=b'z') as char,
            })
            .collect();
        let valid = service.len() <= 248;
        assert!(IrohAddress::new(Some(key), &format!("{service}*")).is_err());
        for public in [Some(key), None] {
            let address = IrohAddress::new(public, &service);
            assert_eq!(address.is_ok(), valid);
            if let Ok(address) = address {
                let endpoint = Endpoint::Iroh(address.clone());
                assert_eq!(endpoint.to_string().parse::<Endpoint>().unwrap(), endpoint);
                assert!(address.alpn().len() <= 255);
                assert_eq!(address.public_key(), public);
                assert_eq!(
                    address.service(),
                    if service.is_empty() {
                        "default"
                    } else {
                        &service
                    }
                );
            }
        }
    }
}

#[test]
fn fuzz_iroh_hostile_utf8_and_fixed_width_authority() {
    let mut rng = rng();
    for _ in 0..iters() / 2 {
        let bytes = random_bytes(&mut rng, 400);
        let tail = String::from_utf8_lossy(&bytes);
        for uri in [format!("iroh://{tail}"), format!("IROH://*/{tail}")] {
            if let Ok(endpoint) = uri.parse::<Endpoint>() {
                let Endpoint::Iroh(address) = &endpoint else {
                    panic!("Iroh scheme parsed as another transport")
                };
                assert!(address.service().len() <= 248);
                assert!(!address.service().contains('*'));
                assert_eq!(endpoint.to_string().parse::<Endpoint>().unwrap(), endpoint);
            }
        }
    }
}
