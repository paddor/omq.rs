use super::super::crypt::kem::PUBLIC_KEY_LEN;
use super::*;

#[test]
fn keys_survive_z85() {
    let pair = XWingKeypair::generate();

    let public = pair.public().to_z85();
    assert_eq!(public.len(), 1520);
    assert_eq!(&XWingPublicKey::from_z85(&public).unwrap(), pair.public());

    let secret = pair.secret().to_z85();
    assert_eq!(secret.len(), 40);
    let restored = XWingKeypair::from_secret(XWingSecretKey::from_z85(&secret).unwrap());
    assert_eq!(restored.secret(), pair.secret());
    assert_eq!(restored.public(), pair.public());
}

#[test]
fn generated_keypairs_differ() {
    assert_ne!(
        XWingKeypair::generate().public(),
        XWingKeypair::generate().public()
    );
}

#[test]
fn wrong_key_lengths_are_rejected() {
    // A CURVE public key, 32 bytes.
    assert!(XWingPublicKey::from_z85(&"0".repeat(40)).is_err());
    assert!(XWingPublicKey::from_bytes(&[0; PUBLIC_KEY_LEN + 1]).is_err());
    assert!(XWingSecretKey::from_z85(&"0".repeat(45)).is_err());
}

#[test]
fn ml_kem_part_out_of_range_is_rejected() {
    let mut key = *XWingKeypair::generate().public().as_bytes();
    // The first 12-bit coefficient becomes 4095, above the modulus 3329.
    key[..2].fill(0xff);

    let error = XWingPublicKey::from_bytes(&key).unwrap_err().to_string();
    assert!(error.contains("out of range"), "{error}");
}

#[test]
fn debug_shows_no_secret() {
    let pair = XWingKeypair::generate();
    let secret = pair.secret().to_z85();

    for text in [format!("{pair:?}"), format!("{:?}", pair.secret())] {
        assert!(text.contains("redacted"), "{text}");
        assert!(!text.contains(&secret), "{text}");
    }
    assert!(format!("{:?}", pair.public()).len() < 60);
}
