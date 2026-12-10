use super::*;

fn key() -> CurveCookieKey {
    CurveCookieKey::with_lifetime(DEFAULT_COOKIE_LIFETIME)
}

#[test]
fn encrypt_decrypt_roundtrip() {
    let kr = key();
    let cp = [0xAAu8; 32];
    let sn = [0xBBu8; 32];

    let cookie = kr.encrypt_cookie(&cp, &sn);
    let (cp2, sn2) = kr.decrypt_cookie(&cookie).unwrap();
    assert_eq!(cp, cp2);
    assert_eq!(sn, *sn2);
}

#[test]
fn cookie_from_another_key_rejected() {
    let cookie = key().encrypt_cookie(&[1u8; 32], &[2u8; 32]);
    assert!(key().decrypt_cookie(&cookie).is_err());
}

#[test]
fn expired_cookie_rejected() {
    let mut kr = key();
    let cookie = kr.encrypt_cookie(&[1u8; 32], &[2u8; 32]);
    kr.expire_now();
    assert!(kr.decrypt_cookie(&cookie).is_err());
}

#[test]
fn corrupted_cookie_rejected() {
    let kr = key();
    let cookie = kr.encrypt_cookie(&[1u8; 32], &[2u8; 32]);

    for byte in [0, 20, 40, COOKIE_LEN - 1] {
        let mut corrupted = cookie;
        corrupted[byte] ^= 0x01;
        assert!(kr.decrypt_cookie(&corrupted).is_err(), "byte {byte}");
    }
}
