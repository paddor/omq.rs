use super::*;

fn peer(mechanism: omq_tokio::proto::MechanismName) -> omq_tokio::MechanismPeerInfo {
    omq_tokio::MechanismPeerInfo {
        mechanism,
        public_key: [7; 32],
        identity: None,
        peer_address: Some("127.0.0.1".into()),
        username: None,
        password: None,
    }
}

fn metadata(name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(name.len() as u8);
    out.extend_from_slice(name);
    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
    out.extend_from_slice(value);

    out
}

#[test]
fn response_accepts_all_standard_statuses() {
    for (wire, expected) in [
        (b"200".as_slice(), omq_tokio::AuthenticationStatus::Success),
        (
            b"300".as_slice(),
            omq_tokio::AuthenticationStatus::TemporaryFailure,
        ),
        (b"400".as_slice(), omq_tokio::AuthenticationStatus::Denied),
        (
            b"500".as_slice(),
            omq_tokio::AuthenticationStatus::InternalError,
        ),
    ] {
        let frames = [b"".as_slice(), b"1.0", b"1", wire, b"", b"", b""];
        let frames = frames.map(Bytes::copy_from_slice);
        assert_eq!(parse_response(&frames).unwrap().status, expected);
    }
}

#[test]
fn response_rejects_bad_envelope() {
    for frames in [
        vec![],
        vec![b"".as_slice()],
        vec![b"1.0".as_slice(), b"1", b"200", b"", b"", b""],
        vec![b"1.0".as_slice(), b"1", b"200", b"", b"", b"", b""],
        vec![b"".as_slice(), b"1.0", b"1", b"200", b"", b""],
        vec![
            b"".as_slice(),
            b"1.0",
            b"1",
            b"200",
            b"",
            b"",
            b"",
            b"extra",
        ],
        vec![b"x".as_slice(), b"1.0", b"1", b"200", b"", b"", b""],
        vec![b"".as_slice(), b"1.1", b"1", b"200", b"", b"", b""],
        vec![b"".as_slice(), b"1.0", b"2", b"200", b"", b"", b""],
        vec![b"".as_slice(), b"1.0", b"1", b"201", b"", b"", b""],
        vec![b"".as_slice(), b"1.0", b"1", b"500", b"", b"", b"metadata"],
    ] {
        let frames: Vec<Bytes> = frames.into_iter().map(Bytes::copy_from_slice).collect();
        assert!(parse_response(&frames).is_err(), "{frames:?}");
    }
}

/// Handlers in use send a user ID with any status, and texts that are not
/// ASCII. Taking such a reply for a malformed one makes a 300 a 500, and then a
/// client gives up in place of trying again.
#[test]
fn response_strings_do_not_change_the_status() {
    use omq_tokio::AuthenticationStatus;
    let name = b"J\xc3\xb6rg".as_slice();
    for (status, expected, user_id) in [
        (b"200", AuthenticationStatus::Success, Some(name)),
        (b"300", AuthenticationStatus::TemporaryFailure, None),
        (b"400", AuthenticationStatus::Denied, None),
        (b"500", AuthenticationStatus::InternalError, None),
    ] {
        let frames = [b"".as_slice(), b"1.0", b"1", status, b"\xc3\xbc", name, b""];
        let result = parse_response(&frames.map(Bytes::copy_from_slice)).unwrap();
        assert_eq!(result.status, expected);
        assert_eq!(result.user_id.as_deref(), user_id);
    }
}

#[test]
fn response_parses_user_id_and_metadata() {
    let encoded = metadata(b"Role", b"admin");
    let frames = [
        Bytes::new(),
        Bytes::from_static(b"1.0"),
        Bytes::from_static(b"1"),
        Bytes::from_static(b"200"),
        Bytes::from_static(b"OK"),
        Bytes::from_static(b"alice"),
        Bytes::from(encoded),
    ];

    let result = parse_response(&frames).unwrap();
    assert_eq!(result.user_id.as_deref(), Some(b"alice".as_slice()));
    assert_eq!(
        result.metadata,
        vec![("Role".into(), Bytes::from_static(b"admin"))]
    );
}

#[test]
fn metadata_rejects_empty_invalid_and_truncated_properties() {
    assert!(parse_metadata(&[0]).is_err());
    assert!(parse_metadata(&metadata(b"bad name", b"x")).is_err());
    assert!(parse_metadata(&[1, b'X', 0, 0, 0, 2, b'x']).is_err());
}

#[test]
fn request_shape_matches_each_standard_mechanism() {
    let null = build_request(
        "global",
        "127.0.0.1",
        b"server",
        &peer(omq_tokio::proto::MechanismName::NULL),
    )
    .unwrap();
    assert_eq!(null.len(), 7);
    assert!(null[0].is_empty());
    assert_eq!(null[6], b"NULL".as_slice());

    let mut plain_peer = peer(omq_tokio::proto::MechanismName::PLAIN);
    plain_peer.username = Some("alice".into());
    plain_peer.password = Some("secret".into());
    let plain = build_request("global", "::1", b"", &plain_peer).unwrap();
    assert_eq!(plain.len(), 9);
    assert_eq!(plain[4], b"::1".as_slice());
    assert_eq!(plain[7], b"alice".as_slice());
    assert_eq!(plain[8], b"secret".as_slice());

    let curve = build_request(
        "global",
        "127.0.0.1",
        b"",
        &peer(omq_tokio::proto::MechanismName::CURVE),
    )
    .unwrap();
    assert_eq!(curve.len(), 8);
    assert_eq!(curve[7].as_ref(), &[7; 32]);
}

#[test]
fn request_rejects_invalid_rfc_string_fields() {
    let null = peer(omq_tokio::proto::MechanismName::NULL);
    // libzmq asks PLAIN and CURVE handlers also without a domain.
    assert!(build_request("", "127.0.0.1", b"", &null).is_ok());
    let non_ascii_domain =
        String::from_utf8(vec![b'g', b'l', 0xc3, 0xb6, b'b', b'a', b'l']).expect("valid UTF-8");
    assert!(build_request(&non_ascii_domain, "127.0.0.1", b"", &null).is_err());
    // A peer without an IP address, such as an IPC peer, has an empty
    // address frame.
    let ipc = build_request("global", "/tmp/omq.sock", b"", &null).expect("IPC request");
    assert!(ipc[4].is_empty());
    assert!(build_request("global", "127.0.0.1", &[0; 256], &null).is_err());

    let mut plain = peer(omq_tokio::proto::MechanismName::PLAIN);
    plain.username = Some("has space".into());
    plain.password = Some("secret".into());
    assert!(build_request("global", "127.0.0.1", b"", &plain).is_err());
}
