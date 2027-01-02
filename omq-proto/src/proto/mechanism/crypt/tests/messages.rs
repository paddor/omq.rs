//! MESSAGE boxes: one key per direction, and numbers that stay off the wire.

use super::super::super::curve::MESSAGE_PREFIX;
use super::*;
use crate::message::FrameFlags;

/// The body of the next MESSAGE that `tx` sends.
fn message(tx: &mut CryptTransform, flags: FrameFlags, text: &[u8]) -> Vec<u8> {
    let frame = tx.encrypt_message_frame(flags, text).unwrap();
    assert_eq!(frame.len(), CryptTransform::message_frame_len(text.len()));
    frame.strip_prefix(MESSAGE_PREFIX).unwrap().to_vec()
}

fn last(tx: &mut CryptTransform, text: &[u8]) -> Vec<u8> {
    message(tx, FrameFlags::LAST, text)
}

fn carry(from: &mut CryptTransform, to: &mut CryptTransform) {
    for flags in [FrameFlags::MORE, FrameFlags::COMMAND, FrameFlags::LAST] {
        // Empty, inline, and heap payloads.
        for len in [0, 1, 30, 31, 32, 100, 100_000] {
            let text = vec![7; len];
            let body = message(from, flags, &text);
            let (more, command, got) = to.decrypt_message(&body).unwrap();
            assert_eq!((more, command), (flags.more, flags.command));
            assert_eq!(got.as_slice(), text);

            let mut body = message(from, flags, &text);
            let (more, command, range) = to.decrypt_message_in_place(&mut body).unwrap();
            assert_eq!((more, command), (flags.more, flags.command));
            assert_eq!(body[range], text);
        }
    }
}

#[test]
fn flags_and_data_arrive_in_both_directions() {
    let (mut client, mut server) = Pair::keyed().transforms();
    carry(&mut client, &mut server);
    carry(&mut server, &mut client);
}

/// Opens with either method, as the two receive paths do.
fn opens(tx: &mut CryptTransform, body: &[u8]) -> bool {
    let copied = tx.decrypt_message(body).is_ok();
    let in_place = !copied && tx.decrypt_message_in_place(&mut body.to_vec()).is_ok();
    copied || in_place
}

/// An attacker can drop, repeat, or swap commands. Each time the next box
/// has the wrong number. A failed box does not use up its number.
#[test]
fn messages_out_of_order_do_not_open() {
    let (mut client, mut server) = Pair::keyed().transforms();
    let [first, second, third] = [b"1", b"2", b"3"].map(|text| last(&mut client, text));

    assert!(!opens(&mut server, &second), "first one dropped");
    assert!(opens(&mut server, &first));
    assert!(!opens(&mut server, &first), "repeated");
    assert!(!opens(&mut server, &third), "swapped");
    assert!(opens(&mut server, &second));
    assert!(opens(&mut server, &third));
}

/// Both directions use the same numbers, so only the keys keep them apart.
#[test]
fn a_message_sent_back_to_its_sender_does_not_open() {
    let (mut client, mut server) = Pair::keyed().transforms();
    let body = last(&mut client, b"mine");
    assert!(!opens(&mut client, &body));
    assert!(opens(&mut server, &body));
}

#[test]
fn a_changed_or_short_message_does_not_open() {
    let (mut client, mut server) = Pair::keyed().transforms();
    let body = last(&mut client, b"payload");
    for at in [0, BOX_TAG_LEN - 1, BOX_TAG_LEN, body.len() - 1] {
        let mut changed = body.clone();
        changed[at] ^= 1;
        assert!(!opens(&mut server, &changed), "octet {at}");
    }
    for len in [0, 1, BOX_TAG_LEN, body.len() - 1] {
        assert!(!opens(&mut server, &body[..len]), "{len} octets");
    }
    assert!(opens(&mut server, &body));
}

/// A MESSAGE body with any payload flags, sealed as number 1.
fn with_flags(key: &[u8; 32], flags: u8) -> Vec<u8> {
    let mut text = [flags, b'x'];
    let nonce = nonce_short(NONCE_MESSAGE, 1);
    let tag = salsabox::SecretBox::from_key(key).encrypt_detached(&nonce, &mut text);
    [&tag[..], &text].concat()
}

#[test]
fn reserved_flags_are_ignored_and_a_command_has_no_more() {
    let key = [9; 32];
    let receiver = || {
        CryptTransform::of_server(SessionKeys {
            client: BoxKey::new(&key),
            server: BoxKey::new(&[1; 32]),
        })
    };

    for (flags, expected) in [(0xfc, (false, false)), (0xfd, (true, false))] {
        let body = with_flags(&key, flags);
        let (more, command, text) = receiver().decrypt_message(&body).unwrap();
        assert_eq!((more, command), expected);
        assert_eq!(text.as_slice(), b"x");
    }

    assert!(!opens(&mut receiver(), &with_flags(&key, 0x03)));
}

/// A number must never repeat under one key.
#[test]
fn the_last_box_number_ends_the_connection() {
    let keys = || SessionKeys {
        client: BoxKey::new(&[1; 32]),
        server: BoxKey::new(&[2; 32]),
    };
    let (mut client, mut server) = (
        CryptTransform::of_client(keys()),
        CryptTransform::of_server(keys()),
    );
    client.skip_to(u64::MAX - 1);
    server.skip_to(u64::MAX - 1);

    let body = last(&mut client, b"last");
    assert!(opens(&mut server, &body));
    assert!(client.encrypt_message_frame(FrameFlags::LAST, b"").is_err());
    let error = server.decrypt_message(&body).unwrap_err().to_string();
    assert!(error.contains("exhausted"), "{error}");
}
