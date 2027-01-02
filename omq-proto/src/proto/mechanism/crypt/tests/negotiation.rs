//! OFFER and SELECT.

use super::super::negotiation::{MAX_LEN, check_select, choose};
use super::*;
use crate::proto::command::{NAME_OFFER, NAME_SELECT};

fn property(name: &str, value: &[u8]) -> Vec<u8> {
    let name_len = u8::try_from(name.len()).unwrap();
    let value_len = u32::try_from(value.len()).unwrap();

    [
        &[name_len],
        name.as_bytes(),
        &value_len.to_be_bytes(),
        value,
    ]
    .concat()
}

fn offer(suites: &str) -> Vec<u8> {
    property("Suites", suites.as_bytes())
}

fn select(suite: &str) -> Vec<u8> {
    property("Suite", suite.as_bytes())
}

/// The name of an OFFER with a length octet counts towards its size.
const MAX_BODY: usize = MAX_LEN - 1 - NAME_OFFER.len();

#[test]
fn the_server_finds_its_suite_among_unknown_ones() {
    let longest = "A".repeat(32);
    for suites in [
        "XWING-KEY".to_string(),
        "NEW_SUITE-2,XWING-KEY".to_string(),
        format!("{longest},XWING-KEY,0"),
    ] {
        let step = choose(&offer(&suites).into());
        assert_eq!(step.unwrap(), CryptSuite::XWingKey, "{suites}");
    }
}

#[test]
fn unknown_properties_are_ignored_and_names_have_no_case() {
    let other = property("Comment", b"\0binary");
    let suites = property("sUITES", b"XWING-KEY");
    assert!(choose(&[other.clone(), suites].concat().into()).is_ok());

    let suite = property("SUITE", b"XWING-KEY");
    assert!(check_select(&[suite, other].concat().into()).is_ok());
}

#[test]
fn a_malformed_offer_is_refused() {
    let valid = offer("XWING-KEY");
    let too_long = "A".repeat(33);
    for (problem, body) in [
        ("no properties", Vec::new()),
        ("no suites", property("Other", b"XWING-KEY")),
        ("empty list", offer("")),
        ("trailing comma", offer("XWING-KEY,")),
        ("space", offer("OTHER, XWING-KEY")),
        ("lower case", offer("xwing-key,XWING-KEY")),
        ("long name", offer(&format!("XWING-KEY,{too_long}"))),
        ("not ASCII", property("Suites", b"XWING-KEY,\xff")),
        ("truncated", valid[..valid.len() - 1].to_vec()),
        ("trailing octet", [&valid[..], &[0]].concat()),
        ("same name", [&valid[..], &valid].concat()),
        (
            "same name in another case",
            [valid.clone(), property("suites", b"OTHER")].concat(),
        ),
    ] {
        let step = choose(&body.into());
        assert!(is_soft_failure(&step), "{problem}: {step:?}");
    }
}

#[test]
fn an_offer_has_at_most_4096_octets() {
    let suites = offer("XWING-KEY");
    for (len, accepted) in [(MAX_BODY, true), (MAX_BODY + 1, false)] {
        let padding = vec![0; len - suites.len() - property("Pad", b"").len()];
        let body = [&suites[..], &property("Pad", &padding)].concat();
        assert_eq!(body.len(), len);
        assert_eq!(choose(&body.into()).is_ok(), accepted, "{len}");
    }
}

/// Neither side answers, since an attacker could have forged an ERROR.
#[test]
fn a_server_without_a_common_suite_does_not_answer() {
    let (_, mut server, offered) = start(XWingKeypair::generate(), None, None);
    let mut out = Vec::new();
    let step = server.on_command(command(NAME_OFFER, offer("OTHER,NEW")), &mut out);
    assert!(
        matches!(&step, Err(error) if error.to_string().contains("OTHER,NEW")),
        "{step:?}"
    );
    assert!(out.is_empty());

    // The failed step is final.
    assert!(is_soft_failure(&server.on_command(offered, &mut out)));
}

#[test]
fn a_client_accepts_only_the_suite_that_it_offered() {
    for body in [
        select("OTHER"),
        select("XWING-KEY,OTHER"),
        select("XWING-KEY,XWING-KEY"),
        select(""),
        offer("XWING-KEY"),
        [select("XWING-KEY"), select("XWING-KEY")].concat(),
    ] {
        let (mut client, _, _) = start(XWingKeypair::generate(), None, None);
        let mut out = Vec::new();
        let step = client.on_command(command(NAME_SELECT, body.clone()), &mut out);
        assert!(is_soft_failure(&step), "{body:?}: {step:?}");
        assert!(out.is_empty());
    }
}

/// The keys depend on both commands exactly as sent, even on what the
/// receiver ignores.
#[test]
fn a_changed_offer_or_select_fails_the_first_box() {
    for changed in ["OFFER", "SELECT"] {
        let (mut client, mut server, mut offered) = start(XWingKeypair::generate(), None, None);
        if changed == "OFFER" {
            offered = command(NAME_OFFER, offer("XWING-KEY,STRONGER"));
        }

        let (mut out, mut hello) = (Vec::new(), Vec::new());
        server.on_command(offered, &mut out).unwrap();
        let mut selected = out.remove(0);
        if changed == "SELECT" {
            let body = [select("XWING-KEY"), property("Extra", b"")].concat();
            selected = command(NAME_SELECT, body);
        }

        client.on_command(selected, &mut hello).unwrap();
        let step = server.on_command(hello.remove(0), &mut out);
        assert!(
            matches!(&step, Err(error) if error.to_string().contains("HELLO decrypt failed")),
            "{changed}: {step:?}"
        );
        assert!(out.is_empty());
    }
}

#[test]
fn commands_of_the_wrong_phase_are_refused() {
    let mut pair = Pair::keyed();
    let (_, mut fresh, offered) = start(XWingKeypair::generate(), None, None);
    let step = fresh.on_command(pair.hello.clone(), &mut Vec::new());
    assert!(is_soft_failure(&step), "HELLO before OFFER: {step:?}");

    let step = pair.server.on_command(offered, &mut Vec::new());
    assert!(is_soft_failure(&step), "a second OFFER: {step:?}");

    let selected = command(NAME_SELECT, select("XWING-KEY"));
    let step = pair.client.on_command(selected, &mut Vec::new());
    assert!(is_soft_failure(&step), "a second SELECT: {step:?}");
}

#[test]
fn metadata_with_two_equal_names_is_malformed() {
    let socket_type = property("Socket-Type", b"PUSH");
    for (metadata, accepted) in [
        ([socket_type.clone(), property("X-A", b"1")].concat(), true),
        (
            [socket_type, property("X-A", b"1"), property("x-a", b"2")].concat(),
            false,
        ),
    ] {
        assert_eq!(peer_properties(metadata, None).is_ok(), accepted);
    }
}

#[test]
fn a_handshake_command_over_65536_octets_is_refused() {
    for (len, problem) in [
        (MAX_COMMAND, "wrong length"),
        (MAX_COMMAND + 1, "too large"),
    ] {
        let mut pair = Pair::keyed();
        let hello = command(command::NAME_HELLO, vec![0; len]);
        let step = pair.server.on_command(hello, &mut Vec::new());
        assert!(
            matches!(&step, Err(error) if error.to_string().contains(problem)),
            "{len}: {step:?}"
        );
    }
}
