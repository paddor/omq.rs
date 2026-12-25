use bytes::Bytes;

use super::{DepartedPeer, XpubReports};

fn reports(verbose: bool, verboser: bool) -> XpubReports {
    let options = omq_proto::Options::default()
        .xpub_verbose(verbose)
        .xpub_verboser(verboser);

    XpubReports::new(&options)
}

fn prefix(bytes: &'static [u8]) -> Bytes {
    Bytes::from_static(bytes)
}

#[test]
fn reports_the_first_subscribe_and_last_cancel_among_peers() {
    let mut reports = reports(false, false);

    assert!(reports.subscribe(1, b"a"));
    assert!(!reports.subscribe(2, b"a"));
    assert!(!reports.cancel(1, b"a"));
    assert!(reports.cancel(2, b"a"));
    assert!(reports.subscribe(3, b"a"));
}

#[test]
fn a_peer_that_subscribed_twice_holds_the_prefix_until_its_second_cancel() {
    let mut reports = reports(false, false);

    assert!(reports.subscribe(1, b"a"));
    assert!(!reports.subscribe(1, b"a"));
    assert!(!reports.cancel(1, b"a"));
    assert!(reports.cancel(1, b"a"));
}

#[test]
fn a_cancel_of_an_unheld_prefix_is_reported_only_with_verboser() {
    assert!(!reports(false, false).cancel(1, b"a"));
    assert!(!reports(true, false).cancel(1, b"a"));
    assert!(reports(false, true).cancel(1, b"a"));
}

#[test]
fn verbose_reports_every_subscribe_and_the_last_cancel() {
    let mut reports = reports(true, false);

    assert!(reports.subscribe(1, b"a"));
    assert!(reports.subscribe(2, b"a"));
    assert!(reports.subscribe(2, b"a"));
    assert!(!reports.cancel(1, b"a"));
    assert!(!reports.cancel(2, b"a"));
    assert!(reports.cancel(2, b"a"));
}

#[test]
fn verboser_reports_every_subscribe_and_cancel() {
    let mut reports = reports(false, true);

    assert!(reports.subscribe(1, b"a"));
    assert!(reports.subscribe(2, b"a"));
    assert!(reports.cancel(1, b"a"));
    assert!(reports.cancel(2, b"a"));
}

#[test]
fn a_lost_peer_releases_each_prefix_once_in_order() {
    let mut reports = reports(false, false);
    reports.subscribe(1, b"b");
    reports.subscribe(1, b"a");
    reports.subscribe(1, b"a");
    reports.subscribe(2, b"b");

    assert_eq!(reports.next_lost(1), Some((prefix(b"a"), true)));
    assert_eq!(reports.next_lost(1), Some((prefix(b"b"), false)));
    assert_eq!(reports.next_lost(1), None);
    assert_eq!(reports.next_lost(2), Some((prefix(b"b"), true)));
    assert_eq!(reports.next_lost(2), None);
}

#[test]
fn verboser_reports_every_prefix_a_lost_peer_held() {
    let mut reports = reports(false, true);
    reports.subscribe(1, b"a");
    reports.subscribe(2, b"a");

    assert_eq!(reports.next_lost(1), Some((prefix(b"a"), true)));
    assert_eq!(reports.next_lost(1), None);
}

fn departed(peer_id: u64) -> DepartedPeer {
    DepartedPeer {
        peer_id,
        properties: None,
    }
}

#[test]
fn departed_peers_wait_in_order_until_their_prefixes_are_reported() {
    let mut reports = reports(false, false);
    reports.subscribe(1, b"a");
    reports.subscribe(3, b"c");
    for peer_id in 1..=3 {
        reports.depart(departed(peer_id));
    }

    assert_eq!(reports.next_departed().map(|peer| peer.peer_id), Some(1));
    reports.finish_departed();
    // Peer 2 held nothing.
    assert_eq!(reports.next_departed().map(|peer| peer.peer_id), Some(3));
    reports.finish_departed();
    assert!(reports.next_departed().is_none());
}

#[test]
fn a_forgotten_peer_no_longer_holds_its_prefixes() {
    let mut reports = reports(false, false);
    reports.subscribe(1, b"a");
    reports.depart(departed(1));
    reports.forget_departed();

    assert!(reports.next_departed().is_none());
    assert!(reports.subscribe(2, b"a"));
    assert_eq!(reports.next_lost(1), None);
}

#[test]
fn report_reads_the_notification_tag() {
    let mut reports = reports(false, false);

    assert!(reports.report(1, b"\x01a"));
    assert!(!reports.report(2, b"\x01a"));
    assert!(!reports.report(1, b"\x00a"));
    assert!(reports.report(2, b"\x00a"));
}
