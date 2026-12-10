use super::*;

#[test]
fn charges_keep_messages_and_bytes_apart() {
    let charges = Charges::default();
    assert!(charges.try_charge(max_bytes() - 1, |_, _, _| true));
    assert!(charges.try_charge(1, |_, _, _| true));
    assert_eq!(charges.load(), (2, max_bytes()));

    charges.release(1, max_bytes() - 1);
    assert_eq!(charges.load(), (1, 1));
    charges.release(1, 1);
    assert_eq!(charges.load(), (0, 0));
}

#[test]
fn a_rejected_charge_changes_nothing() {
    let charges = Charges::default();
    assert!(charges.try_charge(10, |_, _, _| true));
    assert!(!charges.try_charge(5, |messages, charged, total| {
        assert_eq!((messages, charged, total), (1, 10, 15));
        false
    }));
    assert!(!charges.try_charge(max_bytes(), |_, _, _| true));
    assert!(!charges.try_charge(usize::MAX, |_, _, _| true));
    assert_eq!(charges.load(), (1, 10));
}

#[test]
fn the_message_count_stops_at_its_field() {
    let charges = Charges::default();
    charges
        .0
        .store(pack(MAX_MESSAGES - 1, 0), Ordering::Relaxed);
    assert!(charges.try_charge(0, |_, _, _| true));
    assert!(!charges.try_charge(0, |_, _, _| true));
    assert_eq!(charges.load(), (MAX_MESSAGES, 0));
}
