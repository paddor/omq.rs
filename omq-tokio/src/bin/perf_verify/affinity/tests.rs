use super::*;

#[test]
fn preserves_cpu_order_for_explicit_sibling_selection() {
    assert_eq!(parse_cpus("0, 2,4,6,8,10"), [0, 2, 4, 6, 8, 10]);
}

#[test]
#[should_panic(expected = "duplicate CPU")]
fn rejects_duplicate_cpus() {
    parse_cpus("0,2,0");
}

#[test]
fn small_hosts_keep_the_receiver_off_busy_cpus() {
    for (count, expected) in [(4, 2), (5, 2), (6, 5)] {
        let affinity = Affinity {
            cpus: (0..count).collect(),
        };

        assert_eq!(affinity.cpu(RECEIVER_SLOT), expected);
        assert_eq!(affinity.cpu(1), 1);
    }
}
