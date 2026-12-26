use super::*;

fn contains(filter: &str, ipv6: bool, peer: &str) -> bool {
    let network = Network::parse(filter, ipv6).unwrap();
    network.contains(mapped(peer.parse().unwrap()))
}

#[test]
fn a_network_holds_the_addresses_with_its_prefix() {
    assert!(contains("10.1.2.3", false, "10.1.2.3"));
    assert!(contains("10.1.2.3", false, "::ffff:10.1.2.3"));
    assert!(!contains("10.1.2.3", false, "10.1.2.2"));
    assert!(contains("10.1.2.3/8", false, "10.255.0.1"));
    assert!(!contains("10.1.2.3/8", false, "11.1.2.3"));
    assert!(contains("10.1.2.2/31", false, "10.1.2.3"));
    assert!(contains("10.0.0.0/0", false, "192.0.2.1"));
    assert!(!contains("10.0.0.0/0", false, "2001:db8::1"));

    assert!(contains("[2001:db8::]/32", true, "2001:db8:1::1"));
    assert!(!contains("2001:db8::/32", true, "2001:db9::1"));
    assert!(contains("::/0", true, "192.0.2.1"));
    assert!(contains("10.1.2.3", true, "10.1.2.3"));
    assert!(!contains("10.1.2.3", true, "10.1.2.2"));
    // The first 8 bits of ::ffff:10.0.0.0.
    assert!(contains("10.0.0.0/8", true, "192.0.2.1"));
    assert!(!contains("10.0.0.0/104", true, "192.0.2.1"));
}

#[test]
fn a_filter_that_is_no_network_is_refused() {
    let never = [
        "",
        "/8",
        "foo",
        "*",
        "localhost",
        "10.0.0.1/",
        "10.0.0.1/x",
        "10.0.0.1/-1",
        "10.0.0.1/00",
        "10.0.0.1/8/8",
        "::1%lo",
        "[10.0.0.1",
    ];
    for filter in never {
        assert!(Network::parse(filter, false).is_none(), "{filter:?}");
        assert!(Network::parse(filter, true).is_none(), "{filter:?}");
    }
    assert!(Network::parse("10.0.0.1/33", false).is_none());
    assert!(Network::parse("::1", false).is_none());
    assert!(Network::parse("::1/129", true).is_none());
}

/// Some account of this system that a group lists, with the ID of the group.
#[cfg(unix)]
fn listed_member() -> Option<(u32, u32)> {
    let accounts = std::fs::read_to_string("/etc/passwd").ok()?;
    let groups = std::fs::read_to_string("/etc/group").ok()?;
    let uid = |name: &str| {
        let mut accounts = accounts.lines().map(|line| line.split(':'));
        accounts.find_map(|mut account| {
            (account.next() == Some(name)).then(|| account.nth(1)?.parse().ok())?
        })
    };
    groups.lines().find_map(|line| {
        let fields: Vec<&str> = line.split(':').collect();
        let member = fields.get(3)?.split(',').next()?;
        Some((uid(member)?, fields[2].parse().ok()?))
    })
}

#[cfg(unix)]
#[test]
fn the_group_database_tells_the_members() {
    let Some((uid, gid)) = listed_member() else {
        return;
    };
    let unknown = 0x7fff_fff0;
    assert!(is_member(uid, &[unknown, gid]));
    assert!(!is_member(uid, &[unknown]));
    assert!(!is_member(uid, &[]));
    assert!(!is_member(unknown, &[gid]));
}
