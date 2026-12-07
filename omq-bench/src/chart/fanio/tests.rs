use super::peers_label;

#[test]
fn panel_titles_use_singular_for_one_peer() {
    assert_eq!(peers_label(1), "1 peer");
    assert_eq!(peers_label(32), "32 peers");
}
