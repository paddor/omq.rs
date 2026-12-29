use super::*;

#[derive(Debug, thiserror::Error)]
#[error("connection lost")]
struct Lost(#[source] Closed);

#[derive(Debug, thiserror::Error)]
#[error("closed by peer: {0}")]
struct Closed(&'static str);

#[derive(Debug, thiserror::Error)]
#[error("session error: {0}")]
struct Session(#[source] Closed);

#[test]
fn characters_that_alter_the_display_become_spaces() {
    assert_eq!(
        sanitize("a\x1b[31mb\r\nc\u{9b}d\u{2028}e\u{202e}f\u{2066}g\u{200f}h"),
        "a [31mb  c d e f g h"
    );
    assert_eq!(sanitize("caf\u{e9} \u{65e5}"), "caf\u{e9} \u{65e5}");
    assert_eq!(sanitize(""), "");
}

#[test]
fn long_text_is_cut_to_the_limit_at_a_character_boundary() {
    let fits = "x".repeat(MAX_LEN);
    assert_eq!(sanitize(&fits), fits);

    let cut = sanitize(&"x".repeat(MAX_LEN + 1));
    assert_eq!(cut, format!("{}...", "x".repeat(MAX_LEN - 3)));

    for ch in ['\u{e9}', '\u{65e5}', '\u{1f600}'] {
        for prefix in 0..4 {
            let raw = "x".repeat(prefix) + &ch.to_string().repeat(MAX_LEN);
            let cut = sanitize(&raw);
            assert!(cut.len() <= MAX_LEN, "{} bytes", cut.len());
            assert!(raw.starts_with(cut.strip_suffix(ELLIPSIS).unwrap()));
        }
    }
}

#[test]
fn description_adds_only_sources_that_the_text_lacks() {
    assert_eq!(
        describe(&Lost(Closed("bye\nforged"))),
        "connection lost: closed by peer: bye forged"
    );
    assert_eq!(
        describe(&Session(Closed("bye"))),
        "session error: closed by peer: bye"
    );
}

#[test]
fn io_error_keeps_the_kind_and_operating_system_errors() {
    let error = io_error(io::Error::new(
        io::ErrorKind::NotConnected,
        Lost(Closed("\x1b[2Jbye")),
    ));
    assert_eq!(error.kind(), io::ErrorKind::NotConnected);
    assert_eq!(
        error.to_string(),
        "connection lost: closed by peer:  [2Jbye"
    );

    let error = io_error(io::Error::from_raw_os_error(13));
    assert_eq!(error.raw_os_error(), Some(13));
}
