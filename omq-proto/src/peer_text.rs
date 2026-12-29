//! Text for errors and monitor events that a peer can influence.
//!
//! QUIC close reasons and ZMTP ERROR reasons are free text. Unfiltered, a
//! peer could forge log lines, send terminal escapes, or flood a log.

use std::error::Error;
use std::io;

/// Longest result in bytes, including [`ELLIPSIS`].
const MAX_LEN: usize = 256;
const ELLIPSIS: &str = "...";

/// Replace characters that change how a log line displays with spaces, and
/// shorten the text to 256 bytes.
#[must_use]
pub fn sanitize(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_LEN));
    // Where to cut if the text turns out to be too long.
    let mut cut = 0;

    for ch in raw.chars() {
        let ch = if alters_display(ch) { ' ' } else { ch };

        if out.len() + ch.len_utf8() > MAX_LEN {
            out.truncate(cut);
            out.push_str(ELLIPSIS);
            break;
        }

        out.push(ch);
        if out.len() <= MAX_LEN - ELLIPSIS.len() {
            cut = out.len();
        }
    }

    out
}

/// Describe an error together with its sources, sanitized. A source that the
/// text already includes is not repeated.
#[must_use]
pub fn describe(error: &(dyn Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();

    while let Some(error) = source {
        let detail = error.to_string();
        if !text.contains(&detail) {
            text.push_str(": ");
            text.push_str(&detail);
        }
        source = error.source();
    }

    sanitize(&text)
}

/// Replace the message of an I/O error with its sanitized description. The
/// kind stays, and an operating-system error is returned unchanged.
#[must_use]
pub fn io_error(error: io::Error) -> io::Error {
    if error.raw_os_error().is_some() {
        return error;
    }

    io::Error::new(error.kind(), describe(&error))
}

/// Control characters, line and paragraph separators, and the marks that
/// reorder bidirectional text.
fn alters_display(ch: char) -> bool {
    ch.is_control()
        || matches!(
            ch,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{2028}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

#[cfg(test)]
mod tests;
