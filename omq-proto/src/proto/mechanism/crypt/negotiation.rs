//! OFFER and SELECT, which choose the suite of a connection.

use bytes::{BufMut, Bytes, BytesMut};

use super::{Command, Result, command, failed, split_metadata};
use crate::peer_text::sanitize;
use crate::proto::command::{NAME_OFFER, NAME_SELECT};

/// Largest OFFER or SELECT command, with its name.
pub(super) const MAX_LEN: usize = 4096;

const MAX_NAME: usize = 32;

/// A complete set of CRYPT algorithms, chosen for one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CryptSuite {
    /// XWING-KEY: the client knows the X-Wing public key of the server, and
    /// may have one of its own.
    XWingKey,
}

impl CryptSuite {
    /// The name that the peers negotiate.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::XWingKey => "XWING-KEY",
        }
    }
}

impl std::fmt::Display for CryptSuite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// The client's OFFER, which lists the one suite that we have.
pub(super) fn offer() -> Command {
    command(NAME_OFFER, property("Suites", CryptSuite::XWingKey))
}

/// The server's SELECT.
pub(super) fn select(suite: CryptSuite) -> Command {
    command(NAME_SELECT, property("Suite", suite))
}

fn property(name: &str, suite: CryptSuite) -> Bytes {
    let suite = suite.name();
    let mut out = BytesMut::with_capacity(1 + name.len() + 4 + suite.len());
    out.put_u8(u8::try_from(name.len()).expect("our names are short"));
    out.put_slice(name.as_bytes());
    out.put_u32(u32::try_from(suite.len()).expect("our names are short"));
    out.put_slice(suite.as_bytes());

    out.freeze()
}

/// The suite that we choose from the body of the client's OFFER.
pub(super) fn choose(offer: &Bytes) -> Result<CryptSuite> {
    let offered = read(NAME_OFFER, offer, "Suites")?;
    let offered = suites(&offered)?;
    if !offered.contains(&CryptSuite::XWingKey.name()) {
        return Err(failed(format!(
            "client offers no suite that we support: {}",
            sanitize(&offered.join(","))
        )));
    }

    Ok(CryptSuite::XWingKey)
}

/// Check that the server's SELECT has the suite that we offered.
pub(super) fn check_select(select: &Bytes) -> Result<CryptSuite> {
    let selected = read(NAME_SELECT, select, "Suite")?;
    let selected = suites(&selected)?;
    if selected != [CryptSuite::XWingKey.name()] {
        return Err(failed(format!(
            "server selected a suite that we did not offer: {}",
            sanitize(&selected.join(","))
        )));
    }

    Ok(CryptSuite::XWingKey)
}

/// The value of `property` in a command body. Other properties are ignored.
fn read(name: &[u8], body: &Bytes, property: &str) -> Result<Bytes> {
    let name = || String::from_utf8_lossy(name);
    if 1 + name().len() + body.len() > MAX_LEN {
        return Err(failed(format!("{} is too large", name())));
    }

    split_metadata(body.clone())
        .map_err(|error| failed(format!("{} is malformed: {error}", name())))?
        .into_iter()
        .find(|(found, _)| found.eq_ignore_ascii_case(property.as_bytes()))
        .map(|(_, value)| value)
        .ok_or_else(|| failed(format!("{} has no {property} property", name())))
}

/// The names in a comma-separated list.
fn suites(list: &[u8]) -> Result<Vec<&str>> {
    let allowed = |octet: &u8| {
        octet.is_ascii_uppercase() || octet.is_ascii_digit() || matches!(octet, b'-' | b'_')
    };

    list.split(|&octet| octet == b',')
        .map(|name| {
            std::str::from_utf8(name)
                .ok()
                .filter(|name| (1..=MAX_NAME).contains(&name.len()))
                .filter(|name| name.as_bytes().iter().all(allowed))
                .ok_or_else(|| failed("suite name is malformed"))
        })
        .collect()
}
