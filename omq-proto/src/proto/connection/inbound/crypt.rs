//! Greeting steps of CRYPT (draft RFC 55): the choice between CRYPT and
//! CURVE, and the greetings that CRYPT authenticates.

use super::super::super::mechanism::{MechanismSetup, prologue};
use super::{Connection, Result, greeting};

impl Connection {
    /// Choose CRYPT or CURVE by the peer's minor version, and send the rest
    /// of our greeting. Returns false until that version has arrived.
    pub(super) fn choose_mechanism(&mut self) -> Result<bool> {
        if !self.mechanism_open {
            return Ok(true);
        }

        let Some(version) = self.in_buf.peek_array::<{ greeting::VERSION_LEN }>() else {
            return Ok(false);
        };
        greeting::peek_major(&version)?;

        let (major, minor) = (version[10], version[11]);
        let supports_crypt = (major, minor) >= (greeting::ZMTP_MAJOR, greeting::ZMTP_MINOR_CRYPT);
        if !supports_crypt && let Some(curve) = self.config.mechanism.curve_fallback() {
            self.config.mechanism = curve;
            self.mechanism = self.config.build_mechanism();
            self.mechanism.detect_downgrade();
        }

        self.mechanism_open = false;
        let greeting = self.our_greeting();
        self.out.push(greeting.slice(greeting::VERSION_LEN..));
        Ok(true)
    }

    /// Hand both greetings to CRYPT as they went over the wire.
    pub(super) fn bind_greetings(&mut self, theirs: &[u8; greeting::GREETING_LEN]) {
        let as_server = match self.config.mechanism {
            MechanismSetup::CryptServer { .. } => true,
            MechanismSetup::CryptClient { .. } => false,
            _ => return,
        };

        let mut ours = [0; greeting::GREETING_LEN];
        ours.copy_from_slice(&self.our_greeting());
        self.mechanism
            .set_prologue(prologue(&ours, theirs, as_server));
    }
}
