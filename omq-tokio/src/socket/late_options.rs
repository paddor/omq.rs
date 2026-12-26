//! Options that a C socket changes while it runs, for the actor to read when
//! it needs them. A native socket keeps what it was built with.

use std::sync::atomic::{AtomicU8, Ordering};

use omq_proto::RouterHandover;

#[derive(Debug, Default)]
pub(crate) struct LateOptions {
    pub(crate) xpub_verbose: LateFlag,
    pub(crate) xpub_verboser: LateFlag,
    /// For accepted connections. The others go by their `connect()`.
    pub(crate) probe_router: LateFlag,
    router_handover: LateFlag,
}

impl LateOptions {
    pub(crate) fn set_router_handover(&self, handover: bool) {
        self.router_handover.set(handover);
    }

    pub(crate) fn router_handover(&self) -> Option<RouterHandover> {
        self.router_handover.get().map(|handover| {
            if handover {
                RouterHandover::SamePrincipal
            } else {
                RouterHandover::Reject
            }
        })
    }
}

/// A flag that counts once it was set.
#[derive(Debug, Default)]
pub(crate) struct LateFlag(AtomicU8);

impl LateFlag {
    const OFF: u8 = 1;
    const ON: u8 = 2;

    pub(crate) fn set(&self, on: bool) {
        let state = if on { Self::ON } else { Self::OFF };
        self.0.store(state, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> Option<bool> {
        match self.0.load(Ordering::Relaxed) {
            Self::OFF => Some(false),
            Self::ON => Some(true),
            _ => None,
        }
    }
}
