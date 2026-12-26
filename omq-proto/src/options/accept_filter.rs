//! Listener admission by a rule of the C library.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

/// What the kernel says about a peer that connected to a listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptedPeer {
    /// The source address of a TCP or QUIC peer.
    Address(IpAddr),
    /// The process behind an IPC or SHM peer. Not every system tells its ID.
    Process {
        /// Effective user ID.
        uid: u32,
        /// Effective group ID.
        gid: u32,
        /// Process ID.
        pid: Option<i32>,
    },
}

/// A function that decides which peers a listener admits. It may block for an
/// [`AcceptedPeer::Process`], but not for an address.
#[derive(Clone)]
pub struct AcceptFilter(Arc<dyn Fn(AcceptedPeer) -> bool + Send + Sync>);

impl AcceptFilter {
    /// Admit the peers for which `admits` returns true.
    pub fn new(admits: impl Fn(AcceptedPeer) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(admits))
    }

    /// Whether the listener admits `peer`.
    #[must_use]
    pub fn admits(&self, peer: AcceptedPeer) -> bool {
        (self.0)(peer)
    }
}

impl fmt::Debug for AcceptFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcceptFilter")
    }
}
