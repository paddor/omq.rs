//! Admission owned continuously from transport setup through authentication.
//!
//! Every attempt carries one absolute deadline through DNS, dialing, carrier
//! setup, actor handoff, and ZMTP READY. A timeout or cancellation drops both
//! the transport and its reservation before waiting for the reconnect delay.
//! Waiting for initial admission happens before starting that attempt's clock.

use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use omq_proto::{Error, Result};

use tokio_util::sync::CancellationToken;

use crate::engine::signal::StateSignal;

#[cfg(any(feature = "ws", feature = "quic"))]
mod queue;

#[cfg(feature = "quic")]
pub(crate) use queue::Refusal;
#[cfg(any(feature = "ws", feature = "quic"))]
pub(crate) use queue::{AcceptBudget, SetupQueue};

/// Monitor reason for a peer outside a listener's IP allowlist.
pub(crate) const IP_DENIED: &str = "peer address not in IP allowlist";

/// One remote host may hold at most this share of a socket's pending
/// handshakes, so a single source cannot fill the pool.
const SOURCE_SHARE: usize = 8;

/// Whether `allowlist` admits a peer at `address`. `None` admits every peer.
pub(crate) fn ip_admitted(allowlist: Option<&omq_proto::IpAllowlist>, address: IpAddr) -> bool {
    allowlist.is_none_or(|list| list.contains(address))
}

#[derive(Clone, Debug)]
pub(crate) struct Admission {
    used: Arc<AtomicUsize>,
    changed: Arc<StateSignal>,
    limit: usize,
    sources: SourceCounts,
}

/// Pending handshakes per remote host.
type SourceCounts = Arc<Mutex<FxHashMap<SourceKey, usize>>>;

/// A remote host: an IPv4 address or an IPv6 /64. One host can pick any
/// address in its /64, so per-host limits must not key on the full address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum SourceKey {
    V4([u8; 4]),
    V6([u8; 8]),
}

impl SourceKey {
    pub(crate) fn host(address: IpAddr) -> Self {
        match address {
            IpAddr::V4(v4) => Self::V4(v4.octets()),
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => Self::V4(v4.octets()),
                None => Self::V6(v6.octets()[..8].try_into().expect("prefix")),
            },
        }
    }

    /// Loopback peers are local and exempt.
    fn of(address: IpAddr) -> Option<Self> {
        let key = Self::host(address);
        (!address.is_loopback() && !matches!(key, Self::V4([127, ..]))).then_some(key)
    }
}

impl Admission {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            used: Arc::new(AtomicUsize::new(0)),
            changed: Arc::new(StateSignal::new()),
            limit,
            sources: Arc::new(Mutex::new(FxHashMap::default())),
        }
    }

    /// Slots currently reserved.
    #[cfg(feature = "quic")]
    pub(crate) fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    /// Reserve a slot for a peer at `source`, within the socket limit and
    /// its per-source share. Returns `None` without waiting.
    pub(crate) fn try_acquire_from(&self, source: Option<IpAddr>) -> Option<Permit> {
        let Some(key) = source.and_then(SourceKey::of) else {
            return self.try_acquire();
        };

        let mut sources = self.sources.lock().expect("admission sources poisoned");
        let held = sources.entry(key).or_default();

        if *held >= (self.limit / SOURCE_SHARE).max(1) {
            return None;
        }

        let Some(mut permit) = self.try_acquire() else {
            // Only a permit's drop removes an entry: leave no empty one.
            if *held == 0 {
                sources.remove(&key);
            }
            return None;
        };
        *held += 1;
        permit.source = Some(Box::new((key, self.sources.clone())));

        Some(permit)
    }

    // Atomic::try_update is unstable on MSRV 1.92.
    #[allow(deprecated)]
    pub(crate) fn try_acquire(&self) -> Option<Permit> {
        self.used
            .fetch_update(Ordering::Acquire, Ordering::Relaxed, |used| {
                (used < self.limit).then(|| used + 1)
            })
            .ok()?;

        Some(Permit {
            used: self.used.clone(),
            changed: self.changed.clone(),
            source: None,
        })
    }

    pub(crate) async fn acquire(&self) -> Permit {
        loop {
            let seen = self.changed.generation();
            if let Some(permit) = self.try_acquire() {
                return permit;
            }

            self.changed.changed_after(seen).await;
        }
    }
}

#[derive(Debug)]
pub(crate) struct Permit {
    used: Arc<AtomicUsize>,
    changed: Arc<StateSignal>,
    // Boxed: inbound transports carry permits through setup by value.
    source: Option<Box<(SourceKey, SourceCounts)>>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some((key, sources)) = self.source.take().map(|source| *source) {
            let mut sources = sources.lock().expect("admission sources poisoned");
            if let Some(held) = sources.get_mut(&key) {
                *held -= 1;
                if *held == 0 {
                    sources.remove(&key);
                }
            }
        }

        self.used.fetch_sub(1, Ordering::Release);
        self.changed.notify_changed();
    }
}

#[derive(Debug)]
pub(crate) struct PendingHandshake {
    _socket: Permit,
    _listener: Option<Permit>,
}

impl PendingHandshake {
    pub(crate) fn from_socket(socket: Permit) -> Self {
        Self {
            _socket: socket,
            _listener: None,
        }
    }

    pub(crate) fn acquire(
        socket: &Admission,
        listener: Option<&Admission>,
        source: Option<IpAddr>,
    ) -> Option<Self> {
        // Neither reservation waits. Failure drops the first before returning.
        let socket = socket.try_acquire_from(source)?;
        let listener = match listener {
            Some(limit) => Some(limit.try_acquire()?),
            None => None,
        };

        Some(Self {
            _socket: socket,
            _listener: listener,
        })
    }
}

/// Listener-side setup policy shared by encrypted carriers.
#[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
pub(crate) struct AcceptSetup {
    pub(crate) admission: Admission,
    pub(crate) timeout: Duration,
    pub(crate) cancel: CancellationToken,
    pub(crate) monitor: crate::socket::monitor::MonitorPublisher,
    /// Peer addresses the listener admits. `None` admits every peer.
    #[cfg_attr(
        not(any(feature = "ws", feature = "quic")),
        expect(
            dead_code,
            reason = "Iroh admission uses authenticated identities, not IP allowlists"
        )
    )]
    pub(crate) allowlist: Option<omq_proto::IpAllowlist>,
    /// Data IO runtimes for carriers that place setup work per peer.
    #[cfg_attr(not(feature = "quic"), expect(dead_code))]
    pub(crate) io_pool: crate::context::IoPoolHandle,
}

#[derive(Debug)]
pub(crate) struct SetupState {
    pub(crate) deadline: Option<Instant>,
    pub(crate) cancel: CancellationToken,
    pub(crate) admission: PendingHandshake,
}

/// One reservation and one absolute deadline for each reconnect attempt.
pub(crate) struct DialSetup {
    pub(crate) admission: Option<Admission>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) cancel: CancellationToken,
}

impl DialSetup {
    /// The attempt's absolute deadline: a supplied one, or now plus timeout.
    pub(crate) fn deadline(&self, first_deadline: Option<Instant>) -> Result<Option<Instant>> {
        match first_deadline {
            Some(deadline) => Ok(Some(deadline)),
            None => self
                .timeout
                .map(|timeout| {
                    Instant::now().checked_add(timeout).ok_or_else(|| {
                        Error::HandshakeFailed("transport setup timeout exceeds clock range".into())
                    })
                })
                .transpose(),
        }
    }

    pub(crate) async fn run_until<T>(
        &self,
        first_deadline: Option<Instant>,
        first_admission: Option<PendingHandshake>,
        dial: impl Future<Output = Result<T>>,
    ) -> Result<(T, Option<SetupState>)> {
        let deadline = self.deadline(first_deadline)?;
        let admission = match first_admission {
            Some(admission) => Some(admission),
            None => self
                .admission
                .as_ref()
                .map(|limit| PendingHandshake::acquire(limit, None, None).ok_or(Error::WouldBlock))
                .transpose()?,
        };

        let result = if let Some(deadline) = deadline {
            tokio::time::timeout_at(deadline.into(), dial)
                .await
                .map_err(|_| Error::HandshakeFailed("transport setup timeout".into()))??
        } else {
            dial.await?
        };

        Ok((
            result,
            admission.map(|admission| SetupState {
                deadline,
                cancel: self.cancel.clone(),
                admission,
            }),
        ))
    }
}

#[cfg(test)]
mod tests;

pub(crate) fn setup_failure_event(
    endpoint: omq_proto::Endpoint,
    peer_ident: omq_proto::monitor::PeerIdent,
    error: &Error,
) -> omq_proto::MonitorEvent {
    use omq_proto::MonitorEvent;
    match error {
        Error::AuthenticationFailed { status, reason } => MonitorEvent::HandshakeFailed {
            endpoint,
            peer_ident,
            auth_status: Some(*status),
            reason: reason.clone(),
        },
        _ => MonitorEvent::HandshakeFailed {
            auth_status: None,
            endpoint,
            peer_ident,
            reason: match error {
                Error::HandshakeFailed(reason) => reason.clone(),
                other => other.to_string(),
            },
        },
    }
}
