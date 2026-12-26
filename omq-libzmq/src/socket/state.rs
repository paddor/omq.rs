//! Send and receive state owned by the application thread.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize};
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use omq_tokio::endpoint::Endpoint;
use omq_tokio::engine::StateSignal;
use omq_tokio::proto::Command;

use super::{AuthenticatedMessages, RecvConsumers};
use crate::local_cell::LocalCell;

#[derive(Debug)]
pub(crate) struct SendState {
    /// `ZMQ_SNDTIMEO` in milliseconds; -1 waits forever.
    pub timeout_ms: AtomicI64,
    /// Accumulator for SNDMORE multipart assembly.
    pub accum: LocalCell<Vec<Bytes>>,
    /// `accum` holds frames kept after the final frame would block.
    pub retry: LocalCell<bool>,
    /// Frozen inverse of `ZMQ_IMMEDIATE`, captured at first bind/connect. An
    /// inproc connect sets it.
    /// Read only from the app-facing socket thread after materialization.
    pub queue_without_ready_peer: LocalCell<bool>,
    /// `ZMQ_FD` wake for a socket that turns writable.
    pub fd_edge: crate::send_recv::fd_edge::FdSendEdge,
}

impl SendState {
    pub(super) fn new(queue_without_ready_peer: bool) -> Self {
        Self {
            timeout_ms: AtomicI64::new(-1),
            accum: LocalCell::new(Vec::new()),
            retry: LocalCell::new(false),
            queue_without_ready_peer: LocalCell::new(queue_without_ready_peer),
            fd_edge: crate::send_recv::fd_edge::FdSendEdge::default(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct RecvState {
    /// `ZMQ_RCVTIMEO` in milliseconds; -1 waits forever.
    pub timeout_ms: AtomicI64,
    /// Leftover frames from a multipart recv (RCVMORE).
    pub drain: Mutex<VecDeque<Bytes>>,
    /// True when `drain` is non-empty. Checked without the lock so the
    /// mutex is skipped entirely on the common single-frame recv path.
    pub drain_nonempty: AtomicBool,
    /// Dual yring consumers. `fast` is filled directly by one peer's
    /// `ConnectionDriver` (bypasses `async_channel` + recv pump).
    /// `pump` is filled by the recv pump task for second+ peers.
    /// Accessed only from the `zmq_recv` caller thread.
    pub consumers: LocalCell<Option<RecvConsumers>>,
    /// Dedicated receive queue for ZAP-authenticated sockets. Each item keeps
    /// the authenticated peer properties attached to its message.
    pub authenticated: LocalCell<Option<AuthenticatedMessages>>,
    /// Remaining frames and properties from a partially received
    /// authenticated multipart message.
    pub authenticated_drain: LocalCell<VecDeque<(Bytes, Arc<omq_tokio::proto::PeerProperties>)>>,
    /// Backpressure: recv pump waits on this when the recv ring is full.
    pub space: OnceLock<Arc<StateSignal>>,
    /// Shared config for recycling the recv fast yring on peer churn.
    pub sink_config: OnceLock<Arc<omq_tokio::engine::RecvSinkConfig>>,
    pub pump: OnceLock<tokio::task::JoinHandle<()>>,
}

impl RecvState {
    pub(super) fn new() -> Self {
        Self {
            timeout_ms: AtomicI64::new(-1),
            drain: Mutex::new(VecDeque::new()),
            drain_nonempty: AtomicBool::new(false),
            consumers: LocalCell::new(None),
            authenticated: LocalCell::new(None),
            authenticated_drain: LocalCell::new(VecDeque::new()),
            space: OnceLock::new(),
            sink_config: OnceLock::new(),
            pump: OnceLock::new(),
        }
    }
}

/// Bind and connect bookkeeping.
#[derive(Debug)]
pub(crate) struct EndpointState {
    /// `ZMQ_LAST_ENDPOINT`.
    pub last: Mutex<Option<String>>,
    /// Set by the first bind or connect, which freezes bind-time options.
    pub bound_or_connected: AtomicBool,
    /// Connected endpoints; queueing without a ready peer needs one.
    pub connect_count: AtomicUsize,
    /// What a STREAM connected to and `zmq_disconnect` did not end yet. The
    /// socket itself forgets an endpoint whose connection the application
    /// closed.
    pub stream_endpoints: Mutex<HashSet<Endpoint>>,
    /// Subscriptions and joins made before there is a backend socket. That
    /// one gets them when it is created, so that they fix no options.
    pub early_topics: Mutex<Vec<Command>>,
    /// What `zmq_join` joined and `zmq_leave` did not leave yet.
    pub joined_groups: Mutex<HashSet<Bytes>>,
}

impl EndpointState {
    pub(super) fn new() -> Self {
        Self {
            last: Mutex::new(None),
            bound_or_connected: AtomicBool::new(false),
            connect_count: AtomicUsize::new(0),
            stream_endpoints: Mutex::new(HashSet::new()),
            early_topics: Mutex::new(Vec::new()),
            joined_groups: Mutex::new(HashSet::new()),
        }
    }
}
