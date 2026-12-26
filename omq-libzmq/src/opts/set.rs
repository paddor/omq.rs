//! `zmq_setsockopt` and its per-category handlers.

use super::LingerSetting;
use super::access::set_access_option;
#[allow(
    clippy::wildcard_imports,
    reason = "option code table; the lint skips test builds"
)]
use super::codes::*;
use super::live::{
    change_subscriber, set_connection_message, set_peer_routing_option, set_publisher_option,
    set_xsub_option,
};
#[cfg(feature = "quic")]
use super::quic;
use super::raw::OptIn;
use super::set_security::{
    set_curve_client_option, set_curve_option, set_plain_client_option, set_plain_server_option,
    set_ws_option, set_wss_option,
};
use super::{SocketOverlay, overlay};
use crate::error::c_try;
use crate::socket::OmqSocket;
use bytes::Bytes;
use omq_tokio::options::{OnMute, WorkloadProfile};
use omq_tokio::proto::Command;
use std::ffi::c_int;
use std::sync::Arc;
use std::time::Duration;

const SET_OPTIONS: [SetOption; 21] = [
    set_queue_option,
    set_message_option,
    set_peer_limit_option,
    set_tuning_option,
    set_reconnect_option,
    set_heartbeat_option,
    set_tcp_option,
    set_network_option,
    set_access_option,
    set_routing_option,
    set_pubsub_option,
    set_publisher_option,
    set_xsub_option,
    set_peer_routing_option,
    set_connection_message,
    set_plain_server_option,
    set_plain_client_option,
    set_curve_option,
    set_curve_client_option,
    set_ws_option,
    set_wss_option,
];

/// One category of `zmq_setsockopt` options; `Ok(false)` when `option` is not in it.
type SetOption = fn(&Arc<OmqSocket>, c_int, OptIn) -> Result<bool, c_int>;

/// Set a socket option from caller storage; return zero or -1 with errno.
#[unsafe(no_mangle)]
pub extern "C" fn zmq_setsockopt(
    sock: *mut libc::c_void,
    option: c_int,
    optval: *const libc::c_void,
    optvallen: usize,
) -> c_int {
    // SAFETY: C callers pass null or a pointer from this API.
    let sock_arc = c_try!(unsafe { crate::handle::socket(sock) });
    c_try!(set_option(&sock_arc, option, OptIn::new(optval, optvallen)));

    0
}

fn set_option(sock_arc: &Arc<OmqSocket>, option: c_int, optval: OptIn) -> Result<(), c_int> {
    super::check::check(sock_arc.socket_type, option, optval)?;

    #[cfg(feature = "quic")]
    if quic::set(sock_arc, option, optval)? {
        return Ok(());
    }

    for setter in SET_OPTIONS {
        if setter(sock_arc, option, optval)? {
            return Ok(());
        }
    }

    if is_ignored_on_set(option) {
        Ok(())
    } else {
        Err(libc::EINVAL)
    }
}

/// Timeouts, high-water marks, and linger.
fn set_queue_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_SNDTIMEO => {
            let v = optval.i32()?;
            sock_arc
                .send
                .timeout_ms
                .store(i64::from(v), std::sync::atomic::Ordering::Relaxed);
        }
        ZMQ_RCVTIMEO => {
            let v = optval.i32()?;
            sock_arc
                .recv
                .timeout_ms
                .store(i64::from(v), std::sync::atomic::Ordering::Relaxed);
        }
        ZMQ_SNDHWM => {
            let v = optval.i32()?;
            // 0 is the largest bound (`hwm_bound`), as libzmq reads it
            // as no limit.
            if v < 0 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.send_hwm = Some(v as u32);
        }
        ZMQ_RCVHWM => {
            let v = optval.i32()?;
            // 0 is the largest bound (`hwm_bound`), as libzmq reads it
            // as no limit.
            if v < 0 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.recv_hwm = Some(v as u32);
        }
        ZMQ_LINGER => {
            let v = optval.i32()?;
            overlay(sock_arc)?.linger = if v < 0 {
                LingerSetting::Forever
            } else {
                LingerSetting::Finite(Duration::from_millis(v as u64))
            };
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Message size limits and queue behavior.
fn set_message_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_MAXMSGSIZE => {
            let v = optval.i64()?;
            overlay(sock_arc)?.max_message_size = if v < 0 { None } else { Some(v as usize) };
        }
        OMQ_ARENA_THRESHOLD => {
            let v = optval.i64()?;
            if v < -1 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.arena_threshold = if v < 0 {
                None
            } else {
                let Ok(v) = usize::try_from(v) else {
                    return Err(libc::EINVAL);
                };

                Some(v)
            };
        }
        ZMQ_CONFLATE => {
            let conflate = optval.i32()? != 0;
            if omq_tokio::Context::conflates_for_libzmq(sock_arc.socket_type) {
                set_shared(sock_arc, conflate, |overlay| &mut overlay.conflate)?;
            } else {
                overlay(sock_arc)?.conflate = conflate;
            }
        }
        OMQ_ON_MUTE => {
            let v = optval.i32()?;
            let on_mute = match v {
                OMQ_ON_MUTE_BLOCK => OnMute::Block,
                OMQ_ON_MUTE_DROP_NEWEST => OnMute::DropNewest,
                OMQ_ON_MUTE_DROP_OLDEST => OnMute::DropOldest,
                _ => return Err(libc::EINVAL),
            };

            set_shared(sock_arc, on_mute, |overlay| &mut overlay.on_mute)?;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Limits on what one peer may send or subscribe to.
fn set_peer_limit_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        OMQ_MAX_MESSAGE_PARTS => {
            let value = peer_limit(sock_arc, optval)?;
            overlay(sock_arc)?.limits.max_message_parts = value;
        }
        OMQ_MAX_PEER_SUBSCRIPTIONS => {
            let value = peer_limit(sock_arc, optval)?;
            overlay(sock_arc)?.limits.max_peer_subscriptions = value;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Set an option that shapes the queues and routes which all endpoints share.
/// The socket fixes it when it starts, so a later change fails with `EBUSY`
/// instead of silently not applying.
fn set_shared<T: PartialEq>(
    sock: &OmqSocket,
    value: T,
    field: impl FnOnce(&mut SocketOverlay) -> &mut T,
) -> Result<(), c_int> {
    let mut overlay = overlay(sock)?;
    let current = field(&mut overlay);
    if *current != value && sock.inner.get().is_some() {
        return Err(libc::EBUSY);
    }

    *current = value;
    Ok(())
}

/// A peer limit: positive, or -1 for no limit. The backend fixes its limits
/// when it materializes, so a later change fails with `EBUSY` instead of
/// silently not applying.
fn peer_limit(sock_arc: &OmqSocket, optval: OptIn) -> Result<i32, c_int> {
    if sock_arc.inner.get().is_some() {
        return Err(libc::EBUSY);
    }
    match optval.i32()? {
        value if value > 0 || value == -1 => Ok(value),
        _ => Err(libc::EINVAL),
    }
}

/// OMQ compression and workload tuning.
fn set_tuning_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        OMQ_COMPRESSION_LEVEL => {
            let v = optval.i32()?;
            if !(ZSTD_LEVEL_MIN..=ZSTD_LEVEL_MAX).contains(&v) {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.compression.level = Some(v);
        }
        OMQ_COMPRESSION_DICT => {
            let v = optval.bytes()?;
            if v.len() > COMPRESSION_DICT_MAX {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.compression.dict = if v.is_empty() {
                None
            } else {
                Some(Bytes::from(v))
            };
        }
        OMQ_COMPRESSION_AUTO_TRAIN => {
            let v = optval.i32()?;
            overlay(sock_arc)?.compression.auto_train = v != 0;
        }
        OMQ_WORKLOAD_PROFILE => {
            let v = optval.i32()?;
            let profile = match v {
                OMQ_WORKLOAD_DEFAULT => None,
                OMQ_WORKLOAD_THROUGHPUT => Some(WorkloadProfile::Throughput),
                OMQ_WORKLOAD_LATENCY => Some(WorkloadProfile::Latency),
                _ => return Err(libc::EINVAL),
            };
            set_shared(sock_arc, profile, |overlay| &mut overlay.workload_profile)?;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Connect, handshake, and reconnect timing.
fn set_reconnect_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_RECONNECT_IVL => {
            overlay(sock_arc)?.reconnect.ivl = optval.millis()?;
        }
        ZMQ_RECONNECT_IVL_MAX => {
            overlay(sock_arc)?.reconnect.ivl_max = optval.millis()?;
        }
        ZMQ_RECONNECT_STOP => {
            let v = optval.i32()?;
            overlay(sock_arc)?.reconnect.stop = v;
        }
        ZMQ_HANDSHAKE_IVL => {
            overlay(sock_arc)?.reconnect.handshake_ivl = optval.millis()?;
        }
        ZMQ_CONNECT_TIMEOUT => {
            let v = optval.i32()?;
            overlay(sock_arc)?.reconnect.connect_timeout = v;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// The TTL as a PING carries it: 16 bits that count tenths of a second.
fn heartbeat_ttl(optval: OptIn) -> Result<Option<Duration>, c_int> {
    let deciseconds = u16::try_from(optval.i32()? / 100).map_err(|_| libc::EINVAL)?;
    Ok((deciseconds > 0).then(|| Duration::from_millis(u64::from(deciseconds) * 100)))
}

/// ZMTP heartbeat timing.
fn set_heartbeat_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_HEARTBEAT_IVL => {
            overlay(sock_arc)?.heartbeat.ivl = optval.millis()?;
        }
        ZMQ_HEARTBEAT_TTL => {
            overlay(sock_arc)?.heartbeat.ttl = heartbeat_ttl(optval)?;
        }
        ZMQ_HEARTBEAT_TIMEOUT => {
            overlay(sock_arc)?.heartbeat.timeout = optval.millis()?;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// TCP keepalive and retransmit timeout.
fn set_tcp_option(sock_arc: &Arc<OmqSocket>, option: c_int, optval: OptIn) -> Result<bool, c_int> {
    match option {
        ZMQ_TCP_KEEPALIVE => {
            let v = optval.i32()?;
            overlay(sock_arc)?.tcp.keepalive = v;
        }
        ZMQ_TCP_KEEPALIVE_CNT => {
            overlay(sock_arc)?.tcp.cnt = optval.positive()?;
        }
        ZMQ_TCP_KEEPALIVE_IDLE => {
            overlay(sock_arc)?.tcp.idle = optval.secs()?;
        }
        ZMQ_TCP_KEEPALIVE_INTVL => {
            overlay(sock_arc)?.tcp.intvl = optval.secs()?;
        }
        ZMQ_TCP_MAXRT => {
            let v = optval.i32()?;
            if v < 0 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.tcp.maxrt = v;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Kernel buffers, address family, and listener behavior.
fn set_network_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_SNDBUF => {
            overlay(sock_arc)?.sndbuf = optval.positive()?.map(|v| v as usize);
        }
        ZMQ_RCVBUF => {
            overlay(sock_arc)?.rcvbuf = optval.positive()?.map(|v| v as usize);
        }
        ZMQ_IPV6 => {
            let v = optval.i32()?;
            overlay(sock_arc)?.ipv6 = v != 0;
        }
        ZMQ_IPV4ONLY => {
            let v = optval.i32()?;
            overlay(sock_arc)?.ipv6 = v == 0;
        }
        OMQ_CONNECT_RESOLVE => {
            let v = optval.i32()?;
            overlay(sock_arc)?.connect_resolve = match v {
                0 | 1 => v == 1,
                _ => return Err(libc::EINVAL),
            };
        }
        ZMQ_BACKLOG => {
            let v = optval.i32()?;
            if v < 0 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.backlog = v;
        }
        ZMQ_IMMEDIATE => {
            let v = optval.i32()?;
            overlay(sock_arc)?.immediate = v != 0;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Identity and request/reply routing behavior.
fn set_routing_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_IDENTITY => {
            let Some(bytes) = optval.slice() else {
                return Err(libc::EFAULT);
            };

            if bytes.len() > 255 {
                return Err(libc::EINVAL);
            }

            overlay(sock_arc)?.identity = Bytes::copy_from_slice(bytes);
        }
        ZMQ_ROUTER_MANDATORY => {
            let mandatory = optval.i32()? != 0;
            overlay(sock_arc)?.router_mandatory = mandatory;
            if let Some(inner) = sock_arc.inner.get() {
                inner.set_router_mandatory(mandatory);
            }
        }
        ZMQ_ROUTER_HANDOVER => {
            let v = optval.i32()?;
            if v < 0 {
                return Err(libc::EINVAL);
            }
            overlay(sock_arc)?.router_handover = v != 0;
            if let Some(inner) = sock_arc.inner.get() {
                inner.set_router_handover(v != 0);
            }
        }
        ZMQ_PROBE_ROUTER => {
            let probe = optval.i32()? != 0;
            overlay(sock_arc)?.probe_router = probe;
            if let Some(inner) = sock_arc.inner.get() {
                inner.set_probe_router(probe);
            }
        }
        ZMQ_REQ_CORRELATE => {
            let v = optval.i32()?;
            overlay(sock_arc)?.req_correlate = v != 0;
            apply_req_rules(sock_arc)?;
        }
        ZMQ_REQ_RELAXED => {
            let v = optval.i32()?;
            overlay(sock_arc)?.req_relaxed = v != 0;
            apply_req_rules(sock_arc)?;
        }
        _ => return Ok(false),
    }

    Ok(true)
}

/// Pass the REQ options on to the backend socket, once there is one. They
/// apply at any time, as in libzmq.
pub(crate) fn apply_req_rules(sock_arc: &OmqSocket) -> Result<(), c_int> {
    if let Some(inner) = sock_arc.inner.get() {
        let options = overlay(sock_arc)?;
        inner.set_req_rules(options.req_relaxed, options.req_correlate);
    }
    Ok(())
}

/// Subscriptions and XPUB behavior.
fn set_pubsub_option(
    sock_arc: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    match option {
        ZMQ_SUBSCRIBE => do_subscribe(sock_arc, optval, true)?,
        ZMQ_UNSUBSCRIBE => do_subscribe(sock_arc, optval, false)?,
        // As in libzmq: VERBOSE reports every subscribe and clears
        // VERBOSER; VERBOSER reports every subscribe and cancel.
        ZMQ_XPUB_VERBOSE => {
            set_xpub_verbose(sock_arc, optval.i32()? != 0, false)?;
        }
        ZMQ_XPUB_VERBOSER => {
            let v = optval.i32()?;
            set_xpub_verbose(sock_arc, v != 0, v != 0)?;
        }
        ZMQ_XPUB_NODROP => {
            let nodrop = optval.i32()? != 0;
            overlay(sock_arc)?.xpub_nodrop = nodrop;
            if let Some(inner) = sock_arc.inner.get() {
                inner.set_xpub_nodrop(nodrop);
            }
        }
        _ => return Ok(false),
    }

    Ok(true)
}

fn set_xpub_verbose(sock_arc: &OmqSocket, verbose: bool, verboser: bool) -> Result<(), c_int> {
    let mut options = overlay(sock_arc)?;
    options.xpub_verbose = verbose;
    options.xpub_verboser = verboser;
    if let Some(inner) = sock_arc.inner.get() {
        inner.set_xpub_verbose(verbose, verboser);
    }

    Ok(())
}

fn do_subscribe(sock_arc: &Arc<OmqSocket>, optval: OptIn, subscribe: bool) -> Result<(), c_int> {
    let prefix = match optval.slice() {
        Some(bytes) => Bytes::copy_from_slice(bytes),
        None if optval.len == 0 => Bytes::new(),
        None => return Err(libc::EFAULT),
    };

    if change_subscriber(sock_arc, &prefix, subscribe)? {
        return Ok(());
    }

    let change = if subscribe {
        Command::Subscribe(prefix)
    } else {
        Command::Cancel(prefix)
    };

    crate::send_recv::change_topics(sock_arc, change, 0)
}
