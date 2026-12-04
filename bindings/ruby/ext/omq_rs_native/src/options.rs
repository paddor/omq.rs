use std::time::Duration;

use bytes::Bytes;
use omq_proto::options::KeepAlive;

use rb_sys::VALUE;

use crate::rb::{self, RbResult, RubyErr};

/// Linux's keepalive defaults, for knobs left unset when keepalive is on:
/// `tcp_keepalive_time`, `tcp_keepalive_intvl` and `tcp_keepalive_probes`.
const KEEPALIVE_IDLE: u32 = 7200;
const KEEPALIVE_INTERVAL: u32 = 75;
const KEEPALIVE_COUNT: u32 = 9;

pub fn build_options(hash: VALUE) -> RbResult<omq_tokio::Options> {
    rb::check_hash(hash)?;

    // Groups run in a fixed order, so the first invalid option reported
    // stays the same. Each maps fields one to one onto omq-proto Options.
    let mut opts = omq_tokio::Options::default();
    apply_queue_options(hash, &mut opts)?;
    apply_timing_options(hash, &mut opts)?;
    apply_transport_options(hash, &mut opts)?;
    apply_keepalive_options(hash, &mut opts)?;
    apply_compression_options(hash, &mut opts)?;
    apply_policy_options(hash, &mut opts)?;
    if let Some(mechanism_type) = mechanism_type(hash)? {
        apply_mechanism(hash, &mechanism_type, &mut opts)?;
    }

    opts.validate()
        .map_err(|error| RubyErr::arg(error.to_string()))?;
    Ok(opts)
}

/// Queue limits, receive rate limits, workload, linger, and identity.
fn apply_queue_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    if let Some(v) = get_opt_u32(hash, "send_hwm")? {
        opts.send_hwm = v;
    }
    if let Some(v) = get_opt_u32(hash, "recv_hwm")? {
        opts.recv_hwm = v;
    }
    if let Some(v) = get_rate_limit(hash, "recv_rate_limit")? {
        opts.recv_rate_limit = Some(v);
    }
    if let Some(v) = get_rate_limit(hash, "recv_ip_rate_limit")? {
        opts.recv_ip_rate_limit = Some(v);
    }
    if let Some(v) = get_opt_string(hash, "workload_profile")? {
        opts.workload_profile = Some(match v.as_str() {
            "throughput" => omq_proto::options::WorkloadProfile::Throughput,
            "latency" => omq_proto::options::WorkloadProfile::Latency,
            _ => {
                return Err(RubyErr::arg(
                    "workload_profile must be :throughput or :latency",
                ));
            }
        });
    }
    if let Some(v) = get_opt_f64(hash, "linger")? {
        opts.linger = if v.is_infinite() && v.is_sign_positive() {
            None
        } else {
            Some(duration_from_seconds("linger", v)?)
        };
    }
    if let Some(v) = get_opt_bytes(hash, "identity")?
        && !v.is_empty()
    {
        opts.identity = Bytes::from(v);
    }
    if let Some(v) = get_opt_bool(hash, "router_mandatory")? {
        opts.router_mandatory = v;
    }
    if let Some(v) = get_opt_bool(hash, "conflate")? {
        opts.conflate = v;
    }
    Ok(())
}

/// Heartbeat and handshake timing.
fn apply_timing_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    if let Some(v) = get_opt_duration(hash, "heartbeat_interval")? {
        opts.heartbeat_interval = Some(v);
    }
    if let Some(v) = get_opt_duration(hash, "heartbeat_ttl")? {
        opts.heartbeat_ttl = Some(v);
    }
    if let Some(v) = get_opt_duration(hash, "heartbeat_timeout")? {
        opts.heartbeat_timeout = Some(v);
    }
    if let Some(v) = get_opt_duration(hash, "handshake_timeout")? {
        opts.handshake_timeout = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "max_pending_handshakes")? {
        opts.max_pending_handshakes = v;
    }
    Ok(())
}

/// Message size limits, buffers, framing thresholds, and delivery flags.
fn apply_transport_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    if let Some(v) = get_opt_usize(hash, "max_message_size")? {
        opts.max_message_size = Some(v);
    }
    if let Some(v) = get_opt_i64(hash, "max_message_parts")? {
        opts.max_message_parts = limit_from_i64(v);
    }
    if let Some(v) = get_opt_usize(hash, "sndbuf")? {
        opts.send_buffer_size = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "rcvbuf")? {
        opts.recv_buffer_size = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "large_message_threshold")? {
        opts.large_message_threshold = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "arena_threshold")? {
        opts.arena_threshold = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "transmit_slot_cap")? {
        opts.transmit_slot_cap = Some(v);
    }
    if let Some(v) = get_opt_bool(hash, "xpub_nodrop")? {
        opts.xpub_nodrop = v;
    }
    if let Some(v) = get_opt_bool(hash, "xpub_verbose")? {
        opts.xpub_verbose = v;
    }
    if let Some(v) = get_opt_bool(hash, "xpub_verboser")? {
        opts.xpub_verboser = v;
    }
    if let Some(v) = get_opt_i64(hash, "max_peer_subscriptions")? {
        opts.max_peer_subscriptions = limit_from_i64(v);
    }
    if let Some(v) = get_opt_bool(hash, "reconnect_stop_conn_refused")? {
        opts.reconnect_stop_conn_refused = v;
    }
    Ok(())
}

/// TCP keepalive. `tcp_keepalive` true turns it on, false off, and nil
/// leaves the OS default. The timing knobs count only when it is on; unset
/// ones take Linux's defaults.
fn apply_keepalive_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    let idle = get_keepalive_knob(hash, "tcp_keepalive_idle")?;
    let interval = get_keepalive_knob(hash, "tcp_keepalive_interval")?;
    let count = get_keepalive_knob(hash, "tcp_keepalive_count")?;

    opts.tcp_keepalive = match get_opt_bool(hash, "tcp_keepalive")? {
        None => KeepAlive::Default,
        Some(false) => KeepAlive::Disabled,
        Some(true) => KeepAlive::Enabled {
            idle: Duration::from_secs(idle.unwrap_or(KEEPALIVE_IDLE).into()),
            intvl: Duration::from_secs(interval.unwrap_or(KEEPALIVE_INTERVAL).into()),
            cnt: count.unwrap_or(KEEPALIVE_COUNT),
        },
    };
    Ok(())
}

/// Compression dictionary, training, level, and offload.
fn apply_compression_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    if let Some(v) = get_opt_bytes(hash, "compression_dict")? {
        opts.compression_dict = (!v.is_empty()).then(|| Bytes::from(v));
    }
    if let Some(v) = get_opt_bool(hash, "compression_auto_train")? {
        opts.compression_auto_train = v;
    }
    if let Some(v) = get_opt_usize(hash, "compression_threshold")? {
        opts.compression_threshold = Some(v);
    }
    if let Some(v) = get_opt_i64(hash, "compression_level")? {
        opts.compression_level =
            Some(i32::try_from(v).map_err(|_| RubyErr::arg("compression_level must fit in i32"))?);
    }
    if let Some(v) = get_opt_usize(hash, "compression_dict_capacity")? {
        opts.compression_dict_capacity = Some(v);
    }
    if let Some(v) = get_opt_usize(hash, "max_recv_dict_size")? {
        opts.max_recv_dict_size = Some(v);
    }
    if let Some(v) = get_opt_i64(hash, "compression_offload_threshold")? {
        // Negative disables offload.
        opts.compression_offload_threshold = limit_from_i64(v);
    }
    Ok(())
}

/// Mute and reconnect policies.
fn apply_policy_options(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    if let Some(v) = get_opt_string(hash, "on_mute")? {
        opts.on_mute = match v.as_str() {
            "drop_newest" | "drop" => omq_tokio::OnMute::DropNewest,
            "drop_oldest" => omq_tokio::OnMute::DropOldest,
            "block" => omq_tokio::OnMute::Block,
            _ => {
                return Err(RubyErr::arg(
                    "on_mute must be :block, :drop_newest, or :drop_oldest",
                ));
            }
        };
    }

    if let Some(v) = get_opt_f64(hash, "reconnect_interval")? {
        opts.reconnect = omq_proto::options::ReconnectPolicy::Fixed(duration_from_seconds(
            "reconnect_interval",
            v,
        )?);
    }
    if let Some(min) = get_opt_f64(hash, "reconnect_interval_min")? {
        let max = get_opt_f64(hash, "reconnect_interval_max")?.unwrap_or(min * 16.0);
        opts.reconnect = omq_proto::options::ReconnectPolicy::Exponential {
            min: duration_from_seconds("reconnect_interval min", min)?,
            max: duration_from_seconds("reconnect_interval max", max)?,
        };
    }
    Ok(())
}

/// Explicit `mechanism_type`, or one inferred from CURVE or PLAIN keys.
/// CURVE wins when both kinds of keys are present.
fn mechanism_type(hash: VALUE) -> RbResult<Option<String>> {
    if let Some(mechanism_type) = get_opt_string(hash, "mechanism_type")? {
        return Ok(Some(mechanism_type));
    }

    let curve = option_present(
        hash,
        &[
            "curve_server",
            "curve_publickey",
            "curve_public_key",
            "curve_secretkey",
            "curve_secret_key",
            "curve_serverkey",
            "curve_server_key",
        ],
    )?;
    let plain = option_present(hash, &["plain_server", "plain_username", "plain_password"])?;

    Ok(if curve {
        Some("curve".to_owned())
    } else if plain {
        Some("plain".to_owned())
    } else {
        None
    })
}

fn apply_mechanism(hash: VALUE, mech_type: &str, opts: &mut omq_tokio::Options) -> RbResult<()> {
    match mech_type {
        "null" => {}

        #[cfg(feature = "curve")]
        "curve" => apply_curve_mechanism(hash, opts)?,

        #[cfg(feature = "plain")]
        "plain" => {
            if get_opt_bool_alias(hash, &["plain_server", "mechanism_server"])?.unwrap_or(false) {
                // Fail closed until an authenticator is installed on the socket.
                opts.mechanism = omq_proto::MechanismSetup::PlainServer {
                    authenticator: omq_proto::Authenticator::new(|_| false),
                };
            } else {
                let username =
                    get_opt_string_alias(hash, &["plain_username", "mechanism_username"])?
                        .ok_or_else(|| RubyErr::arg("PLAIN client requires plain_username"))?;
                let password =
                    get_opt_string_alias(hash, &["plain_password", "mechanism_password"])?
                        .ok_or_else(|| RubyErr::arg("PLAIN client requires plain_password"))?;
                opts.mechanism = omq_proto::MechanismSetup::PlainClient { username, password };
            }
        }

        _ => return Err(RubyErr::arg(format!("unknown mechanism_type: {mech_type}"))),
    }
    Ok(())
}

#[cfg(feature = "curve")]
fn apply_curve_mechanism(hash: VALUE, opts: &mut omq_tokio::Options) -> RbResult<()> {
    let is_server =
        get_opt_bool_alias(hash, &["curve_server", "mechanism_server"])?.unwrap_or(false);
    let pub_key = get_opt_bytes_alias(
        hash,
        &[
            "curve_publickey",
            "curve_public_key",
            "mechanism_public_key",
        ],
    )?;
    let sec_key = get_opt_bytes_alias(
        hash,
        &[
            "curve_secretkey",
            "curve_secret_key",
            "mechanism_secret_key",
        ],
    )?;

    if is_server {
        let public = parse_curve_public_key(
            &pub_key.ok_or_else(|| RubyErr::arg("CURVE server requires curve_publickey"))?,
            "curve_publickey",
        )?;
        let secret = curve_secret_key(
            &sec_key.ok_or_else(|| RubyErr::arg("CURVE server requires curve_secretkey"))?,
            "curve_secretkey",
        )?;
        opts.mechanism = omq_proto::MechanismSetup::CurveServer {
            our_keypair: omq_proto::CurveKeypair { public, secret },
            options: omq_proto::CurveServerOptions::default(),
        };
        return Ok(());
    }

    let server_key = get_opt_bytes_alias(
        hash,
        &[
            "curve_serverkey",
            "curve_server_key",
            "mechanism_server_key",
        ],
    )?;
    let public = parse_curve_public_key(
        &pub_key.ok_or_else(|| RubyErr::arg("CURVE client requires curve_publickey"))?,
        "curve_publickey",
    )?;
    let secret = curve_secret_key(
        &sec_key.ok_or_else(|| RubyErr::arg("CURVE client requires curve_secretkey"))?,
        "curve_secretkey",
    )?;
    let server_public = parse_curve_public_key(
        &server_key.ok_or_else(|| RubyErr::arg("CURVE client requires curve_serverkey"))?,
        "curve_serverkey",
    )?;
    opts.mechanism = omq_proto::MechanismSetup::CurveClient {
        our_keypair: omq_proto::CurveKeypair { public, secret },
        server_public,
    };
    Ok(())
}

#[cfg(feature = "curve")]
pub(crate) fn parse_curve_public_key(
    bytes: &[u8],
    label: &str,
) -> RbResult<omq_proto::CurvePublicKey> {
    if let Ok(raw) = <[u8; 32]>::try_from(bytes) {
        return Ok(omq_proto::CurvePublicKey::from_bytes(raw));
    }
    let z85 = std::str::from_utf8(bytes)
        .map_err(|_| RubyErr::arg(format!("{label} must be raw bytes or Z85 ASCII")))?;
    omq_proto::CurvePublicKey::from_z85(z85)
        .map_err(|error| RubyErr::arg(format!("invalid {label}: {error}")))
}

#[cfg(feature = "curve")]
fn curve_secret_key(bytes: &[u8], label: &str) -> RbResult<omq_proto::CurveSecretKey> {
    if let Ok(raw) = <[u8; 32]>::try_from(bytes) {
        return Ok(omq_proto::CurveSecretKey::from_bytes(raw));
    }
    let z85 = std::str::from_utf8(bytes)
        .map_err(|_| RubyErr::arg(format!("{label} must be raw bytes or Z85 ASCII")))?;
    omq_proto::CurveSecretKey::from_z85(z85)
        .map_err(|error| RubyErr::arg(format!("invalid {label}: {error}")))
}

fn option_present(hash: VALUE, keys: &[&str]) -> RbResult<bool> {
    for key in keys {
        if rb::hash_get(hash, key)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn get_opt_bytes_alias(hash: VALUE, keys: &[&str]) -> RbResult<Option<Vec<u8>>> {
    for key in keys {
        if rb::hash_get(hash, key)?.is_some() {
            return get_opt_bytes(hash, key);
        }
    }
    Ok(None)
}

fn get_opt_string_alias(hash: VALUE, keys: &[&str]) -> RbResult<Option<String>> {
    for key in keys {
        if rb::hash_get(hash, key)?.is_some() {
            return get_opt_string(hash, key);
        }
    }
    Ok(None)
}

fn get_opt_bool_alias(hash: VALUE, keys: &[&str]) -> RbResult<Option<bool>> {
    for key in keys {
        if rb::hash_get(hash, key)?.is_some() {
            return get_opt_bool(hash, key);
        }
    }
    Ok(None)
}

fn get_opt_bytes(hash: VALUE, key: &str) -> RbResult<Option<Vec<u8>>> {
    match rb::hash_get(hash, key)? {
        Some(v) if v == rb::qnil() => Ok(None),
        Some(v) => Ok(Some(rb::value_to_bytes(v)?)),
        None => Ok(None),
    }
}

fn get_opt_string(hash: VALUE, key: &str) -> RbResult<Option<String>> {
    match rb::hash_get(hash, key)? {
        Some(v) if v == rb::qnil() => Ok(None),
        Some(v) => Ok(Some(rb::value_to_string(v)?)),
        None => Ok(None),
    }
}

fn get_opt_i64(hash: VALUE, key: &str) -> RbResult<Option<i64>> {
    match rb::hash_get(hash, key)? {
        Some(v) if v == rb::qnil() => Ok(None),
        Some(v) => Ok(Some(rb::value_to_i64(v)?)),
        None => Ok(None),
    }
}

fn get_opt_f64(hash: VALUE, key: &str) -> RbResult<Option<f64>> {
    match rb::hash_get(hash, key)? {
        Some(v) if v == rb::qnil() => Ok(None),
        Some(v) => Ok(Some(rb::value_to_f64(v)?)),
        None => Ok(None),
    }
}

fn get_opt_usize(hash: VALUE, key: &str) -> RbResult<Option<usize>> {
    let Some(v) = get_opt_i64(hash, key)? else {
        return Ok(None);
    };

    usize::try_from(v)
        .map(Some)
        .map_err(|_| RubyErr::arg(format!("{key} must be non-negative")))
}

/// A limit that is on by default. A negative value turns it off.
fn limit_from_i64(value: i64) -> Option<usize> {
    if value < 0 {
        None
    } else {
        Some(value as usize)
    }
}

fn get_opt_u32(hash: VALUE, key: &str) -> RbResult<Option<u32>> {
    let Some(v) = get_opt_i64(hash, key)? else {
        return Ok(None);
    };

    u32::try_from(v)
        .map(Some)
        .map_err(|_| RubyErr::arg(format!("{key} must fit in a 32-bit unsigned integer")))
}

/// A keepalive time in whole seconds or a probe count, at least 1.
fn get_keepalive_knob(hash: VALUE, key: &str) -> RbResult<Option<u32>> {
    match get_opt_u32(hash, key)? {
        Some(0) => Err(RubyErr::arg(format!("{key} must be at least 1"))),
        value => Ok(value),
    }
}

fn get_rate_limit(hash: VALUE, key: &str) -> RbResult<Option<omq_proto::MessageRateLimit>> {
    let Some(value) = rb::hash_get(hash, key)? else {
        return Ok(None);
    };
    if value == rb::qnil() {
        return Ok(None);
    }
    rb::check_hash(value)?;

    let rate = get_opt_u32(value, "messages_per_second")?
        .or(get_opt_u32(value, "rate")?)
        .ok_or_else(|| RubyErr::arg(format!("{key} requires :messages_per_second")))?;
    let burst = get_opt_u32(value, "burst")?
        .ok_or_else(|| RubyErr::arg(format!("{key} requires :burst")))?;
    Ok(Some(omq_proto::MessageRateLimit::new(rate, burst)))
}

fn get_opt_bool(hash: VALUE, key: &str) -> RbResult<Option<bool>> {
    match rb::hash_get(hash, key)? {
        Some(v) if v == rb::qnil() => Ok(None),
        Some(v) => Ok(Some(rb::value_to_bool(v)?)),
        None => Ok(None),
    }
}

fn get_opt_duration(hash: VALUE, key: &str) -> RbResult<Option<Duration>> {
    match get_opt_f64(hash, key)? {
        Some(v) => Ok(Some(duration_from_seconds(key, v)?)),
        None => Ok(None),
    }
}

fn duration_from_seconds(label: &str, value: f64) -> RbResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| RubyErr::arg(format!("{label} must be finite and non-negative")))
}
