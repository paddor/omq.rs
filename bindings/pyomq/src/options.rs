//! setsockopt / getsockopt dispatch.
//!
//! For options that map directly onto `omq_proto::Options`, we route
//! through the per-socket overlay and apply the change to the live
//! `Options` snapshot the backend's Socket holds. For wrapper-only
//! options (RCVTIMEO, SNDTIMEO, RCVMORE), we keep state in the overlay
//! itself.

use std::time::Duration;

use bytes::Bytes;
use omq_proto::options::{KeepAlive, OnMute, ReconnectPolicy, RouterHandover};
use omq_proto::proto::Command;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyInt};

/// Helper: turn an `i64` into a `Bound<PyAny>` for `getsockopt` returns.
pub(crate) fn int_to_bound(py: Python<'_>, v: i64) -> Bound<'_, PyAny> {
    // This conversion cannot fail,
    // since `v` is a valid `i64` and `PyLong` can represent any `i64`.
    v.into_pyobject(py).unwrap().into_any()
}

use crate::constants;
use crate::error::{map_err, not_implemented};
use omq_tokio as backend;
use omq_tokio::SocketType;

#[cfg(feature = "quic")]
mod quic;

const ZSTD_LEVEL_MIN: i32 = -7;
const ZSTD_LEVEL_MAX: i32 = 4;
/// HWM of a socket that never set one, as in pyzmq.
const DEFAULT_HWM: u32 = 1000;
/// Default `OMQ_MAX_MESSAGE_PARTS`. pyzmq has no part limit, so this is far
/// above the omq-tokio default, as in omq-libzmq.
const DEFAULT_MAX_MESSAGE_PARTS: usize = 65_536;

#[cfg(feature = "curve")]
fn bad_key(name: &str) -> PyErr {
    pyo3::exceptions::PyValueError::new_err(format!("invalid {name}"))
}

#[cfg(feature = "curve")]
fn bad_key_detail(name: &str, e: &dyn std::fmt::Display) -> PyErr {
    pyo3::exceptions::PyValueError::new_err(format!("invalid {name}: {e}"))
}

/// Wrapper-only state that doesn't live on `Options`.
#[derive(Clone, Debug)]
pub struct Overlay {
    pub rcvtimeo: Option<Duration>,
    pub sndtimeo: Option<Duration>,
    pub linger: Option<Duration>,
    pub send_hwm: Option<u32>,
    pub recv_hwm: Option<u32>,
    pub identity: Bytes,
    pub keepalive: KeepAlive,
    pub keepalive_idle: Option<Duration>,
    pub keepalive_intvl: Option<Duration>,
    pub keepalive_cnt: Option<u32>,
    pub tcp_user_timeout: Option<Duration>,
    pub max_message_size: Option<usize>,
    pub max_message_parts: Option<usize>,
    pub max_peer_subscriptions: Option<usize>,
    pub router_mandatory: bool,
    pub router_handover: bool,
    pub probe_router: bool,
    /// The next three do not live on `Options`: see `apply_rules()`.
    pub immediate: bool,
    pub req_relaxed: bool,
    pub req_correlate: bool,
    pub backlog: u32,
    pub heartbeat_ivl: Option<Duration>,
    pub heartbeat_ttl: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub handshake_ivl: Option<Duration>,
    pub conflate: bool,
    pub xpub_verbose: bool,
    pub xpub_verboser: bool,
    pub reconnect_ivl: Option<Duration>,
    pub reconnect_ivl_max: Option<Duration>,
    pub send_buffer_size: Option<usize>,
    pub recv_buffer_size: Option<usize>,
    pub plain_server: bool,
    pub plain_username: Option<String>,
    pub plain_password: Option<String>,
    #[cfg(feature = "plain")]
    pub plain_authenticator: Option<crate::auth::PlainAuthenticator>,
    pub curve_server: bool,
    pub curve_publickey: Option<Vec<u8>>,
    pub curve_secretkey: Option<Vec<u8>>,
    pub curve_serverkey: Option<Vec<u8>>,
    #[cfg(feature = "curve")]
    pub curve_authenticator: Option<crate::auth::CurveAuthenticator>,
    pub on_mute: OnMute,
    pub compression_level: Option<i32>,
    pub compression_dict: Option<Bytes>,
    pub compression_auto_train: bool,
    pub reconnect_stop: i32,
    pub ip_allowlist: Option<omq_proto::IpAllowlist>,
    /// RFC 27 domain passed to a `pyomq.auth` authenticator.
    pub zap_domain: Bytes,
    pub zap_authenticator: Option<crate::auth::ZapAuthenticator>,
    #[cfg(feature = "quic")]
    pub quic: omq_proto::options::QuicOptions,
}

impl Default for Overlay {
    fn default() -> Self {
        Self {
            rcvtimeo: None,
            sndtimeo: None,
            linger: None,
            send_hwm: None,
            recv_hwm: None,
            identity: Bytes::new(),
            keepalive: KeepAlive::Default,
            keepalive_idle: None,
            keepalive_intvl: None,
            keepalive_cnt: None,
            tcp_user_timeout: None,
            max_message_size: None,
            max_message_parts: Some(DEFAULT_MAX_MESSAGE_PARTS),
            max_peer_subscriptions: Some(omq_proto::options::DEFAULT_MAX_PEER_SUBSCRIPTIONS),
            router_mandatory: false,
            router_handover: true,
            probe_router: false,
            immediate: false,
            req_relaxed: false,
            req_correlate: false,
            backlog: omq_proto::options::DEFAULT_BACKLOG,
            heartbeat_ivl: None,
            heartbeat_ttl: None,
            heartbeat_timeout: None,
            handshake_ivl: Some(omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT),
            conflate: false,
            xpub_verbose: false,
            xpub_verboser: false,
            reconnect_ivl: None,
            reconnect_ivl_max: None,
            send_buffer_size: None,
            recv_buffer_size: None,
            plain_server: false,
            plain_username: None,
            plain_password: None,
            #[cfg(feature = "plain")]
            plain_authenticator: None,
            curve_server: false,
            curve_publickey: None,
            curve_secretkey: None,
            curve_serverkey: None,
            #[cfg(feature = "curve")]
            curve_authenticator: None,
            on_mute: OnMute::Block,
            compression_level: None,
            compression_dict: None,
            compression_auto_train: false,
            reconnect_stop: 0,
            ip_allowlist: None,
            zap_domain: Bytes::new(),
            zap_authenticator: None,
            #[cfg(feature = "quic")]
            quic: Default::default(),
        }
    }
}

/// The options a new socket starts from: omq-tokio defaults with pyzmq's
/// limits.
pub fn socket_defaults(socket_type: SocketType) -> backend::Options {
    // As in libzmq. Nobody misses the subscriptions of a closed socket.
    let linger = match socket_type {
        SocketType::Sub | SocketType::XSub | SocketType::Dish => Some(Duration::ZERO),
        _ => None,
    };
    backend::Options {
        linger,
        ..backend::Options::default()
    }
    .max_message_parts(Some(DEFAULT_MAX_MESSAGE_PARTS))
}

impl Overlay {
    /// Materialize an `backend::Options` from the overlay. Used
    /// when the underlying Socket is first built.
    pub fn to_options(&self) -> PyResult<backend::Options> {
        #[allow(unused_mut)]
        let mut opts = backend::Options {
            send_hwm: self.send_hwm.unwrap_or(DEFAULT_HWM),
            recv_hwm: self.recv_hwm.unwrap_or(DEFAULT_HWM),
            linger: self.linger,
            identity: self.identity.clone(),
            max_message_size: self.max_message_size,
            max_message_parts: self.max_message_parts,
            max_peer_subscriptions: self.max_peer_subscriptions,
            router_mandatory: self.router_mandatory,
            // As in omq-libzmq, one identity never takes over another's peer.
            router_handover: if self.router_handover {
                RouterHandover::SamePrincipal
            } else {
                RouterHandover::Reject
            },
            probe_router: self.probe_router,
            backlog: self.backlog,
            heartbeat_interval: self.heartbeat_ivl,
            heartbeat_ttl: self.heartbeat_ttl,
            heartbeat_timeout: self.heartbeat_timeout,
            handshake_timeout: self.handshake_ivl,
            conflate: self.conflate,
            xpub_verbose: self.xpub_verbose,
            xpub_verboser: self.xpub_verboser,
            tcp_keepalive: self.keepalive,
            tcp_user_timeout: self.tcp_user_timeout,
            send_buffer_size: self.send_buffer_size,
            recv_buffer_size: self.recv_buffer_size,
            reconnect: match (self.reconnect_ivl, self.reconnect_ivl_max) {
                (None, _) => ReconnectPolicy::Disabled,
                // libzmq: a zero maximum turns exponential backoff off.
                (Some(min), None | Some(Duration::ZERO)) => ReconnectPolicy::Fixed(min),
                (Some(min), Some(max)) => ReconnectPolicy::Exponential { min, max },
            },
            on_mute: self.on_mute,
            compression_level: self.compression_level,
            compression_dict: self.compression_dict.clone(),
            compression_auto_train: self.compression_auto_train,
            arena_threshold: Some(64 * 1024),
            transmit_slot_cap: None,
            reconnect_stop_conn_refused: (self.reconnect_stop & 1) != 0,
            ip_allowlist: self.ip_allowlist.clone(),
            #[cfg(feature = "quic")]
            quic: self.quic.clone(),
            libzmq: omq_proto::options::LibzmqOptions {
                limits_each_frame: true,
                ..Default::default()
            },
            ..Default::default()
        };
        #[cfg(feature = "plain")]
        if self.plain_server {
            let authenticator = match (&self.plain_authenticator, &self.zap_authenticator) {
                (Some(policy), _) => crate::auth::build_plain_authenticator(policy),
                (None, Some(zap)) => {
                    crate::auth::build_zap_authenticator(zap, "PLAIN", &self.zap_domain)
                }
                (None, None) => {
                    return Err(pyo3::exceptions::PyValueError::new_err(concat!(
                        "PLAIN server requires explicit authentication via ",
                        "set_plain_auth or a pyomq.auth authenticator",
                    )));
                }
            };
            opts.mechanism = backend::MechanismSetup::PlainServer { authenticator };
        } else if self.plain_username.is_some() || self.plain_password.is_some() {
            // Like libzmq, either credential selects PLAIN. Never fall back
            // to NULL when only one was set.
            opts = opts.plain_client(
                self.plain_username.clone().unwrap_or_default(),
                self.plain_password.clone().unwrap_or_default(),
            );
        }
        #[cfg(not(feature = "plain"))]
        if self.plain_server || self.plain_username.is_some() || self.plain_password.is_some() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "PLAIN support is not enabled",
            ));
        }
        #[cfg(feature = "curve")]
        if self.curve_server {
            let sk = self.curve_secretkey.as_ref().ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err("CURVE server requires CURVE_SECRETKEY")
            })?;
            let sk_str = std::str::from_utf8(sk).map_err(|_| bad_key("CURVE_SECRETKEY"))?;
            let secret = backend::CurveSecretKey::from_z85(sk_str)
                .map_err(|e| bad_key_detail("CURVE_SECRETKEY", &e))?;
            let public = match &self.curve_publickey {
                Some(pk) => {
                    let pk_str = std::str::from_utf8(pk).map_err(|_| bad_key("CURVE_PUBLICKEY"))?;
                    backend::CurvePublicKey::from_z85(pk_str)
                        .map_err(|e| bad_key_detail("CURVE_PUBLICKEY", &e))?
                }
                None => secret.derive_public(),
            };
            let keypair = backend::CurveKeypair { public, secret };
            let mut curve_options = backend::CurveServerOptions::default();
            curve_options.authenticator = self
                .curve_authenticator
                .as_ref()
                .map(crate::auth::build_authenticator)
                .or_else(|| {
                    self.zap_authenticator.as_ref().map(|zap| {
                        crate::auth::build_zap_authenticator(zap, "CURVE", &self.zap_domain)
                    })
                });
            opts = opts.curve_server_with_options(keypair, curve_options);
        } else if self.curve_publickey.is_some()
            || self.curve_secretkey.is_some()
            || self.curve_serverkey.is_some()
        {
            // Any CURVE key selects CURVE. A partial client setup is an
            // error, never a silent fallback to NULL.
            let (Some(pk), Some(sk), Some(svk)) = (
                &self.curve_publickey,
                &self.curve_secretkey,
                &self.curve_serverkey,
            ) else {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "CURVE client requires CURVE_PUBLICKEY, CURVE_SECRETKEY, and CURVE_SERVERKEY",
                ));
            };
            let pk_str = std::str::from_utf8(pk).map_err(|_| bad_key("CURVE_PUBLICKEY"))?;
            let sk_str = std::str::from_utf8(sk).map_err(|_| bad_key("CURVE_SECRETKEY"))?;
            let svk_str = std::str::from_utf8(svk).map_err(|_| bad_key("CURVE_SERVERKEY"))?;
            let public = backend::CurvePublicKey::from_z85(pk_str)
                .map_err(|e| bad_key_detail("CURVE_PUBLICKEY", &e))?;
            let secret = backend::CurveSecretKey::from_z85(sk_str)
                .map_err(|e| bad_key_detail("CURVE_SECRETKEY", &e))?;
            let server_public = backend::CurvePublicKey::from_z85(svk_str)
                .map_err(|e| bad_key_detail("CURVE_SERVERKEY", &e))?;
            let keypair = backend::CurveKeypair { public, secret };
            opts = opts.curve_client(keypair, server_public);
        }
        #[cfg(not(feature = "curve"))]
        if self.curve_server
            || self.curve_publickey.is_some()
            || self.curve_secretkey.is_some()
            || self.curve_serverkey.is_some()
        {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "CURVE support is not enabled",
            ));
        }
        // Like libzmq, NULL asks the ZAP handler only with a ZAP domain.
        if let Some(zap) = &self.zap_authenticator
            && !self.zap_domain.is_empty()
            && matches!(opts.mechanism, backend::MechanismSetup::Null)
        {
            opts.mechanism = backend::MechanismSetup::NullServer {
                authenticator: crate::auth::build_zap_authenticator(zap, "NULL", &self.zap_domain),
            };
        }
        opts.validate()
            .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))?;
        Ok(opts)
    }

    /// `NULL`, `PLAIN` or `CURVE`, as `to_options()` chooses.
    fn mechanism(&self) -> i64 {
        let curve = self.curve_server
            || self.curve_publickey.is_some()
            || self.curve_secretkey.is_some()
            || self.curve_serverkey.is_some();
        let plain =
            self.plain_server || self.plain_username.is_some() || self.plain_password.is_some();
        match (curve, plain) {
            (true, _) => 2,
            (false, true) => 1,
            (false, false) => 0,
        }
    }

    pub fn from_options(o: &backend::Options) -> Self {
        let (keepalive_idle, keepalive_intvl, keepalive_cnt) = keepalive_knobs(o.tcp_keepalive);
        Self {
            rcvtimeo: None,
            sndtimeo: None,
            linger: o.linger,
            send_hwm: Some(o.send_hwm),
            recv_hwm: Some(o.recv_hwm),
            identity: o.identity.clone(),
            keepalive: o.tcp_keepalive,
            keepalive_idle,
            keepalive_intvl,
            keepalive_cnt,
            tcp_user_timeout: o.tcp_user_timeout,
            max_message_size: o.max_message_size,
            max_message_parts: o.max_message_parts,
            max_peer_subscriptions: o.max_peer_subscriptions,
            router_mandatory: o.router_mandatory,
            router_handover: o.router_handover != RouterHandover::Reject,
            probe_router: o.probe_router,
            immediate: false,
            req_relaxed: false,
            req_correlate: false,
            backlog: o.backlog,
            heartbeat_ivl: o.heartbeat_interval,
            heartbeat_ttl: o.heartbeat_ttl,
            heartbeat_timeout: o.heartbeat_timeout,
            handshake_ivl: o.handshake_timeout,
            conflate: o.conflate,
            xpub_verbose: o.xpub_verbose,
            xpub_verboser: o.xpub_verboser,
            reconnect_ivl: match o.reconnect {
                ReconnectPolicy::Fixed(d) => Some(d),
                ReconnectPolicy::Exponential { min, .. } => Some(min),
                ReconnectPolicy::Disabled => None,
                _ => unreachable!(),
            },
            reconnect_ivl_max: match o.reconnect {
                ReconnectPolicy::Exponential { max, .. } => Some(max),
                _ => None,
            },
            send_buffer_size: o.send_buffer_size,
            recv_buffer_size: o.recv_buffer_size,
            plain_server: false,
            plain_username: None,
            plain_password: None,
            #[cfg(feature = "plain")]
            plain_authenticator: None,
            curve_server: false,
            curve_publickey: None,
            curve_secretkey: None,
            curve_serverkey: None,
            #[cfg(feature = "curve")]
            curve_authenticator: None,
            on_mute: o.on_mute,
            compression_level: o.compression_level,
            compression_dict: o.compression_dict.clone(),
            compression_auto_train: o.compression_auto_train,
            reconnect_stop: i32::from(o.reconnect_stop_conn_refused),
            ip_allowlist: o.ip_allowlist.clone(),
            zap_domain: Bytes::new(),
            zap_authenticator: None,
            #[cfg(feature = "quic")]
            quic: o.quic.clone(),
        }
    }
}

/// Parse `set_ip_allowlist` input: `None`, or an iterable of IP strings.
/// The whole list is checked before anything changes.
pub(crate) fn parse_ip_allowlist(
    addresses: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<omq_proto::IpAllowlist>> {
    let Some(addresses) = addresses else {
        return Ok(None);
    };

    let type_error = || {
        pyo3::exceptions::PyTypeError::new_err(
            "set_ip_allowlist expects an iterable of IP address strings or None",
        )
    };
    // A bare string is iterable too; its characters are not addresses.
    if addresses.is_instance_of::<pyo3::types::PyString>() || addresses.is_instance_of::<PyBytes>()
    {
        return Err(type_error());
    }

    let entries: Vec<String> = addresses
        .try_iter()
        .and_then(|items| items.map(|item| item?.extract()).collect())
        .map_err(|_| type_error())?;

    omq_proto::IpAllowlist::try_from(entries.as_slice())
        .map(Some)
        .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))
}

pub(crate) fn duration_from_millis(value: i64) -> Option<Duration> {
    match value {
        v if v < 0 => None,
        v => Some(Duration::from_millis(v as u64)),
    }
}

fn as_ms(d: Option<Duration>) -> i64 {
    match d {
        Some(d) => d.as_millis().min(i64::MAX as u128) as i64,
        None => -1,
    }
}

/// Limit options: a negative value means no limit.
fn parse_limit(value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    Ok(match value.extract::<i64>()? {
        v if v < 0 => None,
        v => Some(v as usize),
    })
}

fn limit_as_i64(limit: Option<usize>) -> i64 {
    limit.map_or(-1, |n| n as i64)
}

fn parse_hwm(value: &Bound<'_, PyAny>) -> PyResult<Option<u32>> {
    match value.extract::<i64>()? {
        n if n < 0 => Err(pyo3::exceptions::PyValueError::new_err(
            "HWM must be non-negative",
        )),
        n if n > u32::MAX as i64 => Err(pyo3::exceptions::PyValueError::new_err(
            "HWM exceeds u32::MAX",
        )),
        n => Ok(Some(n as u32)),
    }
}

pub fn setsockopt(
    sock: &crate::socket::SocketInner,
    py: Python<'_>,
    option: i32,
    value: &Bound<'_, PyAny>,
) -> PyResult<()> {
    // `__index__()` may run Python code. That lets other threads run, and they
    // must not find the overlay locked.
    let index = (!value.is_instance_of::<PyInt>())
        .then(|| value.call_method0("__index__").ok())
        .flatten();
    let value = index.as_ref().unwrap_or(value);
    #[cfg(feature = "quic")]
    if quic::is_option(option) {
        return quic::set(sock, option, value);
    }
    let mut ov = sock.overlay.lock().unwrap();
    match option {
        constants::LINGER => {
            ov.linger = duration_from_millis(value.extract::<i64>()?);
        }
        constants::SNDHWM => {
            ov.send_hwm = parse_hwm(value)?;
        }
        constants::RCVHWM => {
            ov.recv_hwm = parse_hwm(value)?;
        }
        constants::IDENTITY => {
            let v: &[u8] = value.extract()?;
            if v.len() > 255 || v.first() == Some(&0) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "IDENTITY must be at most 255 bytes and must not start with NUL",
                ));
            }
            ov.identity = Bytes::copy_from_slice(v);
        }
        // Only AsyncSocket gets here: Socket::setsockopt handles its own.
        constants::SUBSCRIBE | constants::UNSUBSCRIBE => {
            let prefix = Bytes::copy_from_slice(value.extract()?);
            drop(ov);
            let change = if option == constants::SUBSCRIBE {
                Command::Subscribe(prefix)
            } else {
                Command::Cancel(prefix)
            };
            return sock.change_topics(py, change);
        }
        constants::RCVTIMEO => {
            ov.rcvtimeo = duration_from_millis(value.extract::<i64>()?);
        }
        constants::SNDTIMEO => {
            ov.sndtimeo = duration_from_millis(value.extract::<i64>()?);
        }
        constants::ROUTER_MANDATORY => {
            ov.router_mandatory = value.extract::<i64>()? != 0;
        }
        constants::ROUTER_HANDOVER => {
            ov.router_handover = value.extract::<i64>()? != 0;
        }
        constants::PROBE_ROUTER => {
            ov.probe_router = value.extract::<i64>()? != 0;
        }
        constants::IMMEDIATE | constants::REQ_RELAXED | constants::REQ_CORRELATE => {
            let enabled = value.extract::<i64>()? != 0;
            match option {
                constants::IMMEDIATE => ov.immediate = enabled,
                constants::REQ_RELAXED => ov.req_relaxed = enabled,
                _ => ov.req_correlate = enabled,
            }
            drop(ov);
            // Another thread can hold a lock of the socket and wait for the GIL.
            py.detach(|| sock.apply_rules_to_backends());
        }
        constants::BACKLOG => {
            ov.backlog = u32::try_from(value.extract::<i64>()?).map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("BACKLOG must be in 0..=u32::MAX")
            })?;
        }
        constants::MAXMSGSIZE => {
            ov.max_message_size = parse_limit(value)?;
        }
        constants::OMQ_MAX_MESSAGE_PARTS => {
            let parts = parse_limit(value)?;
            if parts == Some(0) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "OMQ_MAX_MESSAGE_PARTS must be positive, or -1 for no limit",
                ));
            }
            ov.max_message_parts = parts;
        }
        constants::OMQ_MAX_PEER_SUBSCRIPTIONS => {
            ov.max_peer_subscriptions = parse_limit(value)?;
        }
        constants::RECONNECT_IVL => {
            ov.reconnect_ivl = duration_from_millis(value.extract::<i64>()?);
        }
        constants::RECONNECT_IVL_MAX => {
            ov.reconnect_ivl_max = duration_from_millis(value.extract::<i64>()?);
        }
        constants::HEARTBEAT_IVL => {
            ov.heartbeat_ivl = duration_from_millis(value.extract::<i64>()?);
        }
        constants::HEARTBEAT_TTL => {
            ov.heartbeat_ttl = duration_from_millis(value.extract::<i64>()?);
        }
        constants::HEARTBEAT_TIMEOUT => {
            ov.heartbeat_timeout = duration_from_millis(value.extract::<i64>()?);
        }
        constants::HANDSHAKE_IVL => {
            ov.handshake_ivl = duration_from_millis(value.extract::<i64>()?);
        }
        constants::CONFLATE => {
            ov.conflate = value.extract::<i64>()? != 0;
        }
        // As in libzmq: VERBOSE reports every subscribe and clears
        // VERBOSER; VERBOSER reports every subscribe and cancel.
        constants::XPUB_VERBOSE => {
            ov.xpub_verbose = value.extract::<i64>()? != 0;
            ov.xpub_verboser = false;
        }
        constants::XPUB_VERBOSER => {
            ov.xpub_verbose = value.extract::<i64>()? != 0;
            ov.xpub_verboser = ov.xpub_verbose;
        }
        // TCP keepalive (group C, the only one in v0.1). As in libzmq, the
        // knobs apply only while TCP_KEEPALIVE is 1; unset ones keep the OS
        // defaults.
        constants::TCP_KEEPALIVE => {
            ov.keepalive = match value.extract::<i64>()? {
                -1 => KeepAlive::Default,
                0 => KeepAlive::Disabled,
                _ => KeepAlive::Enabled {
                    idle: None,
                    intvl: None,
                    cnt: None,
                },
            };
            refresh_keepalive(&mut ov);
        }
        constants::TCP_KEEPALIVE_IDLE => {
            ov.keepalive_idle = match value.extract::<i64>()? {
                v if v < 0 => None,
                v => Some(Duration::from_secs(v as u64)),
            };
            refresh_keepalive(&mut ov);
        }
        constants::TCP_KEEPALIVE_INTVL => {
            ov.keepalive_intvl = match value.extract::<i64>()? {
                v if v < 0 => None,
                v => Some(Duration::from_secs(v as u64)),
            };
            refresh_keepalive(&mut ov);
        }
        constants::TCP_KEEPALIVE_CNT => {
            ov.keepalive_cnt = match value.extract::<i64>()? {
                v if v < 0 => None,
                v => Some(v as u32),
            };
            refresh_keepalive(&mut ov);
        }
        constants::TCP_MAXRT => {
            ov.tcp_user_timeout = match value.extract::<i64>()? {
                v if v < 0 => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "TCP_MAXRT must be non-negative",
                    ));
                }
                0 => None,
                v => Some(Duration::from_millis(v as u64)),
            };
        }
        constants::SNDBUF => {
            let v = value.extract::<i64>()?;
            ov.send_buffer_size = if v <= 0 { None } else { Some(v as usize) };
        }
        constants::RCVBUF => {
            let v = value.extract::<i64>()?;
            ov.recv_buffer_size = if v <= 0 { None } else { Some(v as usize) };
        }
        constants::PLAIN_SERVER => {
            ov.plain_server = value.extract::<i64>()? != 0;
        }
        constants::ZAP_DOMAIN => {
            let v: &[u8] = value.extract()?;
            if v.len() > 255 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "ZAP_DOMAIN must be at most 255 bytes",
                ));
            }
            ov.zap_domain = Bytes::copy_from_slice(v);
        }
        constants::PLAIN_USERNAME => {
            let v: &[u8] = value.extract()?;
            ov.plain_username = Some(String::from_utf8_lossy(v).into_owned());
        }
        constants::PLAIN_PASSWORD => {
            let v: &[u8] = value.extract()?;
            ov.plain_password = Some(String::from_utf8_lossy(v).into_owned());
        }
        constants::CURVE_SERVER => {
            ov.curve_server = value.extract::<i64>()? != 0;
        }
        constants::CURVE_PUBLICKEY => {
            let v: &[u8] = value.extract()?;
            ov.curve_publickey = Some(v.to_vec());
        }
        constants::CURVE_SECRETKEY => {
            let v: &[u8] = value.extract()?;
            ov.curve_secretkey = Some(v.to_vec());
        }
        constants::CURVE_SERVERKEY => {
            let v: &[u8] = value.extract()?;
            ov.curve_serverkey = Some(v.to_vec());
        }
        constants::OMQ_ON_MUTE => {
            ov.on_mute = match value.extract::<i64>()? {
                0 => OnMute::Block,
                1 => OnMute::DropNewest,
                2 => OnMute::DropOldest,
                v => {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "OMQ_ON_MUTE must be 0 (Block), 1 (DropNewest), or 2 (DropOldest), \
                         got {v}"
                    )));
                }
            };
        }
        constants::OMQ_COMPRESSION_LEVEL => {
            let level = value.extract::<i32>()?;
            if !(ZSTD_LEVEL_MIN..=ZSTD_LEVEL_MAX).contains(&level) {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "zstd compression level must be {ZSTD_LEVEL_MIN}..={ZSTD_LEVEL_MAX}, got {level}"
                )));
            }
            ov.compression_level = Some(level);
        }
        constants::OMQ_COMPRESSION_DICT => {
            let v: &[u8] = value.extract()?;
            if v.is_empty() {
                ov.compression_dict = None;
            } else {
                const DICT_MAX: usize = 8 * 1024;
                if v.len() > DICT_MAX {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "compression dict must be at most {DICT_MAX} bytes, got {}",
                        v.len()
                    )));
                }
                ov.compression_dict = Some(Bytes::copy_from_slice(v));
            }
        }
        constants::OMQ_COMPRESSION_AUTO_TRAIN => {
            ov.compression_auto_train = value.extract::<i64>()? != 0;
        }
        // No-ops accepted for source-compat with pyzmq:
        constants::IPV6
        | constants::IPV4ONLY
        | constants::RATE
        | constants::CONNECT_TIMEOUT
        | constants::TCP_ACCEPT_FILTER
        | constants::MULTICAST_HOPS
        | constants::RECOVERY_IVL => {}
        constants::RECONNECT_STOP => {
            ov.reconnect_stop = value.extract()?;
        }
        constants::AFFINITY => return Err(not_implemented("AFFINITY")),
        constants::TYPE | constants::RCVMORE => return Err(not_implemented("read-only option")),
        other => {
            return Err(not_implemented(&format!("option id {other}")));
        }
    }
    Ok(())
}

/// Copy the knobs into an enabled keepalive policy. A disabled or default
/// policy stays as it is.
fn refresh_keepalive(ov: &mut Overlay) {
    if let KeepAlive::Enabled { .. } = ov.keepalive {
        ov.keepalive = KeepAlive::Enabled {
            idle: ov.keepalive_idle,
            intvl: ov.keepalive_intvl,
            cnt: ov.keepalive_cnt,
        };
    }
}

/// The idle, interval and count knobs of a keepalive policy.
fn keepalive_knobs(keepalive: KeepAlive) -> (Option<Duration>, Option<Duration>, Option<u32>) {
    match keepalive {
        KeepAlive::Enabled { idle, intvl, cnt } => (idle, intvl, cnt),
        _ => (None, None, None),
    }
}

pub fn getsockopt<'py>(
    sock: &crate::socket::SocketInner,
    py: Python<'py>,
    option: i32,
) -> PyResult<Bound<'py, PyAny>> {
    #[cfg(feature = "quic")]
    if quic::is_option(option) {
        return quic::get(sock, py, option);
    }
    drop(sock.overlay.lock().unwrap()); // ensure poison-detection on every call path
    match option {
        constants::TYPE => {
            let socket_type = sock.socket_type;
            let option_value: i32 = match socket_type {
                backend::SocketType::Pair => constants::PAIR,
                backend::SocketType::Pub => constants::PUB,
                backend::SocketType::Sub => constants::SUB,
                backend::SocketType::Req => constants::REQ,
                backend::SocketType::Rep => constants::REP,
                backend::SocketType::Dealer => constants::DEALER,
                backend::SocketType::Router => constants::ROUTER,
                backend::SocketType::Pull => constants::PULL,
                backend::SocketType::Push => constants::PUSH,
                backend::SocketType::XPub => constants::XPUB,
                backend::SocketType::XSub => constants::XSUB,
                backend::SocketType::Stream => constants::STREAM,
                backend::SocketType::Server => constants::SERVER,
                backend::SocketType::Client => constants::CLIENT,
                backend::SocketType::Radio => constants::RADIO,
                backend::SocketType::Dish => constants::DISH,
                backend::SocketType::Gather => constants::GATHER,
                backend::SocketType::Scatter => constants::SCATTER,
                backend::SocketType::Peer => constants::PEER,
                backend::SocketType::Channel => constants::CHANNEL,
                _ => -1,
            };
            Ok(int_to_bound(py, option_value as i64))
        }
        constants::RCVMORE => {
            let more = !sock.rxbuf.lock().unwrap().is_empty();
            Ok(int_to_bound(py, more as i64))
        }
        constants::IDENTITY => {
            let id = sock.overlay.lock().unwrap().identity.clone();
            Ok(PyBytes::new(py, &id).into_any())
            // Cast to PyAny via `into_any()` keeps the type uniform with the
            // numeric branches above.
        }
        constants::LINGER => {
            let v = as_ms(sock.overlay.lock().unwrap().linger);
            Ok(int_to_bound(py, v))
        }
        constants::SNDHWM => {
            let v = sock.overlay.lock().unwrap().send_hwm.unwrap_or(DEFAULT_HWM) as i64;
            Ok(int_to_bound(py, v))
        }
        constants::RCVHWM => {
            let v = sock.overlay.lock().unwrap().recv_hwm.unwrap_or(DEFAULT_HWM) as i64;
            Ok(int_to_bound(py, v))
        }
        constants::RCVTIMEO => {
            let v = as_ms(sock.overlay.lock().unwrap().rcvtimeo);
            Ok(int_to_bound(py, v))
        }
        constants::SNDTIMEO => {
            let v = as_ms(sock.overlay.lock().unwrap().sndtimeo);
            Ok(int_to_bound(py, v))
        }
        constants::ROUTER_MANDATORY => {
            let v = sock.overlay.lock().unwrap().router_mandatory as i64;
            Ok(int_to_bound(py, v))
        }
        constants::ROUTER_HANDOVER => {
            let v = sock.overlay.lock().unwrap().router_handover as i64;
            Ok(int_to_bound(py, v))
        }
        constants::PROBE_ROUTER => {
            let v = sock.overlay.lock().unwrap().probe_router as i64;
            Ok(int_to_bound(py, v))
        }
        constants::IMMEDIATE => {
            let v = sock.overlay.lock().unwrap().immediate as i64;
            Ok(int_to_bound(py, v))
        }
        constants::REQ_RELAXED => {
            let v = sock.overlay.lock().unwrap().req_relaxed as i64;
            Ok(int_to_bound(py, v))
        }
        constants::REQ_CORRELATE => {
            let v = sock.overlay.lock().unwrap().req_correlate as i64;
            Ok(int_to_bound(py, v))
        }
        constants::BACKLOG => {
            let v = i64::from(sock.overlay.lock().unwrap().backlog);
            Ok(int_to_bound(py, v))
        }
        constants::MAXMSGSIZE => {
            let v = limit_as_i64(sock.overlay.lock().unwrap().max_message_size);
            Ok(int_to_bound(py, v))
        }
        constants::OMQ_MAX_MESSAGE_PARTS => {
            let v = limit_as_i64(sock.overlay.lock().unwrap().max_message_parts);
            Ok(int_to_bound(py, v))
        }
        constants::OMQ_MAX_PEER_SUBSCRIPTIONS => {
            let v = limit_as_i64(sock.overlay.lock().unwrap().max_peer_subscriptions);
            Ok(int_to_bound(py, v))
        }
        constants::TCP_KEEPALIVE => {
            let v: i64 = match sock.overlay.lock().unwrap().keepalive {
                KeepAlive::Default => -1,
                KeepAlive::Disabled => 0,
                KeepAlive::Enabled { .. } => 1,
                _ => unreachable!(),
            };
            Ok(int_to_bound(py, v))
        }
        constants::TCP_KEEPALIVE_IDLE => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .keepalive_idle
                .map_or(-1, |d| d.as_secs() as i64);
            Ok(int_to_bound(py, v))
        }
        constants::TCP_KEEPALIVE_INTVL => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .keepalive_intvl
                .map_or(-1, |d| d.as_secs() as i64);
            Ok(int_to_bound(py, v))
        }
        constants::TCP_KEEPALIVE_CNT => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .keepalive_cnt
                .map_or(-1, i64::from);
            Ok(int_to_bound(py, v))
        }
        constants::RECONNECT_IVL => {
            let v = as_ms(sock.overlay.lock().unwrap().reconnect_ivl);
            Ok(int_to_bound(py, v))
        }
        constants::RECONNECT_IVL_MAX => {
            let v = as_ms(sock.overlay.lock().unwrap().reconnect_ivl_max);
            Ok(int_to_bound(py, v))
        }
        constants::HEARTBEAT_IVL => {
            let v = as_ms(sock.overlay.lock().unwrap().heartbeat_ivl);
            Ok(int_to_bound(py, v))
        }
        constants::HEARTBEAT_TTL => {
            let v = as_ms(sock.overlay.lock().unwrap().heartbeat_ttl);
            Ok(int_to_bound(py, v))
        }
        constants::HEARTBEAT_TIMEOUT => {
            let v = as_ms(sock.overlay.lock().unwrap().heartbeat_timeout);
            Ok(int_to_bound(py, v))
        }
        constants::HANDSHAKE_IVL => {
            let v = as_ms(sock.overlay.lock().unwrap().handshake_ivl);
            Ok(int_to_bound(py, v))
        }
        constants::CONFLATE => {
            let v = sock.overlay.lock().unwrap().conflate as i64;
            Ok(int_to_bound(py, v))
        }
        constants::XPUB_VERBOSE => {
            let v = sock.overlay.lock().unwrap().xpub_verbose as i64;
            Ok(int_to_bound(py, v))
        }
        constants::XPUB_VERBOSER => {
            let v = sock.overlay.lock().unwrap().xpub_verboser as i64;
            Ok(int_to_bound(py, v))
        }
        constants::TCP_MAXRT => {
            let timeout = sock.overlay.lock().unwrap().tcp_user_timeout;
            Ok(int_to_bound(py, as_ms(timeout).max(0)))
        }
        constants::SNDBUF => {
            let v = sock.overlay.lock().unwrap().send_buffer_size.unwrap_or(0) as i64;
            Ok(int_to_bound(py, v))
        }
        constants::RCVBUF => {
            let v = sock.overlay.lock().unwrap().recv_buffer_size.unwrap_or(0) as i64;
            Ok(int_to_bound(py, v))
        }
        constants::PLAIN_SERVER => {
            let v = sock.overlay.lock().unwrap().plain_server as i64;
            Ok(int_to_bound(py, v))
        }
        constants::PLAIN_USERNAME => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .plain_username
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, v.as_bytes()).into_any())
        }
        constants::PLAIN_PASSWORD => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .plain_password
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, v.as_bytes()).into_any())
        }
        constants::CURVE_SERVER => {
            let v = sock.overlay.lock().unwrap().curve_server as i64;
            Ok(int_to_bound(py, v))
        }
        constants::CURVE_PUBLICKEY => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .curve_publickey
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, &v).into_any())
        }
        constants::CURVE_SECRETKEY => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .curve_secretkey
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, &v).into_any())
        }
        constants::CURVE_SERVERKEY => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .curve_serverkey
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, &v).into_any())
        }
        constants::OMQ_ON_MUTE => {
            let v: i64 = match sock.overlay.lock().unwrap().on_mute {
                OnMute::Block => 0,
                OnMute::DropNewest => 1,
                OnMute::DropOldest => 2,
                _ => unreachable!(),
            };
            Ok(int_to_bound(py, v))
        }
        constants::OMQ_COMPRESSION_LEVEL => {
            let v = sock.overlay.lock().unwrap().compression_level.unwrap_or(0) as i64;
            Ok(int_to_bound(py, v))
        }
        constants::OMQ_COMPRESSION_DICT => {
            let v = sock
                .overlay
                .lock()
                .unwrap()
                .compression_dict
                .clone()
                .unwrap_or_default();
            Ok(PyBytes::new(py, &v).into_any())
        }
        constants::OMQ_COMPRESSION_AUTO_TRAIN => {
            let v = sock.overlay.lock().unwrap().compression_auto_train as i64;
            Ok(int_to_bound(py, v))
        }
        constants::MECHANISM => {
            let v = sock.overlay.lock().unwrap().mechanism();
            Ok(int_to_bound(py, v))
        }
        // Compat no-ops: return sensible defaults.
        constants::RATE
        | constants::CONNECT_TIMEOUT
        | constants::MULTICAST_HOPS
        | constants::RECOVERY_IVL => Ok(int_to_bound(py, 0_i64)),
        constants::RECONNECT_STOP => Ok(int_to_bound(
            py,
            i64::from(sock.overlay.lock().unwrap().reconnect_stop),
        )),
        constants::FD => {
            sock.materialize()?;
            let materialized_guard = sock.materialized.read();
            let materialized = materialized_guard
                .as_ref()
                .ok_or_else(|| map_err(omq_proto::error::Error::Closed))?;
            materialized.recv_ready.arm_persistent();
            Ok(int_to_bound(py, materialized.recv_ready.fd() as i64))
        }
        constants::EVENTS => {
            // Another thread can hold a lock of the socket and wait for the GIL.
            let events = py.detach(|| crate::poll::events(sock));
            Ok(int_to_bound(py, i64::from(events)))
        }
        constants::ZAP_DOMAIN => {
            let v = sock.overlay.lock().unwrap().zap_domain.clone();
            Ok(PyBytes::new(py, &v).into_any())
        }
        constants::TCP_ACCEPT_FILTER | constants::LAST_ENDPOINT => {
            Ok(PyBytes::new(py, b"").into_any())
        }
        other => Err(not_implemented(&format!(
            "getsockopt for option id {other}"
        ))),
    }
}
