//! Security-mechanism handshakes: NULL (default), CURVE (RFC 26), CRYPT
//! (draft RFC 56).
//!
//! Each mechanism runs a small state machine that consumes [`Command`]s and
//! may emit more. When the peer's properties have been accepted, the
//! mechanism returns `MechanismStep::Complete` and the [`crate::proto::Connection`]
//! transitions to `Ready`.

#[cfg(feature = "crypt")]
mod crypt;
#[cfg(feature = "crypt")]
mod crypt_keys;
#[cfg(feature = "crypt")]
mod crypt_options;
#[cfg(feature = "curve")]
pub mod curve;
#[cfg(feature = "curve")]
pub mod curve_keys;
#[cfg(feature = "curve")]
mod frame_transform;

#[cfg(feature = "crypt")]
pub use crypt::CryptSuite;
#[cfg(feature = "crypt")]
pub(crate) use crypt::{CryptClient, CryptServer, CryptTransform, Prologue, prologue};
#[cfg(feature = "crypt")]
pub use crypt_keys::{XWingKeypair, XWingPublicKey, XWingSecretKey};
#[cfg(feature = "crypt")]
pub use crypt_options::{CryptClientOptions, CryptServerOptions};
#[cfg(feature = "curve")]
pub(crate) use curve::{CurveClient, CurveServer, CurveTransform};
#[cfg(feature = "curve")]
pub use curve_keys::{CurveKeypair, CurvePublicKey, CurveSecretKey};
#[cfg(feature = "curve")]
pub use frame_transform::FrameTransform;

#[cfg(feature = "curve")]
use curve::DEFAULT_COOKIE_LIFETIME;

#[cfg(feature = "plain")]
pub mod plain;

#[cfg(feature = "plain")]
pub(crate) use plain::{PlainClient, PlainServer};

mod auth;
mod null;

pub(crate) use auth::ServerAuth;
pub use auth::{
    AuthenticationRequest, AuthenticationResult, AuthenticationStatus, Authenticator,
    MechanismPeerInfo,
};
use auth::{check_authentication, no_pending_authentication};
pub(crate) use null::NullMechanism;

use super::command::{Command, NAME_ERROR, PeerProperties};
use super::greeting::MechanismName;
use crate::error::{Error, Result};

/// Security-mechanism configuration passed to [`crate::proto::Connection::new`] and
/// stored in [`Options`](crate::options::Options). NULL is the default;
/// CURVE is available behind the `curve` feature.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum MechanismSetup {
    /// NULL: no encryption, no peer authentication.
    #[default]
    Null,
    /// NULL server side with an admission callback. This is primarily used
    /// by compatibility layers that implement ZAP address filtering.
    NullServer {
        /// Admission callback receiving the peer address and identity.
        authenticator: Authenticator,
    },
    /// CURVE server side: this socket accepts incoming CURVE clients
    /// authenticated against `our_keypair.public`. Server-specific
    /// CURVE behavior lives in `options`; each connection still gets
    /// its own cookie key.
    #[cfg(feature = "curve")]
    CurveServer {
        /// Local long-term Curve25519 keypair.
        our_keypair: CurveKeypair,
        /// Server cookie lifetime and client admission policy.
        options: CurveServerOptions,
    },
    /// CURVE client side: this socket connects to a server identified by
    /// `server_public`, authenticating with `our_keypair`.
    #[cfg(feature = "curve")]
    CurveClient {
        /// Local long-term Curve25519 keypair.
        our_keypair: CurveKeypair,
        /// Expected server long-term public key.
        server_public: CurvePublicKey,
    },
    /// CRYPT server side (draft RFC 56, experimental).
    #[cfg(feature = "crypt")]
    CryptServer {
        /// Local permanent X-Wing keypair.
        our_keypair: XWingKeypair,
        /// Client admission policy and CURVE keys for older clients.
        options: CryptServerOptions,
    },
    /// CRYPT client side (draft RFC 56, experimental).
    #[cfg(feature = "crypt")]
    CryptClient {
        /// Expected server permanent public key.
        server_public: XWingPublicKey,
        /// Client keypair and CURVE keys for an older server.
        options: CryptClientOptions,
    },
    /// PLAIN server side (RFC 24): authenticates incoming clients by
    /// username + password. No encryption. The authenticator is
    /// required. PLAIN without auth serves no purpose.
    #[cfg(feature = "plain")]
    PlainServer {
        /// Admission callback receiving the supplied credentials.
        authenticator: Authenticator,
    },
    /// PLAIN client side: sends username + password to the server.
    #[cfg(feature = "plain")]
    PlainClient {
        /// Username sent during the PLAIN handshake.
        username: String,
        /// Password sent unencrypted during the PLAIN handshake.
        password: String,
    },
}

impl std::fmt::Debug for MechanismSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => f.write_str("Null"),
            Self::NullServer { authenticator } => f
                .debug_struct("NullServer")
                .field("authenticator", authenticator)
                .finish(),
            #[cfg(feature = "curve")]
            Self::CurveServer {
                our_keypair,
                options,
            } => f
                .debug_struct("CurveServer")
                .field("our_keypair", our_keypair)
                .field("options", options)
                .finish(),
            #[cfg(feature = "curve")]
            Self::CurveClient {
                our_keypair,
                server_public,
            } => f
                .debug_struct("CurveClient")
                .field("our_keypair", our_keypair)
                .field("server_public", server_public)
                .finish(),
            #[cfg(feature = "crypt")]
            Self::CryptServer {
                our_keypair,
                options,
            } => f
                .debug_struct("CryptServer")
                .field("our_keypair", our_keypair)
                .field("options", options)
                .finish(),
            #[cfg(feature = "crypt")]
            Self::CryptClient {
                server_public,
                options,
            } => f
                .debug_struct("CryptClient")
                .field("server_public", server_public)
                .field("options", options)
                .finish(),
            #[cfg(feature = "plain")]
            Self::PlainServer { authenticator } => f
                .debug_struct("PlainServer")
                .field("authenticator", authenticator)
                .finish(),
            #[cfg(feature = "plain")]
            Self::PlainClient { username, .. } => f
                .debug_struct("PlainClient")
                .field("username", username)
                .field("password", &"<redacted>")
                .finish(),
        }
    }
}

impl MechanismSetup {
    /// Greeting role of the security mechanism, independent of bind/connect.
    pub(crate) fn as_server(&self) -> bool {
        match self {
            Self::Null | Self::NullServer { .. } => false,
            #[cfg(feature = "curve")]
            Self::CurveServer { .. } => true,
            #[cfg(feature = "curve")]
            Self::CurveClient { .. } => false,
            // CRYPT does not use the field. Both sides of the RFC's test
            // vectors send zero.
            #[cfg(feature = "crypt")]
            Self::CryptServer { .. } | Self::CryptClient { .. } => false,
            #[cfg(feature = "plain")]
            Self::PlainServer { .. } => true,
            #[cfg(feature = "plain")]
            Self::PlainClient { .. } => false,
        }
    }

    /// Whether an admission callback decides which peers may connect.
    #[cfg(feature = "iroh")]
    pub(crate) fn has_authenticator(&self) -> bool {
        match self {
            Self::Null => false,
            Self::NullServer { .. } => true,
            #[cfg(feature = "curve")]
            Self::CurveServer { options, .. } => options.authenticator.is_some(),
            #[cfg(feature = "curve")]
            Self::CurveClient { .. } => false,
            #[cfg(feature = "crypt")]
            Self::CryptServer { options, .. } => options.authenticator.is_some(),
            #[cfg(feature = "crypt")]
            Self::CryptClient { .. } => false,
            #[cfg(feature = "plain")]
            Self::PlainServer { .. } => true,
            #[cfg(feature = "plain")]
            Self::PlainClient { .. } => false,
        }
    }

    /// Wire-level mechanism name for the greeting.
    pub fn wire_name(&self) -> MechanismName {
        match self {
            Self::Null | Self::NullServer { .. } => MechanismName::NULL,
            #[cfg(feature = "curve")]
            Self::CurveServer { .. } | Self::CurveClient { .. } => MechanismName::CURVE,
            #[cfg(feature = "crypt")]
            Self::CryptServer { .. } | Self::CryptClient { .. } => MechanismName::CRYPT,
            #[cfg(feature = "plain")]
            Self::PlainServer { .. } | Self::PlainClient { .. } => MechanismName::PLAIN,
        }
    }

    /// Whether this mechanism installs a per-frame crypto transform (CURVE,
    /// CRYPT).
    pub fn has_frame_transform(&self) -> bool {
        match self {
            Self::Null | Self::NullServer { .. } => false,
            #[cfg(feature = "curve")]
            Self::CurveServer { .. } | Self::CurveClient { .. } => true,
            #[cfg(feature = "crypt")]
            Self::CryptServer { .. } | Self::CryptClient { .. } => true,
            #[cfg(feature = "plain")]
            Self::PlainServer { .. } | Self::PlainClient { .. } => false,
        }
    }

    /// Whether this config selects the CURVE mechanism (server or client).
    #[cfg(feature = "curve")]
    pub fn is_curve(&self) -> bool {
        matches!(self, Self::CurveServer { .. } | Self::CurveClient { .. })
    }

    /// The CURVE secret key, if this config selects CURVE. `None` otherwise.
    #[cfg(feature = "curve")]
    pub fn curve_secret(&self) -> Option<&CurveSecretKey> {
        match self {
            Self::CurveServer { our_keypair, .. } | Self::CurveClient { our_keypair, .. } => {
                Some(&our_keypair.secret)
            }
            Self::Null | Self::NullServer { .. } => None,
            #[cfg(feature = "crypt")]
            Self::CryptServer { .. } | Self::CryptClient { .. } => None,
            #[cfg(feature = "plain")]
            Self::PlainServer { .. } | Self::PlainClient { .. } => None,
        }
    }

    /// The CURVE config for a peer that cannot use CRYPT: one that speaks
    /// ZMTP 3.0 or 3.1, or a WebSocket. `None` for every other mechanism,
    /// and for CRYPT without CURVE keys.
    #[cfg(feature = "crypt")]
    #[must_use]
    pub fn curve_fallback(&self) -> Option<Self> {
        match self {
            Self::CryptServer { options, .. } => options.fallback(),
            Self::CryptClient { options, .. } => options.fallback(),
            _ => None,
        }
    }

    /// Whether this config dials the server that owns `key`.
    #[must_use]
    pub fn dials_server(&self, key: &crate::PeerPublicKey) -> bool {
        match (self, key) {
            #[cfg(feature = "curve")]
            (Self::CurveClient { server_public, .. }, crate::PeerPublicKey::Curve(key)) => {
                server_public.as_bytes() == key
            }
            #[cfg(feature = "crypt")]
            (Self::CryptClient { server_public, .. }, crate::PeerPublicKey::XWing(key)) => {
                server_public == key
            }
            #[cfg(feature = "crypt")]
            (Self::CryptClient { options, .. }, crate::PeerPublicKey::Curve(_)) => options
                .fallback()
                .is_some_and(|fallback| fallback.dials_server(key)),
            _ => false,
        }
    }

    /// The minor version that a greeting for this mechanism announces.
    pub(crate) fn zmtp_minor(&self) -> u8 {
        match self.wire_name() {
            #[cfg(feature = "crypt")]
            MechanismName::CRYPT => super::greeting::ZMTP_MINOR_CRYPT,
            _ => super::greeting::ZMTP_MINOR,
        }
    }

    pub(crate) fn build(self, peer_address: Option<String>) -> SecurityMechanism {
        match self {
            Self::Null => SecurityMechanism::Null(NullMechanism::new()),
            Self::NullServer { authenticator } => {
                SecurityMechanism::Null(NullMechanism::new_server(authenticator, peer_address))
            }
            #[cfg(feature = "curve")]
            Self::CurveServer {
                our_keypair,
                options,
            } => {
                SecurityMechanism::CurveServer(CurveServer::new(our_keypair, options, peer_address))
            }
            #[cfg(feature = "curve")]
            Self::CurveClient {
                our_keypair,
                server_public,
            } => SecurityMechanism::CurveClient(CurveClient::new(our_keypair, server_public)),
            #[cfg(feature = "crypt")]
            Self::CryptServer {
                our_keypair,
                options,
            } => SecurityMechanism::CryptServer(CryptServer::new(
                our_keypair,
                options.authenticator,
                peer_address,
            )),
            #[cfg(feature = "crypt")]
            Self::CryptClient {
                server_public,
                options,
            } => {
                SecurityMechanism::CryptClient(CryptClient::new(server_public, options.our_keypair))
            }
            #[cfg(feature = "plain")]
            Self::PlainServer { authenticator } => {
                SecurityMechanism::PlainServer(PlainServer::new(authenticator, peer_address))
            }
            #[cfg(feature = "plain")]
            Self::PlainClient { username, password } => {
                SecurityMechanism::PlainClient(PlainClient::new(username, password))
            }
        }
    }
}

/// Server-side CURVE configuration.
#[cfg(feature = "curve")]
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CurveServerOptions {
    /// Maximum time a WELCOME cookie remains usable before INITIATE.
    ///
    /// The cookie key is per connection and is consumed when INITIATE is
    /// processed, so this is a lifetime, not a shared-key rotation period.
    pub cookie_lifetime: std::time::Duration,
    /// Optional admission callback invoked after CURVE vouch verification.
    pub authenticator: Option<Authenticator>,
}

#[cfg(feature = "curve")]
impl CurveServerOptions {
    /// Create server options with the default cookie lifetime and no admission callback.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum lifetime of a WELCOME cookie.
    #[must_use]
    pub fn cookie_lifetime(mut self, lifetime: std::time::Duration) -> Self {
        self.cookie_lifetime = lifetime;
        self
    }

    /// Set the client admission callback invoked after vouch verification.
    #[must_use]
    pub fn authenticator<F>(mut self, f: F) -> Self
    where
        F: Fn(&MechanismPeerInfo) -> bool + Send + Sync + 'static,
    {
        self.authenticator = Some(Authenticator::new(f));
        self
    }
}

#[cfg(feature = "curve")]
impl Default for CurveServerOptions {
    fn default() -> Self {
        Self {
            cookie_lifetime: DEFAULT_COOKIE_LIFETIME,
            authenticator: None,
        }
    }
}

/// If `cmd` is an `ERROR` command, parse the length-prefixed reason
/// string and return a fatal `HandshakeRefused` error. Returns `None` for
/// any other command.
fn try_error_command(cmd: &Command, mechanism: MechanismName) -> Option<Error> {
    let Command::Unknown { ref name, ref body } = *cmd else {
        return None;
    };

    if name.as_ref() != NAME_ERROR {
        return None;
    }

    let reason = if body.is_empty() {
        String::new()
    } else {
        let reason_len = body[0] as usize;
        let end = (1 + reason_len).min(body.len());
        String::from_utf8_lossy(&body[1..end]).into_owned()
    };

    Some(Error::HandshakeRefused(std::sync::Arc::new(
        crate::error::HandshakeRefusal { mechanism, reason },
    )))
}

#[derive(Debug)]
pub(crate) enum MechanismStep {
    /// Consume more peer commands before handshake is done. (Used by
    /// multi-step mechanisms such as CURVE.)
    #[cfg_attr(
        not(any(feature = "curve", feature = "plain")),
        allow(dead_code, reason = "only multi-step mechanisms use Continue")
    )]
    Continue,
    /// Handshake done; the peer presented these properties.
    Complete { peer_properties: PeerProperties },
}

#[derive(Debug)]
// The CURVE roles carry tens of bytes of inline state (counters, keys,
// cookie key) while `NullMechanism` is small. Boxing them would push every
// connection through an extra allocation on the hot handshake path; we
// keep the inline shape on purpose.
#[cfg_attr(feature = "curve", allow(clippy::large_enum_variant))]
pub(crate) enum SecurityMechanism {
    Null(NullMechanism),
    #[cfg(feature = "curve")]
    CurveClient(CurveClient),
    #[cfg(feature = "curve")]
    CurveServer(CurveServer),
    #[cfg(feature = "crypt")]
    CryptClient(CryptClient),
    #[cfg(feature = "crypt")]
    CryptServer(CryptServer),
    #[cfg(feature = "plain")]
    PlainClient(PlainClient),
    #[cfg(feature = "plain")]
    PlainServer(PlainServer),
}

impl SecurityMechanism {
    #[allow(dead_code, reason = "surfaced to monitor events")]
    pub(crate) fn name(&self) -> MechanismName {
        match self {
            Self::Null(_) => MechanismName::NULL,
            #[cfg(feature = "curve")]
            Self::CurveClient(_) | Self::CurveServer(_) => MechanismName::CURVE,
            #[cfg(feature = "crypt")]
            Self::CryptClient(_) | Self::CryptServer(_) => MechanismName::CRYPT,
            #[cfg(feature = "plain")]
            Self::PlainClient(_) | Self::PlainServer(_) => MechanismName::PLAIN,
        }
    }

    /// The peer's version made us use CURVE beside our CRYPT keys: let the
    /// server refuse a client that supports CRYPT too (draft RFC 55).
    #[cfg(feature = "crypt")]
    pub(crate) fn detect_downgrade(&mut self) {
        match self {
            Self::CurveClient(client) => client.supports_crypt = true,
            Self::CurveServer(server) => server.supports_crypt = true,
            _ => {}
        }
    }

    /// Hand both greetings to CRYPT, which authenticates them. The other
    /// mechanisms ignore them.
    #[cfg(feature = "crypt")]
    pub(crate) fn set_prologue(&mut self, prologue: Prologue) {
        match self {
            Self::CryptClient(c) => c.set_prologue(prologue),
            Self::CryptServer(s) => s.set_prologue(prologue),
            _ => {}
        }
    }

    /// Kick off the mechanism after greetings have been exchanged. Any
    /// immediate outbound commands get pushed onto `out`.
    pub(crate) fn start(
        &mut self,
        out: &mut Vec<Command>,
        our_props: PeerProperties,
    ) -> Result<()> {
        match self {
            Self::Null(m) => m.start(out, our_props),
            #[cfg(feature = "curve")]
            Self::CurveClient(c) => c.start(out, our_props),
            #[cfg(feature = "curve")]
            Self::CurveServer(s) => {
                s.start(our_props);
                Ok(())
            }
            #[cfg(feature = "crypt")]
            Self::CryptClient(c) => c.start(out, our_props),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => s.start(our_props),
            #[cfg(feature = "plain")]
            Self::PlainClient(c) => c.start(out, our_props),
            #[cfg(feature = "plain")]
            Self::PlainServer(s) => {
                s.start(our_props);
                Ok(())
            }
        }
    }

    /// Consume a command from the peer during handshake.
    pub(crate) fn on_command(
        &mut self,
        cmd: Command,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        match self {
            Self::Null(m) => m.on_command(cmd, out),
            #[cfg(feature = "curve")]
            Self::CurveClient(c) => c.on_command(cmd, out),
            #[cfg(feature = "curve")]
            Self::CurveServer(s) => s.on_command(cmd, out),
            #[cfg(feature = "crypt")]
            Self::CryptClient(c) => c.on_command(cmd, out),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => s.on_command(cmd, out),
            #[cfg(feature = "plain")]
            Self::PlainClient(c) => c.on_command(cmd, out),
            #[cfg(feature = "plain")]
            Self::PlainServer(s) => s.on_command(cmd, out),
        }
    }

    /// Park authenticator calls for the I/O driver instead of running them.
    pub(crate) fn set_defer_authentication(&mut self, defer: bool) {
        if let Some(auth) = self.server_auth_mut() {
            auth.defer = defer;
        }
    }

    /// The parked authenticator call, handed out once.
    pub(crate) fn take_authentication_request(&mut self) -> Option<AuthenticationRequest> {
        self.server_auth_mut()
            .and_then(|auth| auth.request.take())
            .map(|request| *request)
    }

    /// Whether the handshake waits for an authenticator decision.
    pub(crate) fn awaiting_authentication(&self) -> bool {
        self.server_auth().is_some_and(|auth| auth.waiting)
    }

    /// Resume the handshake with the authenticator's decision.
    pub(crate) fn complete_authentication(
        &mut self,
        result: AuthenticationResult,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        match self {
            Self::Null(m) => m.complete_authentication(result, out),
            #[cfg(feature = "curve")]
            Self::CurveServer(s) => s.complete_authentication(result, out),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => s.complete_authentication(result, out),
            #[cfg(feature = "plain")]
            Self::PlainServer(s) => s.complete_authentication(result, out),
            #[cfg(feature = "curve")]
            Self::CurveClient(_) => Err(no_pending_authentication()),
            #[cfg(feature = "crypt")]
            Self::CryptClient(_) => Err(no_pending_authentication()),
            #[cfg(feature = "plain")]
            Self::PlainClient(_) => Err(no_pending_authentication()),
        }
    }

    /// Server admission state; `None` for clients and open servers.
    fn server_auth(&self) -> Option<&ServerAuth> {
        match self {
            Self::Null(m) => m.auth.as_ref(),
            #[cfg(feature = "curve")]
            Self::CurveServer(s) => s.auth.as_ref(),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => s.auth.as_ref(),
            #[cfg(feature = "crypt")]
            Self::CryptClient(_) => None,
            #[cfg(feature = "plain")]
            Self::PlainServer(s) => Some(&s.auth),
            #[cfg(feature = "curve")]
            Self::CurveClient(_) => None,
            #[cfg(feature = "plain")]
            Self::PlainClient(_) => None,
        }
    }

    fn server_auth_mut(&mut self) -> Option<&mut ServerAuth> {
        match self {
            Self::Null(m) => m.auth.as_mut(),
            #[cfg(feature = "curve")]
            Self::CurveServer(s) => s.auth.as_mut(),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => s.auth.as_mut(),
            #[cfg(feature = "crypt")]
            Self::CryptClient(_) => None,
            #[cfg(feature = "plain")]
            Self::PlainServer(s) => Some(&mut s.auth),
            #[cfg(feature = "curve")]
            Self::CurveClient(_) => None,
            #[cfg(feature = "plain")]
            Self::PlainClient(_) => None,
        }
    }

    /// Build the post-handshake frame transform. Only present when
    /// CURVE or CRYPT produces a per-part MESSAGE-command transform.
    #[cfg(feature = "curve")]
    pub(crate) fn build_transform(&mut self) -> Result<Option<FrameTransform>> {
        let transform = match self {
            Self::CurveClient(c) => FrameTransform::Curve(c.build_transform()?),
            Self::CurveServer(s) => FrameTransform::Curve(s.build_transform()?),
            #[cfg(feature = "crypt")]
            Self::CryptClient(c) => FrameTransform::Crypt(c.build_transform()?),
            #[cfg(feature = "crypt")]
            Self::CryptServer(s) => FrameTransform::Crypt(s.build_transform()?),
            Self::Null(_) => return Ok(None),
            #[cfg(feature = "plain")]
            Self::PlainClient(_) | Self::PlainServer(_) => return Ok(None),
        };

        Ok(Some(transform))
    }
}

#[cfg(test)]
mod tests;
