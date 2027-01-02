//! CRYPT configuration, and the optional CURVE keys for older peers.

use super::{
    Authenticator, CurveKeypair, CurvePublicKey, CurveServerOptions, MechanismPeerInfo,
    MechanismSetup, XWingKeypair,
};

/// Server-side CRYPT configuration.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct CryptServerOptions {
    /// Optional admission callback, invoked once a client has proved that it
    /// owns its key. It decides about CURVE clients of the fallback too, so
    /// check [`MechanismPeerInfo::mechanism`]. Without a callback every
    /// client may connect, anonymous ones included.
    pub authenticator: Option<Authenticator>,
    pub(crate) curve_fallback: Option<CurveKeypair>,
}

impl CryptServerOptions {
    /// Create server options with no admission callback and no fallback.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the client admission callback.
    #[must_use]
    pub fn authenticator<F>(mut self, f: F) -> Self
    where
        F: Fn(&MechanismPeerInfo) -> bool + Send + Sync + 'static,
    {
        self.authenticator = Some(Authenticator::new(f));
        self
    }

    /// Also serve ZMTP 3.0 and 3.1 clients, with CURVE and this keypair.
    ///
    /// A client that supports both mechanisms gets CRYPT, or no connection
    /// if an attacker changes the greetings. Somebody who can break CURVE
    /// gets around that, so remove the CURVE keys once every client supports
    /// CRYPT.
    #[must_use]
    pub fn curve_fallback(mut self, our_keypair: CurveKeypair) -> Self {
        self.curve_fallback = Some(our_keypair);
        self
    }

    pub(super) fn fallback(&self) -> Option<MechanismSetup> {
        let our_keypair = self.curve_fallback.clone()?;
        let options = CurveServerOptions {
            authenticator: self.authenticator.clone(),
            ..CurveServerOptions::default()
        };

        Some(MechanismSetup::CurveServer {
            our_keypair,
            options,
        })
    }
}

/// Client-side CRYPT configuration. The default is an anonymous client.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct CryptClientOptions {
    /// Permanent keypair that identifies this client to the server.
    pub our_keypair: Option<XWingKeypair>,
    pub(crate) curve_fallback: Option<(CurveKeypair, CurvePublicKey)>,
}

impl CryptClientOptions {
    /// Create options for an anonymous client with no fallback.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Identify this client to the server with a permanent keypair.
    #[must_use]
    pub fn keypair(mut self, our_keypair: XWingKeypair) -> Self {
        self.our_keypair = Some(our_keypair);
        self
    }

    /// Also connect to a ZMTP 3.0 or 3.1 server, with CURVE and these keys.
    ///
    /// A server that supports both mechanisms refuses CURVE from this client,
    /// which can only mean that an attacker changed the greetings. Somebody
    /// who can break CURVE gets around that, so remove the CURVE keys once the
    /// server supports CRYPT.
    #[must_use]
    pub fn curve_fallback(
        mut self,
        our_keypair: CurveKeypair,
        server_public: CurvePublicKey,
    ) -> Self {
        self.curve_fallback = Some((our_keypair, server_public));
        self
    }

    pub(super) fn fallback(&self) -> Option<MechanismSetup> {
        let (our_keypair, server_public) = self.curve_fallback.clone()?;

        Some(MechanismSetup::CurveClient {
            our_keypair,
            server_public,
        })
    }
}
