//! CURVE server handshake: WELCOME, INITIATE verification, and READY.

use bytes::{BufMut, Bytes, BytesMut};
use rand::Rng;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use super::super::{
    AuthenticationResult, CurveKeypair, CurveServerOptions, MechanismName, MechanismPeerInfo,
    MechanismStep, ServerAuth, check_authentication, no_pending_authentication, try_error_command,
};
use super::cookie::{COOKIE_LEN, CurveCookieKey};
use super::{
    CurveBox, CurveTransform, HANDSHAKE_COUNTER_EXHAUSTED, HELLO_LEN, NONCE_HELLO, NONCE_INITIATE,
    NONCE_READY, NONCE_VOUCH_PREFIX, NONCE_WELCOME_PREFIX, Role, Session, WELCOME_LEN,
    next_counter, nonce_long, nonce_short, stamp_peer_key, transform_unavailable,
};
use crate::error::{Error, Result};
use crate::proto::command::{self, Command, PeerProperties};

/// HELLO body offset of the client's transient key, after version and padding.
const HELLO_KEY_OFFSET: usize = 74;

/// INITIATE box plaintext offset of the metadata, after the client's
/// long-term key(32) and the vouch (nonce suffix(16), box(80)).
const INITIATE_METADATA_OFFSET: usize = 32 + 16 + 80;

pub(crate) struct CurveServer {
    our_lt_public: [u8; 32],
    cookie_lifetime: std::time::Duration,
    /// Admission after vouch verification; `None` admits every client.
    pub(crate) auth: Option<ServerAuth>,
    /// Refuse clients that support CRYPT too. An attacker changed their
    /// version, or they would use it.
    #[cfg(feature = "crypt")]
    pub(crate) supports_crypt: bool,
    our_props: PeerProperties,
    out_counter: u64,
    pub(super) state: CurveServerState,
}

impl std::fmt::Debug for CurveServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CurveServer")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// Server handshake phase. Each variant holds only the secrets the rest of
/// the handshake needs: WELCOME drops the long-term secret, and the
/// transient secret lives in the cookie alone.
pub(super) enum CurveServerState {
    /// Waiting for HELLO, with our long-term secret.
    Init(StaticSecret),
    /// WELCOME sent; the key opens the cookie INITIATE echoes.
    AwaitingInitiate(CurveCookieKey),
    /// INITIATE verified; the authenticator decision is pending.
    AwaitingAuthentication(Session, PeerProperties),
    /// READY sent; the transform takes the session.
    Done(Session),
    /// The transform took the session, or a step failed.
    Finished,
}

impl std::fmt::Debug for CurveServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Init(_) => "Init",
            Self::AwaitingInitiate(_) => "AwaitingInitiate",
            Self::AwaitingAuthentication(..) => "AwaitingAuthentication",
            Self::Done(_) => "Done",
            Self::Finished => "Finished",
        })
    }
}

/// A verified INITIATE.
struct Initiate {
    session: Session,
    peer_props: PeerProperties,
    /// The client's long-term public key.
    peer_lt_public: [u8; 32],
}

impl CurveServer {
    #[expect(clippy::needless_pass_by_value)]
    pub(crate) fn new(
        our_keypair: CurveKeypair,
        options: CurveServerOptions,
        peer_address: Option<String>,
    ) -> Self {
        let our_lt_secret = StaticSecret::from(*our_keypair.secret.as_bytes());

        Self {
            our_lt_public: *our_keypair.public.as_bytes(),
            cookie_lifetime: options.cookie_lifetime,
            auth: options
                .authenticator
                .map(|authenticator| ServerAuth::new(authenticator, peer_address)),
            #[cfg(feature = "crypt")]
            supports_crypt: false,
            our_props: PeerProperties::default(),
            out_counter: 0,
            state: CurveServerState::Init(our_lt_secret),
        }
    }

    pub(crate) fn start(&mut self, our_props: PeerProperties) {
        self.our_props = our_props;
    }

    pub(crate) fn on_command(
        &mut self,
        cmd: Command,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        if let Some(err) = try_error_command(&cmd, MechanismName::CURVE) {
            return Err(err);
        }

        let Command::Unknown { name, body } = cmd else {
            return Err(Error::HandshakeFailed(format!(
                "CURVE server got unexpected command: {:?}",
                cmd.kind()
            )));
        };

        // A failed step leaves `Finished`, so its secrets are wiped.
        match (name.as_ref(), self.take_state()) {
            (command::NAME_HELLO, CurveServerState::Init(our_lt_secret)) => {
                let cookie_key = CurveCookieKey::with_lifetime(self.cookie_lifetime);
                out.push(Command::Unknown {
                    name: Bytes::from_static(command::NAME_WELCOME),
                    body: answer_hello(&our_lt_secret, &cookie_key, &body)?,
                });
                self.state = CurveServerState::AwaitingInitiate(cookie_key);

                Ok(MechanismStep::Continue)
            }
            (command::NAME_INITIATE, CurveServerState::AwaitingInitiate(cookie_key)) => {
                let initiate = parse_initiate(&cookie_key, &self.our_lt_public, &body)?;
                #[cfg(feature = "crypt")]
                if self.supports_crypt {
                    check_downgrade(&initiate.peer_props)?;
                }

                self.authenticate(initiate, out)
            }
            (n, state) => Err(Error::HandshakeFailed(format!(
                "CURVE server state {state:?} cannot consume command {:?}",
                std::str::from_utf8(n).unwrap_or("<binary>")
            ))),
        }
    }

    /// Ask the authenticator about a verified client, or admit it without one.
    fn authenticate(
        &mut self,
        initiate: Initiate,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        let Initiate {
            session,
            mut peer_props,
            peer_lt_public,
        } = initiate;
        stamp_peer_key(&mut peer_props, peer_lt_public);

        let Some(auth) = &mut self.auth else {
            return self.send_ready(session, out, peer_props);
        };

        let peer = MechanismPeerInfo {
            public_key: peer_lt_public,
            identity: peer_props.identity.clone(),
            ..auth.peer_info(MechanismName::CURVE)
        };

        let Some(result) = auth.decide(peer) else {
            self.state = CurveServerState::AwaitingAuthentication(session, peer_props);
            return Ok(MechanismStep::Continue);
        };

        self.admit(result, session, out, peer_props)
    }

    pub(crate) fn complete_authentication(
        &mut self,
        result: AuthenticationResult,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        let Some(auth) = &mut self.auth else {
            return Err(no_pending_authentication());
        };

        auth.finish()?;
        let CurveServerState::AwaitingAuthentication(session, peer_props) = self.take_state()
        else {
            return Err(no_pending_authentication());
        };

        self.admit(result, session, out, peer_props)
    }

    fn admit(
        &mut self,
        result: AuthenticationResult,
        session: Session,
        out: &mut Vec<Command>,
        mut peer_props: PeerProperties,
    ) -> Result<MechanismStep> {
        check_authentication(&result, "CURVE", out)?;
        result.apply_to(&mut peer_props, MechanismName::CURVE);
        self.send_ready(session, out, peer_props)
    }

    fn send_ready(
        &mut self,
        session: Session,
        out: &mut Vec<Command>,
        peer_properties: PeerProperties,
    ) -> Result<MechanismStep> {
        let counter = next_counter(&mut self.out_counter, HANDSHAKE_COUNTER_EXHAUSTED)?;
        let nonce = nonce_short(NONCE_READY, counter);
        let metadata = command::encode_properties(&std::mem::take(&mut self.our_props))?;
        let ready_box = session.key.encrypt(&nonce, &metadata);

        let mut ready = BytesMut::with_capacity(8 + ready_box.len());
        ready.put_slice(&counter.to_be_bytes());
        ready.put_slice(&ready_box);
        out.push(Command::Unknown {
            name: Bytes::from_static(command::NAME_READY),
            body: ready.freeze(),
        });
        self.state = CurveServerState::Done(session);

        Ok(MechanismStep::Complete { peer_properties })
    }

    /// The MESSAGE transform, handed out once after READY.
    pub(crate) fn build_transform(&mut self) -> Result<CurveTransform> {
        match self.take_state() {
            CurveServerState::Done(session) => {
                Ok(session.into_transform(self.out_counter, Role::Server))
            }
            state => {
                self.state = state;
                Err(transform_unavailable())
            }
        }
    }

    fn take_state(&mut self) -> CurveServerState {
        std::mem::replace(&mut self.state, CurveServerState::Finished)
    }
}

/// Verify HELLO and build WELCOME. The new transient secret survives only
/// in the cookie sealed under `cookie_key`.
fn answer_hello(
    our_lt_secret: &StaticSecret,
    cookie_key: &CurveCookieKey,
    body: &[u8],
) -> Result<Bytes> {
    if body.len() != HELLO_LEN {
        return Err(Error::HandshakeFailed(format!(
            "CURVE HELLO has wrong length {}",
            body.len()
        )));
    }

    if body[..2] != [0x01, 0x00] {
        return Err(Error::HandshakeFailed(format!(
            "CURVE version mismatch {}.{}",
            body[0], body[1]
        )));
    }

    let (peer_eph_public, rest) = body[HELLO_KEY_OFFSET..]
        .split_first_chunk::<32>()
        .ok_or_else(hello_malformed)?;
    let (counter, signature_box) = rest.split_first_chunk::<8>().ok_or_else(hello_malformed)?;
    let peer_eph_public = PublicKey::from(*peer_eph_public);

    // Box of the client's transient key and our long-term key. It opens
    // HELLO and seals WELCOME.
    let hello_box = CurveBox::new(&peer_eph_public, our_lt_secret)?;
    let nonce = nonce_short(NONCE_HELLO, u64::from_be_bytes(*counter));
    let pt = hello_box
        .decrypt(&nonce, signature_box)
        .map_err(|_| Error::HandshakeFailed("CURVE HELLO signature invalid".into()))?;

    if pt.len() != 64 || pt.iter().any(|&b| b != 0) {
        return Err(Error::HandshakeFailed(
            "CURVE HELLO signature plaintext not 64 zeros".into(),
        ));
    }

    let our_eph_secret = StaticSecret::random();
    let our_eph_public = PublicKey::from(&our_eph_secret);
    let cookie = cookie_key.encrypt_cookie(
        peer_eph_public.as_bytes(),
        &Zeroizing::new(our_eph_secret.to_bytes()),
    );

    let mut welcome_suffix = [0u8; 16];
    rand::rng().fill_bytes(&mut welcome_suffix);
    let welcome_nonce = nonce_long(NONCE_WELCOME_PREFIX, &welcome_suffix);

    let mut welcome_pt = [0u8; 32 + COOKIE_LEN];
    welcome_pt[..32].copy_from_slice(our_eph_public.as_bytes());
    welcome_pt[32..].copy_from_slice(&cookie);
    let welcome_box = hello_box.encrypt(&welcome_nonce, &welcome_pt);

    let mut welcome = BytesMut::with_capacity(WELCOME_LEN);
    welcome.put_slice(&welcome_suffix);
    welcome.put_slice(&welcome_box);

    Ok(welcome.freeze())
}

fn hello_malformed() -> Error {
    Error::HandshakeFailed("CURVE HELLO malformed".into())
}

/// Open the cookie and the INITIATE box, and check the vouch.
fn parse_initiate(
    cookie_key: &CurveCookieKey,
    our_lt_public: &[u8; 32],
    body: &[u8],
) -> Result<Initiate> {
    let too_short = || Error::HandshakeFailed("CURVE INITIATE too short".into());
    let (cookie, rest) = body
        .split_first_chunk::<COOKIE_LEN>()
        .ok_or_else(too_short)?;
    let (counter, init_box) = rest.split_first_chunk::<8>().ok_or_else(too_short)?;

    let (peer_eph_public, our_eph_secret) = cookie_key.decrypt_cookie(cookie)?;
    let our_eph_secret = StaticSecret::from(*our_eph_secret);
    let session_box = CurveBox::new(&PublicKey::from(peer_eph_public), &our_eph_secret)?;

    let peer_counter = u64::from_be_bytes(*counter);
    let nonce = nonce_short(NONCE_INITIATE, peer_counter);
    let init_pt = session_box
        .decrypt(&nonce, init_box)
        .map_err(|_| Error::HandshakeFailed("CURVE INITIATE decrypt failed".into()))?;

    // INITIATE plaintext: client long-term key, vouch, then metadata.
    let Some((peer_lt_public, vouch)) = init_pt
        .get(..INITIATE_METADATA_OFFSET)
        .and_then(|head| head.split_first_chunk::<32>())
    else {
        return Err(Error::HandshakeFailed(
            "CURVE INITIATE plaintext too short".into(),
        ));
    };

    let vouch_box = CurveBox::new(&PublicKey::from(*peer_lt_public), &our_eph_secret)?;
    verify_vouch(&vouch_box, vouch, &peer_eph_public, our_lt_public)?;

    Ok(Initiate {
        session: Session {
            key: session_box,
            peer_counter,
        },
        peer_props: command::decode_properties(&init_pt[INITIATE_METADATA_OFFSET..])?,
        peer_lt_public: *peer_lt_public,
    })
}

/// A client has the property only if it supports CRYPT and read an older
/// version in our greeting. We sent 3.2, so somebody changed it.
#[cfg(feature = "crypt")]
fn check_downgrade(client: &PeerProperties) -> Result<()> {
    let supports_crypt =
        |(name, _): &(String, Bytes)| name.eq_ignore_ascii_case(super::CRYPT_SUPPORTED);
    if client.other.iter().any(supports_crypt) {
        return Err(Error::HandshakeFailed(
            "downgrade from CRYPT to CURVE detected".into(),
        ));
    }

    Ok(())
}

/// Check that the client's long-term key vouches for its transient key
/// toward this server. `vouch_box` is the box of the client's long-term key
/// and our transient key; `vouch` is the 16-byte nonce suffix and the box.
fn verify_vouch(
    vouch_box: &CurveBox,
    vouch: &[u8],
    peer_eph_public: &[u8; 32],
    our_lt_public: &[u8; 32],
) -> Result<()> {
    let invalid = || Error::HandshakeFailed("CURVE VOUCH invalid".into());
    let (vouch_suffix, sealed) = vouch.split_first_chunk::<16>().ok_or_else(invalid)?;
    let vouch_nonce = nonce_long(NONCE_VOUCH_PREFIX, vouch_suffix);
    let vouch_pt = vouch_box
        .decrypt(&vouch_nonce, sealed)
        .map_err(|_| invalid())?;

    if vouch_pt.len() != 64
        || vouch_pt[..32] != peer_eph_public[..]
        || vouch_pt[32..] != our_lt_public[..]
    {
        return Err(Error::HandshakeFailed(
            "CURVE VOUCH content mismatch".into(),
        ));
    }

    Ok(())
}
