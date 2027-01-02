//! CURVE client handshake: HELLO, INITIATE, and READY verification.

use bytes::{BufMut, Bytes, BytesMut};
use rand::Rng;
use x25519_dalek::{PublicKey, StaticSecret};

use super::super::{CurveKeypair, CurvePublicKey, MechanismName, MechanismStep, try_error_command};
use super::{
    CurveBox, CurveTransform, HANDSHAKE_COUNTER_EXHAUSTED, HELLO_LEN, NONCE_HELLO, NONCE_INITIATE,
    NONCE_READY, NONCE_VOUCH_PREFIX, NONCE_WELCOME_PREFIX, Role, Session, WELCOME_LEN,
    next_counter, nonce_long, nonce_short, stamp_peer_key, transform_unavailable,
};
use crate::error::{Error, Result};
use crate::proto::command::{self, Command, PeerProperties};

/// WELCOME box plaintext offset of the cookie, after S'.
const WELCOME_COOKIE_OFFSET: usize = 32;

pub(crate) struct CurveClient {
    /// Tell the server that we support CRYPT too.
    #[cfg(feature = "crypt")]
    pub(crate) supports_crypt: bool,
    out_counter: u64,
    state: CurveClientState,
}

impl std::fmt::Debug for CurveClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CurveClient")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// Client handshake phase. Each variant holds only the secrets the rest of
/// the handshake needs; INITIATE drops the long-term and transient secrets.
enum CurveClientState {
    /// HELLO not yet sent.
    Init(ClientKeys),
    /// HELLO sent.
    AwaitingWelcome(PendingHello),
    /// INITIATE sent.
    AwaitingReady(PendingInitiate),
    /// READY verified; the transform takes the session.
    Done(Session),
    /// The transform took the session, or a step failed.
    Finished,
}

impl std::fmt::Debug for CurveClientState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Init(_) => "Init",
            Self::AwaitingWelcome(_) => "AwaitingWelcome",
            Self::AwaitingReady(_) => "AwaitingReady",
            Self::Done(_) => "Done",
            Self::Finished => "Finished",
        })
    }
}

/// Long-term keys and the transient secret of one connection attempt.
struct ClientKeys {
    our_lt_secret: StaticSecret,
    our_lt_public: PublicKey,
    peer_lt_public: PublicKey,
    our_eph_secret: StaticSecret,
}

/// What INITIATE needs once WELCOME arrives.
struct PendingHello {
    keys: ClientKeys,
    our_eph_public: PublicKey,
    /// Box of our transient key and the server's long-term key. It sealed
    /// HELLO and opens WELCOME.
    hello_box: CurveBox,
    our_props: PeerProperties,
}

/// What READY verification needs.
struct PendingInitiate {
    /// Box of both transient keys.
    session_box: CurveBox,
    peer_lt_public: [u8; 32],
}

impl CurveClient {
    #[expect(clippy::needless_pass_by_value)]
    pub(crate) fn new(our_keypair: CurveKeypair, server_public: CurvePublicKey) -> Self {
        let keys = ClientKeys {
            our_lt_secret: StaticSecret::from(*our_keypair.secret.as_bytes()),
            our_lt_public: PublicKey::from(*our_keypair.public.as_bytes()),
            peer_lt_public: PublicKey::from(*server_public.as_bytes()),
            our_eph_secret: StaticSecret::random(),
        };

        Self {
            #[cfg(feature = "crypt")]
            supports_crypt: false,
            out_counter: 0,
            state: CurveClientState::Init(keys),
        }
    }

    pub(crate) fn start(
        &mut self,
        out: &mut Vec<Command>,
        our_props: PeerProperties,
    ) -> Result<()> {
        let CurveClientState::Init(keys) = self.take_state() else {
            return Err(Error::HandshakeFailed("CURVE client started twice".into()));
        };
        #[cfg(feature = "crypt")]
        let our_props = self.announce_crypt(our_props);

        let hello_box = CurveBox::new(&keys.peer_lt_public, &keys.our_eph_secret)?;
        let our_eph_public = PublicKey::from(&keys.our_eph_secret);
        let counter = next_counter(&mut self.out_counter, HANDSHAKE_COUNTER_EXHAUSTED)?;

        out.push(Command::Unknown {
            name: Bytes::from_static(command::NAME_HELLO),
            body: build_hello(&hello_box, &our_eph_public, counter),
        });
        self.state = CurveClientState::AwaitingWelcome(PendingHello {
            keys,
            our_eph_public,
            hello_box,
            our_props,
        });

        Ok(())
    }

    #[cfg(feature = "crypt")]
    fn announce_crypt(&self, mut our_props: PeerProperties) -> PeerProperties {
        if self.supports_crypt {
            our_props.add(super::CRYPT_SUPPORTED, Bytes::new());
        }

        our_props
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
                "CURVE client got unexpected command: {:?}",
                cmd.kind()
            )));
        };

        // A failed step leaves `Finished`, so its secrets are wiped.
        match (name.as_ref(), self.take_state()) {
            (command::NAME_WELCOME, CurveClientState::AwaitingWelcome(hello)) => {
                let counter = next_counter(&mut self.out_counter, HANDSHAKE_COUNTER_EXHAUSTED)?;
                let (initiate, pending) = answer_welcome(&hello, &body, counter)?;
                out.push(Command::Unknown {
                    name: Bytes::from_static(command::NAME_INITIATE),
                    body: initiate,
                });
                self.state = CurveClientState::AwaitingReady(pending);

                Ok(MechanismStep::Continue)
            }
            (command::NAME_READY, CurveClientState::AwaitingReady(pending)) => {
                let (peer_properties, session) = parse_ready(pending, &body)?;
                self.state = CurveClientState::Done(session);

                Ok(MechanismStep::Complete { peer_properties })
            }
            (n, state) => Err(Error::HandshakeFailed(format!(
                "CURVE client state {state:?} cannot consume command {:?}",
                std::str::from_utf8(n).unwrap_or("<binary>")
            ))),
        }
    }

    /// The MESSAGE transform, handed out once after READY.
    pub(crate) fn build_transform(&mut self) -> Result<CurveTransform> {
        match self.take_state() {
            CurveClientState::Done(session) => {
                Ok(session.into_transform(self.out_counter, Role::Client))
            }
            state => {
                self.state = state;
                Err(transform_unavailable())
            }
        }
    }

    fn take_state(&mut self) -> CurveClientState {
        std::mem::replace(&mut self.state, CurveClientState::Finished)
    }
}

fn build_hello(hello_box: &CurveBox, our_eph_public: &PublicKey, counter: u64) -> Bytes {
    let nonce = nonce_short(NONCE_HELLO, counter);
    let signature_box = hello_box.encrypt(&nonce, &[0u8; 64]);

    let mut body = BytesMut::with_capacity(HELLO_LEN);
    body.put_u8(0x01);
    body.put_u8(0x00);
    body.put_bytes(0, 72);
    body.put_slice(our_eph_public.as_bytes());
    body.put_slice(&counter.to_be_bytes());
    body.put_slice(&signature_box);

    body.freeze()
}

/// Open WELCOME and build INITIATE with nonce `counter`.
fn answer_welcome(
    hello: &PendingHello,
    body: &[u8],
    counter: u64,
) -> Result<(Bytes, PendingInitiate)> {
    let Some((welcome_suffix, welcome_box)) = body
        .split_first_chunk::<16>()
        .filter(|_| body.len() == WELCOME_LEN)
    else {
        return Err(Error::HandshakeFailed(format!(
            "CURVE WELCOME has wrong length {}",
            body.len()
        )));
    };

    let nonce = nonce_long(NONCE_WELCOME_PREFIX, welcome_suffix);
    let pt = hello
        .hello_box
        .decrypt(&nonce, welcome_box)
        .map_err(|_| Error::HandshakeFailed("CURVE WELCOME decrypt failed".into()))?;
    let (peer_eph_public, cookie) = pt
        .split_first_chunk::<WELCOME_COOKIE_OFFSET>()
        .ok_or_else(|| Error::HandshakeFailed("CURVE WELCOME plaintext too short".into()))?;
    let peer_eph_public = PublicKey::from(*peer_eph_public);

    let keys = &hello.keys;
    let session_box = CurveBox::new(&peer_eph_public, &keys.our_eph_secret)?;
    let vouch = build_vouch(hello, &peer_eph_public)?;

    // INITIATE plaintext: client long-term key, vouch, then metadata.
    let metadata = command::encode_properties(&hello.our_props)?;
    let mut init_pt = Vec::with_capacity(32 + vouch.len() + metadata.len());
    init_pt.extend_from_slice(keys.our_lt_public.as_bytes());
    init_pt.extend_from_slice(&vouch);
    init_pt.extend_from_slice(&metadata);

    let nonce = nonce_short(NONCE_INITIATE, counter);
    let init_box = session_box.encrypt(&nonce, &init_pt);

    let mut initiate = BytesMut::with_capacity(cookie.len() + 8 + init_box.len());
    initiate.put_slice(cookie);
    initiate.put_slice(&counter.to_be_bytes());
    initiate.put_slice(&init_box);

    let pending = PendingInitiate {
        session_box,
        peer_lt_public: *keys.peer_lt_public.as_bytes(),
    };

    Ok((initiate.freeze(), pending))
}

/// The vouch: nonce suffix(16), then the box of our transient key and the
/// server's long-term key. RFC 26 seals it from our long-term secret to
/// the server's transient key, not its long-term one.
fn build_vouch(hello: &PendingHello, peer_eph_public: &PublicKey) -> Result<Vec<u8>> {
    let keys = &hello.keys;
    let mut vouch_suffix = [0u8; 16];
    rand::rng().fill_bytes(&mut vouch_suffix);
    let vouch_nonce = nonce_long(NONCE_VOUCH_PREFIX, &vouch_suffix);

    let mut vouch_pt = [0u8; 64];
    vouch_pt[..32].copy_from_slice(hello.our_eph_public.as_bytes());
    vouch_pt[32..].copy_from_slice(keys.peer_lt_public.as_bytes());

    let vouch_box =
        CurveBox::new(peer_eph_public, &keys.our_lt_secret)?.encrypt(&vouch_nonce, &vouch_pt);
    let mut vouch = Vec::with_capacity(vouch_suffix.len() + vouch_box.len());
    vouch.extend_from_slice(&vouch_suffix);
    vouch.extend_from_slice(&vouch_box);

    Ok(vouch)
}

fn parse_ready(pending: PendingInitiate, body: &[u8]) -> Result<(PeerProperties, Session)> {
    let Some((counter, ready_box)) = body.split_first_chunk::<8>() else {
        return Err(Error::HandshakeFailed("CURVE READY too short".into()));
    };

    let peer_counter = u64::from_be_bytes(*counter);
    let nonce = nonce_short(NONCE_READY, peer_counter);
    let pt = pending
        .session_box
        .decrypt(&nonce, ready_box)
        .map_err(|_| Error::HandshakeFailed("CURVE READY decrypt failed".into()))?;
    let mut props = command::decode_properties(&pt)?;
    stamp_peer_key(&mut props, pending.peer_lt_public);

    let session = Session {
        key: pending.session_box,
        peer_counter,
    };

    Ok((props, session))
}
