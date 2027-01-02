//! CRYPT client handshake: OFFER, HELLO, INITIATE, and the server's answer.

use rand::CryptoRng;
use zeroize::Zeroizing;

use super::super::{MechanismName, MechanismStep, XWingKeypair, XWingPublicKey};
use super::kem::{self, CIPHERTEXT_LEN, EncapsulationKey};
use super::schedule::{KeySchedule, Negotiation};
use super::{
    BOX_TAG_LEN, BoxKey, Bytes, BytesMut, Command, CryptTransform, Error, HELLO_PREFIX,
    NONCE_ERROR, NONCE_HELLO, NONCE_INITIATE, NONCE_READY, NONCE_WELCOME, PeerProperties, Prologue,
    Result, SessionKeys, WELCOME_PREFIX, command, failed, negotiation, no_prologue,
    peer_properties, split_command, transform_unavailable, unexpected,
};
use crate::error::HandshakeRefusal;
use crate::proto::command::{self as wire, NAME_ERROR, NAME_HELLO, NAME_INITIATE};
use crate::proto::command::{NAME_READY, NAME_SELECT, NAME_WELCOME};

/// Octets of a HELLO body before its box: C', ciphertext for S.
pub(super) const HELLO_HEADER_LEN: usize = XWingPublicKey::LEN + CIPHERTEXT_LEN;

pub(crate) struct CryptClient {
    state: ClientState,
}

impl std::fmt::Debug for CryptClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CryptClient")
            .field("state", &self.state)
            .finish()
    }
}

/// Client handshake phase. Each variant holds only the secrets the rest of
/// the handshake needs.
enum ClientState {
    /// OFFER not yet sent.
    Init(ClientKeys, Option<Box<Prologue>>),
    /// OFFER sent.
    AwaitingSelect(Box<PendingOffer>),
    /// HELLO sent.
    AwaitingWelcome(Box<PendingHello>),
    /// INITIATE sent. The server proved that it owns the key.
    AwaitingAnswer(SessionKeys, XWingPublicKey),
    /// READY verified; the transform takes the session keys.
    Done(SessionKeys),
    /// The transform took the session keys, or a step failed.
    Finished,
}

impl std::fmt::Debug for ClientState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Init(..) => "Init",
            Self::AwaitingSelect(_) => "AwaitingSelect",
            Self::AwaitingWelcome(_) => "AwaitingWelcome",
            Self::AwaitingAnswer(..) => "AwaitingAnswer",
            Self::Done(_) => "Done",
            Self::Finished => "Finished",
        })
    }
}

struct ClientKeys {
    server_public: XWingPublicKey,
    /// `None` for an anonymous client.
    our_keypair: Option<XWingKeypair>,
}

/// What SELECT needs.
struct PendingOffer {
    keys: ClientKeys,
    prologue: Prologue,
    /// Body of our OFFER.
    offer: Bytes,
    our_props: PeerProperties,
}

/// What WELCOME needs.
struct PendingHello {
    keys: ClientKeys,
    transient: XWingKeypair,
    schedule: KeySchedule,
    our_props: PeerProperties,
}

impl CryptClient {
    pub(crate) const fn new(
        server_public: XWingPublicKey,
        our_keypair: Option<XWingKeypair>,
    ) -> Self {
        let keys = ClientKeys {
            server_public,
            our_keypair,
        };

        Self {
            state: ClientState::Init(keys, None),
        }
    }

    /// Set the greetings. Required before [`Self::start`].
    pub(crate) fn set_prologue(&mut self, prologue: Prologue) {
        if let ClientState::Init(_, slot) = &mut self.state {
            *slot = Some(Box::new(prologue));
        }
    }

    pub(crate) fn start(
        &mut self,
        out: &mut Vec<Command>,
        our_props: PeerProperties,
    ) -> Result<()> {
        let ClientState::Init(keys, prologue) = self.take_state() else {
            return Err(failed("client started twice"));
        };
        let prologue = *prologue.ok_or_else(no_prologue)?;

        let offer = negotiation::offer();
        let (_, body) = split_command(offer.clone())?;
        out.push(offer);
        self.state = ClientState::AwaitingSelect(Box::new(PendingOffer {
            keys,
            prologue,
            offer: body,
            our_props,
        }));

        Ok(())
    }

    pub(crate) fn on_command(
        &mut self,
        cmd: Command,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        self.on_command_with(cmd, out, &mut kem::os_rng())
    }

    pub(super) fn on_command_with(
        &mut self,
        cmd: Command,
        out: &mut Vec<Command>,
        rng: &mut impl CryptoRng,
    ) -> Result<MechanismStep> {
        let (name, body) = split_command(cmd)?;

        // A failed step leaves `Finished`, so its secrets are wiped.
        match (name.as_ref(), self.take_state()) {
            (NAME_SELECT, ClientState::AwaitingSelect(pending)) => {
                let (hello, pending) = answer_select(*pending, &body, rng)?;
                out.push(hello);
                self.state = ClientState::AwaitingWelcome(Box::new(pending));

                Ok(MechanismStep::Continue)
            }
            (NAME_WELCOME, ClientState::AwaitingWelcome(pending)) => {
                let (initiate, session, server_public) = answer_welcome(*pending, &body)?;
                out.push(initiate);
                self.state = ClientState::AwaitingAnswer(session, server_public);

                Ok(MechanismStep::Continue)
            }
            (NAME_READY, ClientState::AwaitingAnswer(session, server_public)) => {
                let metadata = session.server.open(NONCE_READY, "READY", &body)?;
                let peer_properties = peer_properties(metadata, Some(server_public))?;
                self.state = ClientState::Done(session);

                Ok(MechanismStep::Complete { peer_properties })
            }
            (NAME_ERROR, ClientState::AwaitingAnswer(session, _)) => {
                Err(open_refusal(&session.server, &body)?)
            }
            (name, state) => Err(unexpected(name, &state)),
        }
    }

    /// The MESSAGE transform, handed out once after READY.
    pub(crate) fn build_transform(&mut self) -> Result<CryptTransform> {
        match self.take_state() {
            ClientState::Done(session) => Ok(CryptTransform::of_client(session)),
            state => {
                self.state = state;
                Err(transform_unavailable())
            }
        }
    }

    const fn take_state(&mut self) -> ClientState {
        std::mem::replace(&mut self.state, ClientState::Finished)
    }
}

/// Check SELECT and build HELLO.
fn answer_select(
    pending: PendingOffer,
    select: &Bytes,
    rng: &mut impl CryptoRng,
) -> Result<(Command, PendingHello)> {
    let PendingOffer {
        keys,
        prologue,
        offer,
        our_props,
    } = pending;
    let suite = negotiation::check_select(select)?;
    let negotiation = Negotiation {
        prologue: &prologue,
        offer: &offer,
        select,
    };
    let mut schedule = KeySchedule::new(suite, &negotiation, &keys.server_public);

    let transient = XWingKeypair::generate_from(rng);
    let (ciphertext, secret) = EncapsulationKey::parse(keys.server_public.as_bytes())
        .map_err(failed)?
        .encapsulate(rng);

    let permanent: &[u8] = match &keys.our_keypair {
        Some(keypair) => keypair.public().as_bytes(),
        None => &[],
    };
    let mut hello = BytesMut::with_capacity(HELLO_HEADER_LEN + BOX_TAG_LEN + permanent.len());
    hello.extend_from_slice(transient.public().as_bytes());
    hello.extend_from_slice(&ciphertext);

    schedule.mix_hash(&[HELLO_PREFIX, &hello]);
    schedule.mix_key(&secret);
    let hello_box = schedule.derive(b"HELLO").seal(NONCE_HELLO, permanent);
    schedule.mix_hash(&[&hello_box]);
    hello.extend_from_slice(&hello_box);

    let pending = PendingHello {
        keys,
        transient,
        schedule,
        our_props,
    };

    Ok((command(NAME_HELLO, hello.freeze()), pending))
}

/// Open WELCOME and build INITIATE. Returns it with the session keys and
/// the server's key.
fn answer_welcome(
    pending: PendingHello,
    body: &[u8],
) -> Result<(Command, SessionKeys, XWingPublicKey)> {
    let PendingHello {
        keys,
        transient,
        mut schedule,
        our_props,
    } = pending;

    let text_len = keys.our_keypair.as_ref().map_or(0, |_| CIPHERTEXT_LEN);
    let (ciphertext, welcome_box) = body
        .split_first_chunk::<CIPHERTEXT_LEN>()
        .filter(|(_, rest)| rest.len() == BOX_TAG_LEN + text_len)
        .ok_or_else(|| failed(format!("WELCOME has wrong length {}", body.len())))?;

    schedule.mix_hash(&[WELCOME_PREFIX, ciphertext]);
    schedule.mix_key(&kem::decapsulate(transient.secret(), ciphertext)?);
    let text = schedule
        .derive(b"WELCOME")
        .open(NONCE_WELCOME, "WELCOME", welcome_box)?;
    schedule.mix_hash(&[welcome_box]);

    let client_secret = match &keys.our_keypair {
        Some(keypair) => {
            let ciphertext = text
                .first_chunk::<CIPHERTEXT_LEN>()
                .ok_or_else(|| failed("WELCOME box has wrong length"))?;
            kem::decapsulate(keypair.secret(), ciphertext)?
        }
        None => Zeroizing::new([0; 32]),
    };
    schedule.mix_key(&client_secret);

    let session = schedule.finish();
    let metadata = wire::encode_properties(&our_props)?;
    let initiate = session.client.seal(NONCE_INITIATE, &metadata);

    Ok((
        command(NAME_INITIATE, initiate),
        session,
        keys.server_public,
    ))
}

/// The refusal in an ERROR that the server sealed. An ERROR that does not
/// open or parse is no refusal: the client may try again.
pub(super) fn open_refusal(server: &BoxKey, body: &[u8]) -> Result<Error> {
    let text = server.open(NONCE_ERROR, "ERROR", body)?;
    let reason = text
        .split_first()
        .filter(|(len, reason)| usize::from(**len) == reason.len())
        .map(|(_, reason)| String::from_utf8_lossy(reason).into_owned())
        .ok_or_else(|| failed("ERROR has a malformed reason"))?;

    Ok(Error::HandshakeRefused(std::sync::Arc::new(
        HandshakeRefusal {
            mechanism: MechanismName::CRYPT,
            reason,
        },
    )))
}
