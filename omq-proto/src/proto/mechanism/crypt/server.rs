//! CRYPT server handshake: SELECT, WELCOME, and READY or ERROR.

use rand::CryptoRng;
use zeroize::Zeroizing;

use super::super::auth::authentication_error;
use super::super::{
    AuthenticationResult, AuthenticationStatus, Authenticator, MechanismName, MechanismPeerInfo,
    MechanismStep, ServerAuth, XWingKeypair, XWingPublicKey, no_pending_authentication,
};
use super::kem::{self, CIPHERTEXT_LEN, EncapsulationKey, PUBLIC_KEY_LEN};
use super::schedule::{KeySchedule, Negotiation};
use super::{
    BOX_TAG_LEN, BoxKey, Bytes, BytesMut, Command, CryptSuite, CryptTransform, HELLO_PREFIX,
    NONCE_ERROR, NONCE_HELLO, NONCE_INITIATE, NONCE_READY, NONCE_WELCOME, PeerProperties, Prologue,
    Result, SessionKeys, WELCOME_PREFIX, command, failed, negotiation, no_prologue,
    peer_properties, split_command, transform_unavailable, unexpected,
};
use crate::proto::command::{self as wire, NAME_ERROR, NAME_HELLO, NAME_INITIATE};
use crate::proto::command::{NAME_OFFER, NAME_READY, NAME_WELCOME};
use crate::proto::is_compatible;

/// ERROR reason for metadata that we do not accept, as in libzmq.
const REFUSED_METADATA: &str = "Invalid metadata";

pub(crate) struct CryptServer {
    /// Admission after INITIATE; `None` admits every client.
    pub(crate) auth: Option<ServerAuth>,
    our_props: PeerProperties,
    state: ServerState,
}

impl std::fmt::Debug for CryptServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CryptServer")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// Server handshake phase. Each variant holds only the secrets the rest of
/// the handshake needs.
enum ServerState {
    /// Waiting for OFFER.
    Init(XWingKeypair, Option<Box<Prologue>>),
    /// SELECT sent.
    AwaitingHello(XWingKeypair, KeySchedule),
    /// WELCOME sent. The client has not yet proved that it owns its key.
    AwaitingInitiate(SessionKeys, Option<XWingPublicKey>),
    /// INITIATE verified; the authenticator decision is pending.
    AwaitingAuthentication(SessionKeys, PeerProperties),
    /// READY sent; the transform takes the session keys.
    Done(SessionKeys),
    /// The transform took the session keys, or a step failed.
    Finished,
}

impl std::fmt::Debug for ServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Init(..) => "Init",
            Self::AwaitingHello(..) => "AwaitingHello",
            Self::AwaitingInitiate(..) => "AwaitingInitiate",
            Self::AwaitingAuthentication(..) => "AwaitingAuthentication",
            Self::Done(_) => "Done",
            Self::Finished => "Finished",
        })
    }
}

/// The answer to a valid HELLO.
struct Welcome {
    command: Command,
    session: SessionKeys,
    client_public: Option<XWingPublicKey>,
}

impl CryptServer {
    pub(crate) fn new(
        our_keypair: XWingKeypair,
        authenticator: Option<Authenticator>,
        peer_address: Option<String>,
    ) -> Self {
        Self {
            auth: authenticator.map(|callback| ServerAuth::new(callback, peer_address)),
            our_props: PeerProperties::default(),
            state: ServerState::Init(our_keypair, None),
        }
    }

    /// Set the greetings. Required before [`Self::start`].
    pub(crate) fn set_prologue(&mut self, prologue: Prologue) {
        if let ServerState::Init(_, slot) = &mut self.state {
            *slot = Some(Box::new(prologue));
        }
    }

    pub(crate) fn start(&mut self, our_props: PeerProperties) -> Result<()> {
        if matches!(self.state, ServerState::Init(_, None)) {
            return Err(no_prologue());
        }

        self.our_props = our_props;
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
            (NAME_OFFER, ServerState::Init(our_keypair, prologue)) => {
                let prologue = prologue.ok_or_else(no_prologue)?;
                let (select, schedule) = answer_offer(&our_keypair, &prologue, &body)?;
                out.push(select);
                self.state = ServerState::AwaitingHello(our_keypair, schedule);

                Ok(MechanismStep::Continue)
            }
            (NAME_HELLO, ServerState::AwaitingHello(our_keypair, schedule)) => {
                let welcome = answer_hello(&our_keypair, schedule, &body, rng)?;
                out.push(welcome.command);
                self.state = ServerState::AwaitingInitiate(welcome.session, welcome.client_public);

                Ok(MechanismStep::Continue)
            }
            (NAME_INITIATE, ServerState::AwaitingInitiate(session, client_public)) => {
                let metadata = session.client.open(NONCE_INITIATE, "INITIATE", &body)?;
                let peer_props = peer_properties(metadata, client_public.clone())?;
                self.check_socket_type(&peer_props, &session, out)?;

                self.authenticate(session, peer_props, client_public, out)
            }
            (name, state) => Err(unexpected(name, &state)),
        }
    }

    /// Refuse a client whose socket type does not fit ours. This must happen
    /// before READY, which ERROR replaces.
    fn check_socket_type(
        &self,
        peer_props: &PeerProperties,
        session: &SessionKeys,
        out: &mut Vec<Command>,
    ) -> Result<()> {
        let (ours, peer) = (self.our_props.socket_type, peer_props.socket_type);
        if ours.zip(peer).is_some_and(|(a, b)| is_compatible(a, b)) {
            return Ok(());
        }

        out.push(refusal(&session.server, REFUSED_METADATA));
        Err(failed(format!(
            "client has an incompatible socket type: ours={ours:?} peer={peer:?}"
        )))
    }

    /// Ask the authenticator about a verified client, or admit it without one.
    fn authenticate(
        &mut self,
        session: SessionKeys,
        peer_props: PeerProperties,
        client_public: Option<XWingPublicKey>,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        let Some(auth) = &mut self.auth else {
            return self.send_ready(session, peer_props, out);
        };

        let peer = MechanismPeerInfo {
            crypt_suite: Some(CryptSuite::XWingKey),
            xwing_public_key: client_public,
            identity: peer_props.identity.clone(),
            ..auth.peer_info(MechanismName::CRYPT)
        };

        let Some(result) = auth.decide(peer) else {
            self.state = ServerState::AwaitingAuthentication(session, peer_props);
            return Ok(MechanismStep::Continue);
        };

        self.admit(result, session, peer_props, out)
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
        let ServerState::AwaitingAuthentication(session, peer_props) = self.take_state() else {
            return Err(no_pending_authentication());
        };

        self.admit(result, session, peer_props, out)
    }

    fn admit(
        &mut self,
        result: AuthenticationResult,
        session: SessionKeys,
        mut peer_props: PeerProperties,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        match result.status {
            AuthenticationStatus::Success => {}
            // No ERROR, so that the client tries again.
            AuthenticationStatus::TemporaryFailure | AuthenticationStatus::InternalError => {
                return Err(authentication_error(&result, "CRYPT"));
            }
            status => {
                out.push(refusal(&session.server, status.code()));
                return Err(authentication_error(&result, "CRYPT"));
            }
        }

        result.apply_to(&mut peer_props, MechanismName::CRYPT);
        self.send_ready(session, peer_props, out)
    }

    fn send_ready(
        &mut self,
        session: SessionKeys,
        peer_properties: PeerProperties,
        out: &mut Vec<Command>,
    ) -> Result<MechanismStep> {
        let metadata = wire::encode_properties(&std::mem::take(&mut self.our_props))?;
        let ready = session.server.seal(NONCE_READY, &metadata);
        out.push(command(NAME_READY, ready));
        self.state = ServerState::Done(session);

        Ok(MechanismStep::Complete { peer_properties })
    }

    /// The MESSAGE transform, handed out once after READY.
    pub(crate) fn build_transform(&mut self) -> Result<CryptTransform> {
        match self.take_state() {
            ServerState::Done(session) => Ok(CryptTransform::of_server(session)),
            state => {
                self.state = state;
                Err(transform_unavailable())
            }
        }
    }

    const fn take_state(&mut self) -> ServerState {
        std::mem::replace(&mut self.state, ServerState::Finished)
    }
}

/// The ERROR that takes the place of READY.
fn refusal(server: &BoxKey, reason: &str) -> Command {
    let mut text = vec![u8::try_from(reason.len()).expect("our reasons are short")];
    text.extend_from_slice(reason.as_bytes());

    command(NAME_ERROR, server.seal(NONCE_ERROR, &text))
}

/// Choose a suite and build SELECT. Returns it with the started schedule.
fn answer_offer(
    our_keypair: &XWingKeypair,
    prologue: &Prologue,
    offer: &Bytes,
) -> Result<(Command, KeySchedule)> {
    let suite = negotiation::choose(offer)?;
    let select = negotiation::select(suite);
    let (_, body) = split_command(select.clone())?;
    let negotiation = Negotiation {
        prologue,
        offer,
        select: &body,
    };

    Ok((
        select,
        KeySchedule::new(suite, &negotiation, our_keypair.public()),
    ))
}

/// Verify HELLO and build WELCOME.
fn answer_hello(
    our_keypair: &XWingKeypair,
    mut schedule: KeySchedule,
    body: &[u8],
    rng: &mut impl CryptoRng,
) -> Result<Welcome> {
    let hello = HelloParts::split(body)?;

    schedule.mix_hash(&[HELLO_PREFIX, hello.transient, hello.ciphertext]);
    schedule.mix_key(&kem::decapsulate(our_keypair.secret(), hello.ciphertext)?);
    let text = schedule
        .derive(b"HELLO")
        .open(NONCE_HELLO, "HELLO", hello.hello_box)?;
    schedule.mix_hash(&[hello.hello_box]);

    let (ciphertext, secret) = EncapsulationKey::parse(hello.transient)
        .map_err(failed)?
        .encapsulate(rng);
    schedule.mix_hash(&[WELCOME_PREFIX, &ciphertext]);
    schedule.mix_key(&secret);
    let welcome_key = schedule.derive(b"WELCOME");

    // The split checked the length, so a key is complete or absent.
    let (client_public, client_ciphertext, client_secret) =
        match text.first_chunk::<PUBLIC_KEY_LEN>() {
            Some(key) => {
                let (ciphertext, secret) = EncapsulationKey::parse(key)
                    .map_err(failed)?
                    .encapsulate(rng);
                (
                    Some(XWingPublicKey::from_valid(key)),
                    ciphertext.to_vec(),
                    secret,
                )
            }
            None => (None, Vec::new(), Zeroizing::new([0; 32])),
        };
    let welcome_box = welcome_key.seal(NONCE_WELCOME, &client_ciphertext);
    schedule.mix_hash(&[&welcome_box]);
    schedule.mix_key(&client_secret);

    let mut welcome = BytesMut::with_capacity(ciphertext.len() + welcome_box.len());
    welcome.extend_from_slice(&ciphertext);
    welcome.extend_from_slice(&welcome_box);

    Ok(Welcome {
        command: command(NAME_WELCOME, welcome.freeze()),
        session: schedule.finish(),
        client_public,
    })
}

/// The fields of a HELLO body with a valid length.
struct HelloParts<'a> {
    transient: &'a [u8; PUBLIC_KEY_LEN],
    ciphertext: &'a [u8; CIPHERTEXT_LEN],
    hello_box: &'a [u8],
}

impl<'a> HelloParts<'a> {
    fn split(body: &'a [u8]) -> Result<Self> {
        let wrong_length = || failed(format!("HELLO has wrong length {}", body.len()));
        let (transient, rest) = body.split_first_chunk().ok_or_else(wrong_length)?;
        let (ciphertext, hello_box) = rest.split_first_chunk().ok_or_else(wrong_length)?;

        if ![BOX_TAG_LEN, BOX_TAG_LEN + PUBLIC_KEY_LEN].contains(&hello_box.len()) {
            return Err(wrong_length());
        }

        Ok(Self {
            transient,
            ciphertext,
            hello_box,
        })
    }
}
