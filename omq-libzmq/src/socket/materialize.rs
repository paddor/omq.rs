//! Backend socket creation on first bind or connect, and the receive pump.

use std::ffi::c_int;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use omq_tokio::AuthenticationStatus;
use omq_tokio::engine::{AuthenticatedRecvReceiver, LatestReceiver, RingDrain, StateSignal};
use omq_tokio::proto::PeerProperties;
use tokio::sync::mpsc::error::TryRecvError;

use super::OmqSocket;
use crate::error::ETERM;
use crate::notify::{NotifyHandle, PlatformNotifyHandle};
use crate::opts::{MechanismOverlay, SocketOverlay, ZapOverlay};

/// Where a ZAP socket's messages wait, each with the properties of its peer.
#[derive(Debug)]
pub(crate) enum AuthenticatedMessages {
    Queued(AuthenticatedRecvReceiver),
    /// With `ZMQ_CONFLATE`.
    Latest(LatestReceiver),
}

impl AuthenticatedMessages {
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Queued(receiver) => receiver.is_empty(),
            Self::Latest(receiver) => receiver.is_empty(),
        }
    }

    pub(crate) fn try_recv(
        &mut self,
    ) -> Result<Option<(omq_tokio::Message, Arc<PeerProperties>)>, c_int> {
        match self {
            Self::Queued(receiver) => match receiver.try_recv() {
                Ok(item) => Ok(Some(item.into_parts())),
                Err(TryRecvError::Empty) => Ok(None),
                Err(TryRecvError::Disconnected) => Err(ETERM),
            },
            // UDP senders have no properties.
            Self::Latest(receiver) => Ok(receiver
                .try_recv()
                .map(|(message, properties)| (message, properties.unwrap_or_default()))),
        }
    }
}

/// Dual yring consumers for the recv path.
#[derive(Debug)]
pub(crate) struct RecvConsumers {
    /// Filled directly by one peer's `ConnectionDriver`.
    pub fast: yring::Consumer<omq_tokio::Message>,
    /// Filled by the recv pump task (fallback for second+ peers). Stays empty
    /// for `ZMQ_PAIR` and `ZMQ_CHANNEL`: their connections all get a ring of
    /// their own, which takes the place of `fast` when its turn comes.
    pub pump: yring::Consumer<omq_tokio::Message>,
    fast_drain: RingDrain,
    pump_drain: RingDrain,
    prefer_pump: bool,
    /// With `ZMQ_CONFLATE`. No ring gets a message then.
    latest: Option<LatestReceiver>,
}

impl RecvConsumers {
    pub(crate) fn new(
        fast: yring::Consumer<omq_tokio::Message>,
        pump: yring::Consumer<omq_tokio::Message>,
    ) -> Self {
        Self {
            fast,
            pump,
            fast_drain: RingDrain::default(),
            pump_drain: RingDrain::default(),
            prefer_pump: false,
            latest: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.fast.is_empty()
            && self.pump.is_empty()
            && self.latest.as_ref().is_none_or(LatestReceiver::is_empty)
    }

    fn take_latest(&self) -> Option<omq_tokio::Message> {
        let (message, _) = self.latest.as_ref()?.try_recv()?;
        Some(message)
    }

    /// Pop the next message, alternating sources while both have data.
    ///
    /// Consumed slots return to producers in LWM batches. The flag reports
    /// that a producer waiting for space must be woken; an empty result has
    /// already released every consumed slot.
    #[expect(
        clippy::len_zero,
        reason = "is_empty registers waiters; this snapshot only selects the next source"
    )]
    pub(crate) fn try_pop(&mut self) -> (Option<omq_tokio::Message>, bool) {
        // This length snapshot selects the next source only. Failed pops
        // still register both rings' empty waiters before the caller parks.
        let mut wake = false;
        if self.prefer_pump && self.pump.len() > 0 {
            self.prefer_pump = false;
            let (message, released) = self.pump_drain.pop(&mut self.pump);
            if message.is_some() {
                return (message, released);
            }
            wake = released;
        }

        let (message, released) = self.fast_drain.pop(&mut self.fast);
        wake |= released;
        if message.is_some() {
            self.prefer_pump = true;
            return (message, wake);
        }

        self.prefer_pump = false;
        let (message, released) = self.pump_drain.pop(&mut self.pump);
        (message.or_else(|| self.take_latest()), wake | released)
    }

    /// Move on to the next ring once a departed peer's is empty. Rings that
    /// stayed empty are skipped.
    pub(crate) fn refresh(&mut self, config: Option<&Arc<omq_tokio::engine::RecvSinkConfig>>) {
        while self.fast.is_disconnected()
            && let Some(config) = config
            && let Some(consumer) = config.try_take_pending_consumer()
        {
            self.fast = consumer;
            self.fast_drain = RingDrain::default();
        }
    }
}

/// ZAP-related overlay values, snapshotted under the overlay lock.
struct ZapSettings {
    mechanism: MechanismOverlay,
    zap: ZapOverlay,
    identity: Bytes,
}

/// Overlay values read under one lock when the backend socket is created.
struct MaterializeSettings {
    opts: omq_tokio::Options,
    recv_hwm: usize,
    queue_without_ready_peer: bool,
    zap: ZapSettings,
}

impl MaterializeSettings {
    fn from_overlay(overlay: &SocketOverlay) -> Self {
        let opts = overlay.to_options();

        Self {
            recv_hwm: opts.recv_queue_capacity(),
            opts,
            queue_without_ready_peer: !overlay.immediate,
            zap: ZapSettings {
                mechanism: overlay.mechanism.clone(),
                zap: overlay.zap.clone(),
                identity: overlay.identity.clone(),
            },
        }
    }
}

/// Route server-side authentication through the context's ZAP handler. PLAIN
/// always needs the handler, NULL only takes part with a domain. A CURVE server
/// without a domain asks a handler that is bound and lets every peer in while
/// there is none, as in libzmq. Returns whether messages carry the properties
/// that the handler gave their peer.
fn configure_zap_authentication(
    sock: &Arc<OmqSocket>,
    opts: &mut omq_tokio::Options,
    zap_settings: ZapSettings,
) -> Result<bool, c_int> {
    let ZapSettings {
        mechanism,
        zap: ZapOverlay { domain, enforce },
        identity,
    } = zap_settings;

    let has_domain = !domain.is_empty();
    let (uses_zap, needs_handler) = match mechanism {
        MechanismOverlay::PlainServer => (true, true),
        MechanismOverlay::CurveServer { .. } => (true, has_domain),
        MechanismOverlay::Null => (has_domain, true),
        _ => return Ok(false),
    };

    if enforce && !has_domain {
        return Err(libc::EINVAL);
    }
    if !uses_zap {
        return Ok(false);
    }

    let zap = Arc::clone(&sock.ctx.zap);
    // A connection keeps the receive path of its socket, so the cheaper one
    // stays for servers that start without a handler.
    let keeps_properties = needs_handler || zap.is_bound();
    let without_handler = if needs_handler {
        // The client tries again, and the handler may be there by then.
        AuthenticationStatus::TemporaryFailure
    } else {
        AuthenticationStatus::Success
    };
    let timeout = opts
        .handshake_timeout
        .unwrap_or(std::time::Duration::from_secs(30));

    let authenticator = omq_tokio::Authenticator::new_with_result(move |peer| {
        let query = crate::zap::ZapQuery {
            domain: &domain,
            address: peer.peer_address.as_deref().unwrap_or(""),
            identity: &identity,
            peer,
            without_handler,
        };

        let mut result = zap.authorize(&query, timeout);
        // For `zmq_msg_gets`. A peer cannot claim this property itself.
        let address = query.address.parse::<std::net::IpAddr>();
        result.metadata.push((
            "Peer-Address".into(),
            address.map_or(Bytes::new(), |address| address.to_string().into()),
        ));
        result
    });

    let setup = std::mem::replace(&mut opts.mechanism, omq_tokio::MechanismSetup::Null);
    opts.mechanism = with_authenticator(setup, authenticator);
    Ok(keeps_properties)
}

/// Hand a server mechanism's authentication to `authenticator`.
fn with_authenticator(
    setup: omq_tokio::MechanismSetup,
    authenticator: omq_tokio::Authenticator,
) -> omq_tokio::MechanismSetup {
    match setup {
        omq_tokio::MechanismSetup::Null => omq_tokio::MechanismSetup::NullServer { authenticator },
        omq_tokio::MechanismSetup::PlainServer { .. } => {
            omq_tokio::MechanismSetup::PlainServer { authenticator }
        }
        omq_tokio::MechanismSetup::CurveServer {
            our_keypair,
            mut options,
        } => {
            options.authenticator = Some(authenticator);
            omq_tokio::MechanismSetup::CurveServer {
                our_keypair,
                options,
            }
        }
        other => other,
    }
}

/// Send and receive calls on a socket without endpoints. libzmq treats it
/// as a socket without peers, so the backend socket is created for it.
/// That fixes the options that bind and connect would fix. ZAP handler
/// sockets have no backend socket.
#[inline]
pub(crate) fn materialize_for_io(sock: &Arc<OmqSocket>) -> Result<(), c_int> {
    // Relaxed: only this socket's application thread materializes it. Of a
    // thread-safe socket, another thread may be in the middle of that.
    let started = sock.endpoints.bound_or_connected.load(Ordering::Relaxed);
    let ready = started && (sock.shared.is_none() || sock.inner.get().is_some());
    if ready || sock.is_zap_handler() {
        return Ok(());
    }
    ensure_materialized(sock)
}

/// Create the omq-tokio socket unless it exists, with the topics that were
/// subscribed or joined so far. Called on the first bind, connect, send or
/// receive, so that options set after `zmq_socket` and before that call take
/// effect.
pub(crate) fn ensure_materialized(sock: &Arc<OmqSocket>) -> Result<(), c_int> {
    if sock.inner.get().is_some() {
        return Ok(());
    }

    let _setup = sock.endpoints.setup.lock().map_err(|_| ETERM)?;
    if sock.inner.get().is_none() {
        materialize(sock)?;
        apply_early_topics(sock)?;
    }
    Ok(())
}

fn apply_early_topics(sock: &OmqSocket) -> Result<(), c_int> {
    let topics = {
        let mut topics = sock.endpoints.early_topics.lock().map_err(|_| ETERM)?;
        std::mem::take(&mut *topics)
    };
    let Some(inner) = sock.inner.get().filter(|_| !topics.is_empty()) else {
        return Ok(());
    };

    super::run_on_socket(sock, inner, move |s| async move {
        for change in topics {
            // Without peers there is nothing to wait for.
            s.change_topics(change, None).await?;
        }
        Ok(())
    })
}

/// Materialize the omq-tokio socket on the io thread with current overlay
/// options, then start the recv pump. The caller holds the setup lock.
fn materialize(sock: &Arc<OmqSocket>) -> Result<(), c_int> {
    if sock.is_zap_handler() {
        return Err(libc::EINVAL);
    }

    let Some(ctx) = sock.ctx.io_context().cloned() else {
        return Err(ETERM);
    };

    let MaterializeSettings {
        mut opts,
        recv_hwm,
        queue_without_ready_peer,
        zap,
    } = {
        let overlay = sock.overlay.lock().map_err(|_| ETERM)?;
        MaterializeSettings::from_overlay(&overlay)
    };

    let needs_zap = configure_zap_authentication(sock, &mut opts, zap)?;
    opts.validate().map_err(|_| libc::EINVAL)?;

    sock.endpoints
        .bound_or_connected
        .store(true, Ordering::Release);
    // Relaxed: `inner` is set after this.
    sock.send
        .queue_without_ready_peer
        .store(queue_without_ready_peer, Ordering::Relaxed);

    let socket_type = sock.socket_type;

    let (fast_prod, fast_cons) = omq_tokio::engine::queue_ring(recv_hwm);
    let (pump_prod, pump_cons) = omq_tokio::engine::queue_ring(recv_hwm);
    // Other threads may poll the socket already.
    let _turn = sock.recv_turn();
    // `zmq_close` in another thread ends what it finds when it has the turn. If
    // it had it before, nobody would end what follows.
    if let Some(errno) = sock.ended() {
        return Err(errno);
    }
    // SAFETY: this thread has the receive turn.
    *unsafe { sock.recv.consumers.get() } = Some(RecvConsumers::new(fast_cons, pump_cons));

    let recv_space = Arc::new(StateSignal::new());
    let _ = sock.recv.space.set(recv_space.clone());

    let recv_sink_cfg = build_recv_sink(sock, recv_hwm, needs_zap, fast_prod, recv_space.clone());
    let _ = sock.recv.sink_config.set(recv_sink_cfg.clone());

    // Enter the tokio runtime context so that Socket::new (which calls
    // tokio::spawn internally for its driver task) and the recv pump
    // spawn below are scheduled on the context's runtime.
    crate::blocking::enter(ctx.handle(), || {
        let inner = Arc::new(ctx.socket_for_libzmq(socket_type, opts, Some(recv_sink_cfg)));
        if !queue_without_ready_peer {
            inner.queue_only_for_connections();
        }

        if let Some(latest) = inner.latest_receiver(recv_signal(sock)) {
            receive_latest(sock, latest);
        } else {
            let recv_pump = spawn_recv_pump(sock, &inner, pump_prod, recv_space);
            let _ = sock.recv.pump.set(recv_pump);
        }

        super::monitor::attach_monitor(sock, &inner)?;
        let _ = sock.inner.set(inner);
        crate::opts::apply_req_rules(sock)
    })
}

/// Tells the application that messages wait.
fn recv_signal(sock: &Arc<OmqSocket>) -> Arc<dyn Fn() + Send + Sync> {
    let notify = sock.notify.clone();
    Arc::new(move || notify.signal_recv())
}

/// Receive from the messages that a conflating socket keeps itself. They come
/// on no other way, so no pump runs.
fn receive_latest(sock: &OmqSocket, latest: LatestReceiver) {
    // SAFETY: the caller has the receive turn.
    let authenticated = unsafe { sock.recv.authenticated.get() };
    if authenticated.is_some() {
        *authenticated = Some(AuthenticatedMessages::Latest(latest));
        return;
    }

    // SAFETY: as above.
    if let Some(consumers) = unsafe { sock.recv.consumers.get() } {
        consumers.latest = Some(latest);
    }
}

/// Build the direct receive sink. ZAP sockets use bounded per-peer rings
/// that retain authentication properties; other sockets use the SPSC yring.
fn build_recv_sink(
    sock: &Arc<OmqSocket>,
    cap: usize,
    needs_zap: bool,
    fast_prod: yring::Producer<omq_tokio::Message>,
    recv_space: Arc<StateSignal>,
) -> Arc<omq_tokio::engine::RecvSinkConfig> {
    let signal_cb = recv_signal(sock);
    let recv_sink = if needs_zap {
        let (sink, receiver) = omq_tokio::engine::RecvSink::authenticated(cap, signal_cb.clone());
        // SAFETY: the caller has the receive turn.
        *unsafe { sock.recv.authenticated.get() } = Some(AuthenticatedMessages::Queued(receiver));

        sink
    } else {
        omq_tokio::engine::RecvSink::Yring(omq_tokio::engine::YringSink {
            producer: fast_prod,
            signal: Box::new({
                let f = signal_cb.clone();
                move || f()
            }),
            space: recv_space.clone(),
        })
    };

    Arc::new(omq_tokio::engine::RecvSinkConfig::new(
        recv_sink, signal_cb, recv_space, cap,
    ))
}

/// Relay complete transport items into the pump yring. Request/reply
/// validation and admission belong to the application receive path.
/// Handles peers whose drivers push to the internal receive queues.
/// For the single-peer case, the `async_channel` stays empty
/// and this task idles. Must run inside the context runtime.
fn spawn_recv_pump(
    sock: &Arc<OmqSocket>,
    inner: &Arc<omq_tokio::Socket>,
    mut pump_prod: yring::Producer<omq_tokio::Message>,
    recv_space: Arc<StateSignal>,
) -> tokio::task::JoinHandle<()> {
    let s_recv = inner.clone();
    let pump_notify = sock.notify.clone();

    tokio::spawn(async move {
        while let Ok(msg) = s_recv.recv_for_external_recv().await {
            push_to_pump(&mut pump_prod, msg, &pump_notify, &recv_space).await;
        }
    })
}

async fn push_to_pump(
    prod: &mut yring::Producer<omq_tokio::Message>,
    msg: omq_tokio::Message,
    notify: &PlatformNotifyHandle,
    space: &StateSignal,
) {
    let mut m = msg;
    loop {
        match prod.push(m) {
            Ok(()) => break,
            Err(returned) => m = returned,
        }

        // Full: watch for space, then retry once so a pop between the two
        // pushes cannot be missed.
        let seen = space.generation();
        let changed = space.changed_after(seen);
        tokio::pin!(changed);

        match prod.push(m) {
            Ok(()) => break,
            Err(returned) => {
                m = returned;
                changed.await;
            }
        }
    }

    if let yring::FlushResult::Flushed {
        was_empty: true, ..
    } = prod.flush_and_check()
    {
        notify.signal_recv();
    }
}
