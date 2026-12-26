use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::engine::signal::StateSignal;
use crate::engine::{ActorPeerDriverHandle, SendPipeError, SendPipeMode, SendPipeProducer};
use crate::routing::ConnectPipe;
use omq_proto::Options;
use omq_proto::error::Result;
use omq_proto::message::Message;

#[derive(Debug, Clone)]
pub(crate) struct Submitter {
    pipe: Arc<Mutex<Option<SendPipeProducer>>>,
    peer_ready: Arc<StateSignal>,
    closed: Arc<AtomicBool>,
}

impl Submitter {
    fn lock_pipe(&self) -> MutexGuard<'_, Option<SendPipeProducer>> {
        self.pipe.lock().expect("exclusive pipe")
    }

    pub(crate) fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let pipe = self.lock_pipe().take();
        self.peer_ready.notify_changed();
        drop(pipe);
    }

    pub(crate) async fn send(&self, mut msg: Message) -> Result<()> {
        while let Some(returned) = super::unsent(self.try_send(msg))? {
            msg = returned;
            self.wait_send_ready().await;
        }

        Ok(())
    }

    /// Whether `try_send` would find the peer pipe with space. A closed
    /// socket is ready.
    pub(crate) fn send_ready(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            || self
                .lock_pipe()
                .as_mut()
                .is_some_and(SendPipeProducer::can_accept)
    }

    pub(crate) async fn wait_send_ready(&self) {
        loop {
            let changed = {
                let guard = self.lock_pipe();
                crate::engine::signal::changed_since(
                    std::iter::once(crate::engine::signal::observe(self.peer_ready.clone()))
                        .chain(guard.iter().flat_map(SendPipeProducer::readiness)),
                )
            };

            if self.send_ready() {
                return;
            }

            changed.wait().await;
        }
    }

    /// Wait until a send may succeed. A replaced pipe or a new peer counts,
    /// so this watches both and rechecks after registering.
    pub(crate) async fn wait_send_progress(&self) {
        self.wait_send_ready().await;
    }

    pub(crate) fn try_send(
        &self,
        msg: Message,
    ) -> core::result::Result<(), omq_proto::error::TrySendError> {
        let mut guard = self.lock_pipe();
        // Checked under the lock: once a close has stopped admission and seen
        // the pipe empty, no send may add a message.
        if self.closed.load(Ordering::Acquire) {
            return Err(omq_proto::error::TrySendError::Closed);
        }

        match guard.as_mut() {
            Some(producer) => match producer.try_send(msg) {
                Ok(()) => Ok(()),
                #[cfg(feature = "dart")]
                Err(SendPipeError::Invalid(error)) => Err(omq_proto::TrySendError::Error(error)),
                Err(SendPipeError::Full(m)) => Err(omq_proto::error::TrySendError::Full(m)),
                Err(SendPipeError::Closed(m)) => {
                    let pipe = guard.take();
                    drop(guard);
                    self.peer_ready.notify_changed();
                    // Its messages end with it, which can run code of the
                    // application, so not under the lock.
                    drop(pipe);
                    Err(omq_proto::error::TrySendError::Full(m))
                }
            },
            None => Err(omq_proto::error::TrySendError::Full(msg)),
        }
    }
}

/// Routes to one peer. A connect route has a queue from the start, which its
/// connections borrow. As in libzmq, sends without a peer go there. With
/// several connect routes they wait, since any of them can yield the peer. A
/// bound peer's queue ends with it.
#[derive(Debug)]
pub(crate) struct ExclusiveSend {
    /// The route of the connected peer.
    peer: Option<u64>,
    /// The route that takes sends: the peer's, or the only connect route. Its
    /// pipe is with the submitter, or out of routing until the redial of a
    /// lost connection.
    current: Option<u64>,
    submitter: Submitter,
    connects: Vec<ConnectRoute>,
    /// Capacity of the next connect route's pipe.
    pub(super) pipe_cap: usize,
    pipe_mode: SendPipeMode,
}

#[derive(Debug)]
struct ConnectRoute {
    route_id: u64,
    /// The route's pipe while another route takes sends.
    waiting: Option<SendPipeProducer>,
}

impl ExclusiveSend {
    pub(crate) fn new(options: &Options) -> Self {
        let (pipe_cap, pipe_mode) = super::connect_pipe_shape(options);
        Self {
            peer: None,
            current: None,
            submitter: Submitter {
                pipe: Arc::new(Mutex::new(None)),
                peer_ready: Arc::new(StateSignal::new()),
                closed: Arc::new(AtomicBool::new(false)),
            },
            connects: Vec::new(),
            pipe_cap,
            pipe_mode,
        }
    }

    pub(crate) fn submitter(&self) -> Submitter {
        self.submitter.clone()
    }

    /// Allocate a connect-side pre-ready pipe. DART sockets pass their type so
    /// the pipe validates messages.
    pub(crate) fn make_connect_pipe(
        &mut self,
        route_id: u64,
        held: bool,
        #[cfg(feature = "dart")] dart: Option<omq_proto::SocketType>,
    ) -> ConnectPipe {
        let (tx, rx) = crate::engine::send_pipe_with_mode(self.pipe_cap, self.pipe_mode);
        #[cfg(feature = "dart")]
        let tx = super::with_dart(tx, dart);
        let (held, waiting) = if held {
            (Some(tx), None)
        } else {
            (None, Some(tx))
        };
        self.connects.push(ConnectRoute { route_id, waiting });
        self.route_without_peer();

        ConnectPipe { rx, held }
    }

    /// Give a redialed route its pipe back, under its new ID. Without `tx`, that
    /// follows.
    pub(crate) fn redial_connect_pipe(
        &mut self,
        from: u64,
        route_id: u64,
        tx: Option<SendPipeProducer>,
    ) {
        if let Some(route) = self.connect_route(from) {
            route.route_id = route_id;
            route.waiting = tx;
        } else {
            let waiting = tx;
            self.connects.push(ConnectRoute { route_id, waiting });
        }

        self.route_without_peer();
    }

    /// Stop routing into a route's pipe and hand back its producer. With
    /// `redials`, a connect route stays and gets it back.
    pub(crate) fn take_connect_pipe(
        &mut self,
        route_id: u64,
        redials: bool,
    ) -> Option<SendPipeProducer> {
        let pipe = if self.current == Some(route_id) {
            self.current = None;
            self.replace_pipe(None)
        } else {
            self.connect_route(route_id)
                .and_then(|route| route.waiting.take())
        };

        if !redials {
            self.connects.retain(|route| route.route_id != route_id);
        }

        // A rejected handshake can close while the admitted peer stays live.
        if self.peer == Some(route_id) {
            self.peer = None;
        }

        self.route_without_peer();
        pipe
    }

    /// Route sends to a ready connection. Returns the producer of a connect
    /// pipe that a direct inproc route replaces.
    pub(crate) fn connection_added(
        &mut self,
        route_id: u64,
        handle: &ActorPeerDriverHandle,
    ) -> Option<SendPipeProducer> {
        self.peer = Some(route_id);
        self.route_to(Some(route_id));

        // The connection borrows a connect route's pipe. A direct inproc
        // route replaces it, and delivers what it still holds first.
        let has_pipe = self.submitter.lock_pipe().is_some();
        if has_pipe && handle.routes.inproc.is_none() {
            return None;
        }

        let send_pipe = handle
            .routes
            .send_pipe
            .as_ref()
            .and_then(|pipe| pipe.lock().expect("exclusive send pipe").take());
        if send_pipe.is_some() {
            return self.replace_pipe(send_pipe);
        }

        None
    }

    pub(crate) fn connection_removed(&mut self, route_id: u64) {
        drop(self.take_connect_pipe(route_id, false));
    }

    pub(crate) fn shutdown(&mut self) {
        self.connects.clear();
        self.submitter.shutdown();
    }

    pub(crate) fn stop_admission(&self) {
        self.submitter.closed.store(true, Ordering::Release);
        if let Some(pipe) = self.submitter.lock_pipe().as_ref() {
            pipe.space_available().notify_changed();
        }

        self.submitter.peer_ready.notify_changed();
    }

    pub(crate) fn is_drained(&self) -> bool {
        self.current_is_drained() && !self.waiting_pipes().any(|pipe| !pipe.is_empty())
    }

    /// The peer's route, if it has nothing left to send while a connect route
    /// still holds messages from before. That one gets its connection only
    /// after this one's ends: the socket has one peer.
    pub(crate) fn finished_route(&self) -> Option<u64> {
        if self.is_drained() || !self.current_is_drained() {
            return None;
        }

        self.peer
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        for pipe in self.waiting_pipes() {
            pipe.watch_close(progress);
        }

        if let Some(pipe) = self.submitter.lock_pipe().as_ref() {
            pipe.watch_close(progress);
        }
    }

    fn current_is_drained(&self) -> bool {
        self.submitter
            .lock_pipe()
            .as_ref()
            .is_none_or(SendPipeProducer::is_empty)
    }

    fn waiting_pipes(&self) -> impl Iterator<Item = &SendPipeProducer> {
        self.connects
            .iter()
            .filter_map(|route| route.waiting.as_ref())
    }

    fn connect_route(&mut self, route_id: u64) -> Option<&mut ConnectRoute> {
        self.connects
            .iter_mut()
            .find(|route| route.route_id == route_id)
    }

    /// Without a peer, sends go to the only connect route, if there is one.
    fn route_without_peer(&mut self) {
        if self.peer.is_none() {
            let only = match self.connects.as_slice() {
                [route] => Some(route.route_id),
                _ => None,
            };
            self.route_to(only);
        }
    }

    /// Give sends to a route, with its pipe if it has one. A connect route
    /// that had them keeps its pipe for its own peer.
    fn route_to(&mut self, route_id: Option<u64>) {
        if self.current != route_id {
            let replaced = self.replace_pipe(None);
            let previous = std::mem::replace(&mut self.current, route_id);
            if let Some(route) = previous.and_then(|previous| self.connect_route(previous)) {
                route.waiting = replaced;
            }
        }

        let pipe = route_id
            .and_then(|route_id| self.connect_route(route_id))
            .and_then(|route| route.waiting.take());
        if pipe.is_some() {
            self.replace_pipe(pipe);
        }
    }

    fn replace_pipe(&self, tx: Option<SendPipeProducer>) -> Option<SendPipeProducer> {
        let previous = std::mem::replace(&mut *self.submitter.lock_pipe(), tx);
        self.submitter.peer_ready.notify_changed();
        previous
    }
}

#[cfg(test)]
mod tests;
