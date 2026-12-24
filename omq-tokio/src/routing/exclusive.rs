use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::engine::signal::StateSignal;
use crate::engine::{
    ActorPeerDriverHandle, SendPipeConsumer, SendPipeError, SendPipeMode, SendPipeProducer,
};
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
        *self.lock_pipe() = None;
        self.peer_ready.notify_changed();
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
                    *guard = None;
                    self.peer_ready.notify_changed();
                    Err(omq_proto::error::TrySendError::Full(m))
                }
            },
            None => Err(omq_proto::error::TrySendError::Full(msg)),
        }
    }
}

/// Routes to one peer. As in libzmq, each `connect()` has a queue from the
/// start, which its connections borrow. A bound peer's queue ends with it.
#[derive(Debug)]
pub(crate) struct ExclusiveSend {
    /// The route whose pipe takes sends.
    route_id: Option<u64>,
    submitter: Submitter,
    /// Pipes of further connect routes, oldest first. One takes sends when
    /// its connection becomes the peer, or when the current route ends.
    waiting: Vec<(u64, SendPipeProducer)>,
    pipe_cap: usize,
    pipe_mode: SendPipeMode,
}

impl ExclusiveSend {
    pub(crate) fn new(options: &Options) -> Self {
        let (pipe_cap, pipe_mode) = super::connect_pipe_shape(options);
        Self {
            route_id: None,
            submitter: Submitter {
                pipe: Arc::new(Mutex::new(None)),
                peer_ready: Arc::new(StateSignal::new()),
                closed: Arc::new(AtomicBool::new(false)),
            },
            waiting: Vec::new(),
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
        #[cfg(feature = "dart")] dart: Option<omq_proto::SocketType>,
    ) -> SendPipeConsumer {
        let (tx, rx) = crate::engine::send_pipe_with_mode(self.pipe_cap, self.pipe_mode);
        #[cfg(feature = "dart")]
        let tx = super::with_dart(tx, dart);
        self.insert_connect_pipe(route_id, tx);

        rx
    }

    /// Route sends into a connect route's pipe, unless another route has them.
    pub(crate) fn insert_connect_pipe(&mut self, route_id: u64, tx: SendPipeProducer) {
        if self.route_id.is_some() {
            self.waiting.push((route_id, tx));
        } else {
            self.route_to(route_id, Some(tx));
        }
    }

    /// Stop routing into a route's pipe and hand back its producer.
    pub(crate) fn take_connect_pipe(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        // A rejected handshake can close while the admitted peer stays live.
        if self.route_id != Some(route_id) {
            return self.take_waiting(route_id);
        }

        if self.waiting.is_empty() {
            self.route_id = None;
            return self.replace_pipe(None);
        }

        let (next, tx) = self.waiting.remove(0);
        self.route_to(next, Some(tx))
    }

    /// Route sends to a ready connection. Returns the producer of a connect
    /// pipe that a direct inproc route replaces.
    pub(crate) fn connection_added(
        &mut self,
        route_id: u64,
        handle: &ActorPeerDriverHandle,
    ) -> Option<SendPipeProducer> {
        if self.route_id != Some(route_id) {
            // Another connect route holds messages for its own peer.
            let tx = self.take_waiting(route_id);
            let previous = self.route_id;
            let replaced = self.route_to(route_id, tx);
            if let (Some(previous), Some(tx)) = (previous, replaced) {
                self.waiting.insert(0, (previous, tx));
            }
        }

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
            return self.route_to(route_id, send_pipe);
        }

        None
    }

    pub(crate) fn connection_removed(&mut self, route_id: u64) {
        drop(self.take_connect_pipe(route_id));
    }

    pub(crate) fn shutdown(&mut self) {
        self.waiting.clear();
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
        self.waiting.iter().all(|(_, pipe)| pipe.is_empty())
            && self
                .submitter
                .lock_pipe()
                .as_ref()
                .is_none_or(SendPipeProducer::is_empty)
    }

    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        for (_, pipe) in &self.waiting {
            pipe.watch_close(progress);
        }

        if let Some(pipe) = self.submitter.lock_pipe().as_ref() {
            pipe.watch_close(progress);
        }
    }

    /// Give sends to `route_id`'s pipe. Returns the pipe that had them.
    fn route_to(
        &mut self,
        route_id: u64,
        tx: Option<SendPipeProducer>,
    ) -> Option<SendPipeProducer> {
        self.route_id = Some(route_id);
        self.replace_pipe(tx)
    }

    fn replace_pipe(&self, tx: Option<SendPipeProducer>) -> Option<SendPipeProducer> {
        let previous = std::mem::replace(&mut *self.submitter.lock_pipe(), tx);
        self.submitter.peer_ready.notify_changed();
        previous
    }

    fn take_waiting(&mut self, route_id: u64) -> Option<SendPipeProducer> {
        let index = self.waiting.iter().position(|(id, _)| *id == route_id)?;
        Some(self.waiting.remove(index).1)
    }
}

#[cfg(test)]
mod tests;
