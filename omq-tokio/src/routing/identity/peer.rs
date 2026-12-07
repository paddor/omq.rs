//! Read-mostly PEER routes. Churn publishes a new table; unrelated sends never
//! acquire the table-update lock. Each peer serializes only its own producer.

use crate::engine::SendPipeProducer;
use crate::engine::send_pipe::SendPreparation;
use crate::routing::peer_outbound::PeerOutbound;
use arc_swap::{ArcSwap, ArcSwapOption};
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{
    Arc, Bytes, Error, FxHashMap, Message, Mutex, PeerTarget, Result, SendPipeError, SendRetry,
    StateSignal, TrySendError,
};

type Table = FxHashMap<Bytes, Arc<Route>>;

#[derive(Debug)]
pub(super) struct PeerRoutes {
    table: ArcSwapOption<Table>,
    update: Mutex<()>,
    admission_closed: AtomicBool,
}

#[derive(Debug)]
struct Route {
    id: u64,
    target: Mutex<Option<PeerTarget>>,
    space: Option<Arc<StateSignal>>,
    lanes: Mutex<Vec<Weak<Lane>>>,
    max_bytes: Option<usize>,
}

impl Route {
    fn new(id: u64, target: PeerTarget) -> Self {
        Self {
            id,
            lanes: Mutex::new(Vec::new()),
            max_bytes: match &target {
                PeerTarget::Pipe(pipe) => pipe.peer_max_bytes(),
                _ => None,
            },
            space: match &target {
                PeerTarget::Pipe(pipe) if pipe.peer_max_bytes().is_some() => {
                    Some(pipe.registration_space())
                }
                _ => target.space_available(),
            },
            target: Mutex::new(Some(target)),
        }
    }

    fn retire(&self) -> Vec<PeerTarget> {
        let mut retired: Vec<_> = self
            .target
            .lock()
            .expect("peer send queue poisoned")
            .take()
            .into_iter()
            .collect();

        for lane in self
            .lanes
            .lock()
            .expect("peer lanes poisoned")
            .iter()
            .filter_map(Weak::upgrade)
        {
            if let Some(producer) = lane.producer.lock().expect("peer producer poisoned").take() {
                // The route table is published before these producers drop and
                // wake waiters. Old cached tables retain no payload queues.
                retired.push(PeerTarget::Pipe(producer));
            }
        }

        retired
    }

    fn notify_retired(&self) {
        if let Some(space) = &self.space {
            space.notify_changed();
        }
    }

    /// Offer a message to this clone's lane producer for the route, or to the
    /// shared target. Returns the result and the signal to wait on if full.
    fn push(
        &self,
        lane: Option<&Lane>,
        message: Message,
        preparation: SendPreparation,
        data: &crate::engine::data_inbox::SenderLanes,
    ) -> (
        core::result::Result<(), SendPipeError>,
        Option<Arc<StateSignal>>,
    ) {
        // The wait signal is needed only when the send is refused.
        if let Some(lane) = lane {
            let mut producer = lane.producer.lock().expect("peer producer poisoned");
            return match producer.as_mut() {
                Some(producer) => {
                    let result = producer.try_send_prepared(message, preparation);
                    let space = result.is_err().then(|| producer.space_available());
                    (result, space)
                }
                None => (Err(SendPipeError::Closed(message)), None),
            };
        }

        let mut target = self.target.lock().expect("peer send queue poisoned");
        match target.as_mut() {
            Some(target) => {
                let result = target.try_send_prepared(message, preparation, data);
                let space = if result.is_err() {
                    target.space_available()
                } else {
                    None
                };
                (result, space)
            }
            None => (Err(SendPipeError::Closed(message)), None),
        }
    }

    fn ready(&self) -> bool {
        let target = self.target.lock().expect("peer send queue poisoned");
        match target.as_ref() {
            None => true,
            Some(PeerTarget::Pipe(pipe) | PeerTarget::RepInproc(pipe)) => {
                pipe.peer_registration_ready()
            }
            // Non-pipe targets use generation-based waits instead.
            Some(_) => false,
        }
    }
}

#[derive(Debug)]
struct Lane {
    producer: Mutex<Option<SendPipeProducer>>,
}

/// How one PEER send picks its route and prepares the message.
#[derive(Clone, Copy)]
struct SendAddress<'a> {
    /// Explicit routing identity, or `None` to read it from the first frame.
    identity: Option<&'a [u8]>,
    /// Unknown identities fail instead of dropping the message.
    mandatory: bool,
    preparation: SendPreparation,
}

/// Each Socket clone owns its cache. Only registration changes the cache;
/// sends lock only that clone's destination producer, never the route table.
#[derive(Debug)]
pub(super) struct SenderLanes {
    data: crate::engine::data_inbox::SenderLanes,
    table: Arc<ArcSwap<FxHashMap<u64, Arc<Lane>>>>,
    update: Arc<Mutex<()>>,
}

impl Default for SenderLanes {
    fn default() -> Self {
        Self {
            data: crate::engine::data_inbox::SenderLanes::default(),
            table: Arc::new(ArcSwap::from_pointee(FxHashMap::default())),
            update: Arc::new(Mutex::new(())),
        }
    }
}

impl Clone for SenderLanes {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl SenderLanes {
    pub(super) fn clone_shared(&self) -> Self {
        Self {
            data: self.data.clone_shared(),
            table: self.table.clone(),
            update: self.update.clone(),
        }
    }

    /// Run `send` with this clone's lane for `route`, registering the lane on
    /// first use. The cached lane is borrowed, not cloned, on the hot path.
    fn with_lane<R>(
        &self,
        route: &Route,
        routes: &Table,
        send: impl FnOnce(Option<&Lane>) -> R,
    ) -> core::result::Result<R, Option<Arc<StateSignal>>> {
        if route.max_bytes.is_none() {
            return Ok(send(None));
        }

        if let Some(lane) = self.table.load().get(&route.id) {
            return Ok(send(Some(lane)));
        }

        let lane = self.register(route, routes)?;
        Ok(send(lane.as_deref()))
    }

    #[cold]
    fn register(
        &self,
        route: &Route,
        routes: &Table,
    ) -> core::result::Result<Option<Arc<Lane>>, Option<Arc<StateSignal>>> {
        let _update = self.update.lock().expect("sender routes poisoned");
        let current = self.table.load();

        if let Some(lane) = current.get(&route.id) {
            return Ok(Some(lane.clone()));
        }

        let mut registrations = route.lanes.lock().expect("peer lanes poisoned");
        let target = route.target.lock().expect("peer send queue poisoned");

        let Some(PeerTarget::Pipe(root)) = target.as_ref() else {
            return Ok(None);
        };

        let Some(producer) = root.register_peer_lane() else {
            return Err(Some(root.registration_space()));
        };

        let lane = Arc::new(Lane {
            producer: Mutex::new(Some(producer)),
        });
        registrations.retain(|lane| lane.strong_count() != 0);
        registrations.push(Arc::downgrade(&lane));
        let mut next = (**current).clone();
        // Reconnect churn cannot accumulate retired generations in idle caches.
        next.retain(|id, _| routes.values().any(|route| route.id == *id));
        next.insert(route.id, lane.clone());
        self.table.store(Arc::new(next));

        Ok(Some(lane))
    }
}

impl PeerRoutes {
    pub(super) fn new() -> Self {
        Self {
            table: ArcSwapOption::from(Some(Arc::new(Table::default()))),
            update: Mutex::new(()),
            admission_closed: AtomicBool::new(false),
        }
    }

    pub(super) fn insert(&self, id: u64, identity: Bytes, target: PeerTarget) {
        let update = self.update.lock().expect("peer routes poisoned");
        let current = self.table.load();

        let Some(current) = current.as_ref() else {
            drop(update);
            drop(target);
            return;
        };

        let mut next = (**current).clone();
        let previous = next.insert(identity, Arc::new(Route::new(id, target)));
        let retired = previous.as_ref().map(|route| route.retire());
        self.table.store(Some(Arc::new(next)));
        drop(update);

        // Publish before waking old waiters. Payload release must not run under
        // the update lock or a peer's producer lock.
        if let Some(previous) = previous {
            previous.notify_retired();
        }

        drop(retired);
    }

    pub(super) fn remove(&self, id: u64) {
        let update = self.update.lock().expect("peer routes poisoned");
        let current = self.table.load();

        let Some(current) = current.as_ref() else {
            return;
        };

        let Some((identity, route)) = current.iter().find(|(_, route)| route.id == id) else {
            return;
        };

        let route = route.clone();
        let mut next = (**current).clone();
        next.remove(identity);
        let retired = route.retire();
        self.table.store(Some(Arc::new(next)));

        drop(update);
        route.notify_retired();
        drop(retired);
    }

    pub(super) fn shutdown(&self) {
        self.admission_closed.store(true, Ordering::Release);
        let update = self.update.lock().expect("peer routes poisoned");
        let current = self.table.swap(None);
        let retired: Vec<_> = current
            .iter()
            .flat_map(|table| table.values())
            .flat_map(|route| route.retire())
            .collect();
        drop(update);

        for route in current.iter().flat_map(|table| table.values()) {
            route.notify_retired();
        }

        drop(retired);
    }

    pub(super) fn stop_admission(&self) {
        self.admission_closed.store(true, Ordering::Release);
        let table = self.table.load();

        for route in table.iter().flat_map(|table| table.values()) {
            route.notify_retired();
            for lane in route
                .lanes
                .lock()
                .expect("peer lanes poisoned")
                .iter()
                .filter_map(Weak::upgrade)
            {
                if let Some(producer) = lane
                    .producer
                    .lock()
                    .expect("peer producer poisoned")
                    .as_ref()
                {
                    producer.space_available().notify_changed();
                }
            }

            if let Some(space) = route
                .target
                .lock()
                .expect("peer target poisoned")
                .as_ref()
                .and_then(PeerTarget::space_available)
            {
                space.notify_changed();
            }
        }
    }

    pub(super) fn peer_for_identity(&self, identity: &[u8]) -> Option<u64> {
        self.table
            .load()
            .as_ref()?
            .get(identity)
            .map(|route| route.id)
    }

    pub(super) fn is_drained(&self) -> bool {
        self.table.load().as_ref().is_none_or(|table| {
            table.values().all(|route| {
                let root_empty = route
                    .target
                    .lock()
                    .expect("peer send queue poisoned")
                    .as_ref()
                    .is_none_or(PeerTarget::is_empty);

                root_empty
                    && route
                        .lanes
                        .lock()
                        .expect("peer lanes poisoned")
                        .iter()
                        .all(|lane| {
                            lane.upgrade().is_none_or(|lane| {
                                lane.producer
                                    .lock()
                                    .expect("peer producer poisoned")
                                    .as_ref()
                                    .is_none_or(SendPipeProducer::is_empty)
                            })
                        })
            })
        })
    }

    pub(super) fn watch_close(&self, progress: &Arc<StateSignal>) {
        if let Some(table) = self.table.load().as_ref() {
            for route in table.values() {
                if let Some(target) = route
                    .target
                    .lock()
                    .expect("peer send queue poisoned")
                    .as_ref()
                {
                    target.watch_close(progress);
                }

                for lane in route
                    .lanes
                    .lock()
                    .expect("peer lanes poisoned")
                    .iter()
                    .filter_map(Weak::upgrade)
                {
                    if let Some(producer) = lane
                        .producer
                        .lock()
                        .expect("peer producer poisoned")
                        .as_ref()
                    {
                        producer.watch_close(progress);
                    }
                }
            }
        }
    }

    pub(super) fn try_send(
        &self,
        message: Message,
        mandatory: bool,
        lanes: &SenderLanes,
    ) -> core::result::Result<(), TrySendError> {
        let address = SendAddress {
            identity: None,
            mandatory,
            preparation: SendPreparation::StripIdentity,
        };

        match self.try_send_inner(address, message, lanes) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(SendRetry::Full(message, _))) => Err(TrySendError::Full(message)),
            Err(Error::Closed) => Err(TrySendError::Closed),
            Err(error) => Err(TrySendError::Error(error)),
        }
    }

    pub(super) fn try_send_to(
        &self,
        identity: &[u8],
        message: Message,
        mandatory: bool,
        lanes: &SenderLanes,
    ) -> Result<core::result::Result<(), SendRetry>> {
        let address = SendAddress {
            identity: Some(identity),
            mandatory,
            preparation: SendPreparation::Plain,
        };

        self.try_send_inner(address, message, lanes)
    }

    fn try_send_inner(
        &self,
        address: SendAddress<'_>,
        mut message: Message,
        lanes: &SenderLanes,
    ) -> Result<core::result::Result<(), SendRetry>> {
        if self.admission_closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }

        // One replacement retry keeps churn from turning a send into an
        // unbounded loop. The async caller yields on a further replacement.
        for _ in 0..2 {
            let table = self.table.load();
            let table = table.as_ref().ok_or(Error::Closed)?;
            let identity = address
                .identity
                .or_else(|| message.part_slice(0))
                .ok_or(Error::Unroutable)?;

            let Some(route) = table.get(identity) else {
                return if address.mandatory {
                    Err(Error::Unroutable)
                } else {
                    Ok(Ok(()))
                };
            };

            if route
                .max_bytes
                .is_some_and(|limit| address.preparation.bytes(&message) > limit)
            {
                return Err(Error::Protocol(
                    "PEER message exceeds connection byte budget".into(),
                ));
            }

            let mut pending = Some(message);
            let pushed = lanes.with_lane(route, table, |lane| {
                let message = pending.take().expect("unsent message");
                route.push(lane, message, address.preparation, &lanes.data)
            });

            let (result, space) = match pushed {
                Ok(pushed) => pushed,
                Err(space) => {
                    let message = pending.take().expect("unsent message");
                    return Ok(Err(SendRetry::Full(message, space)));
                }
            };

            match result {
                Ok(()) => return Ok(Ok(())),
                #[cfg(feature = "dart")]
                Err(SendPipeError::Invalid(error)) => return Err(error),
                Err(SendPipeError::Full(message)) => {
                    return Ok(Err(SendRetry::Full(message, space)));
                }
                Err(SendPipeError::Closed(returned)) => {
                    self.remove(route.id);
                    message = returned;
                }
            }
        }

        Ok(Err(SendRetry::Full(message, None)))
    }

    pub(super) async fn wait_send_progress(&self, message: &Message, lanes: &SenderLanes) {
        if self.admission_closed.load(Ordering::Acquire) {
            return;
        }

        let Some(identity) = message.part_slice(0) else {
            return;
        };

        let route = self
            .table
            .load()
            .as_ref()
            .and_then(|table| table.get(identity).cloned());
        let Some(route) = route else { return };

        let lane = lanes.table.load().get(&route.id).cloned();
        if let Some(lane) = lane {
            self.wait_lane_space(&lane).await;
            return;
        }

        let outbound = route
            .target
            .lock()
            .expect("peer target poisoned")
            .as_ref()
            .and_then(|target| target.outbound(&lanes.data));

        if let Some(outbound) = outbound {
            self.wait_outbound_space(&route, &outbound).await;
            return;
        }

        self.wait_route_space(&route).await;
    }

    /// Wait until this clone's lane producer drains below its low-water mark,
    /// is replaced or dies, or admission closes.
    async fn wait_lane_space(&self, lane: &Lane) {
        let waiting = {
            let producer = lane.producer.lock().expect("peer producer poisoned");
            producer.as_ref().map(SendPipeProducer::space_available)
        };

        let Some(space) = waiting else {
            return;
        };

        space
            .wait_until(|| {
                if self.admission_closed.load(Ordering::Acquire) {
                    return true;
                }

                lane.producer
                    .lock()
                    .expect("peer producer poisoned")
                    .as_ref()
                    .is_none_or(|p| {
                        !Arc::ptr_eq(&space, &p.space_available())
                            || !p.is_alive()
                            || p.is_below_lwm()
                    })
            })
            .await;
    }

    async fn wait_outbound_space(&self, route: &Route, outbound: &PeerOutbound) {
        let Some(space) = outbound.inbox_space() else {
            outbound.wait_capacity().await;
            return;
        };

        space
            .wait_until(|| {
                self.admission_closed.load(Ordering::Acquire)
                    || route.target.lock().expect("peer target poisoned").is_none()
                    || outbound.send_ready()
            })
            .await;
    }

    /// Wait on the route's own space signal. Pipes have a readiness check;
    /// other targets wait for the next signal generation.
    async fn wait_route_space(&self, route: &Route) {
        let Some(space) = &route.space else {
            tokio::task::yield_now().await;
            return;
        };

        // Snapshot the generation before checking, so a change in between
        // still ends the wait below.
        let seen = space.generation();
        if self.admission_closed.load(Ordering::Acquire) || route.ready() {
            return;
        }

        let pipe = matches!(
            route
                .target
                .lock()
                .expect("peer send queue poisoned")
                .as_ref(),
            Some(PeerTarget::Pipe(_) | PeerTarget::RepInproc(_))
        );

        if pipe {
            space
                .wait_until(|| self.admission_closed.load(Ordering::Acquire) || route.ready())
                .await;
        } else {
            space.changed_after(seen).await;
        }
    }
}

#[cfg(test)]
mod tests;
