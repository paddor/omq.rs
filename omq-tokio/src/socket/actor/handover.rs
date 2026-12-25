//! Identity handover: a new ROUTER or PEER connection replaces the one that
//! holds its identity, or is refused because of it.
//!
//! A replaced connection that this socket dialed keeps its route. The route
//! waits until the connection that took over ends, then dials again. Dialing
//! at once would take the identity back, and two sockets that connect to each
//! other would replace each other's connections for ever.
//!
//! The other socket may complete the new handshake first and close the old
//! connection. Then this socket sees that one end while the new one is still
//! in its handshake.
//!
//! When two such connects cross, each socket can keep the connection that the
//! other one closes. Redials to one identity therefore start one by one: each
//! leaves those ahead of it a head start, in this socket and in the other.

use std::cmp::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use omq_proto::monitor::MonitorEvent;

use super::lifecycle::PeerLifecycle;
use super::peer::LostRoute;
use super::{
    DialerEntry, DisconnectReason, Endpoint, EndpointTable, PeerEntry, SocketDriver, SocketType,
};

/// Head start for one other dial. It doubles with each round of contested
/// connections, until a handshake fits in.
const HEAD_START: Duration = Duration::from_millis(100);
const MAX_HEAD_START_DOUBLINGS: u32 = 6;
/// A contest this long after the last round starts a new series.
const SERIES_GAP: Duration = Duration::from_secs(30);

/// When two sockets connect to each other at once, their connections become ready
/// within this time. It has to cover the round trips of a handshake.
const RIVALRY: Duration = Duration::from_secs(2);

/// The identity that a dialed route reached and another connection claimed.
/// The routes of a socket to one identity differ only in `waits_for`.
#[derive(Clone, Debug)]
pub(super) struct ContestedIdentity {
    identity: Bytes,
    /// No claim is known. The route lost its connection while others, up to
    /// this peer ID, were in their handshake. One of those may claim the
    /// identity. Until then the route counts as uncontested.
    suspects: Option<u64>,
    /// The connection that holds the identity. The route does not dial.
    waits_for: Option<u64>,
    /// The last claim was refused.
    refused: bool,
    /// The other socket dials this one, too.
    mutual: bool,
    /// Contested connections in a row.
    rounds: u32,
    /// The connection that held the identity in the last round.
    holder: Option<u64>,
    last_round: Instant,
}

impl ContestedIdentity {
    fn new(identity: &Bytes) -> Self {
        Self {
            identity: identity.clone(),
            suspects: None,
            waits_for: None,
            refused: false,
            mutual: false,
            rounds: 0,
            holder: None,
            last_round: Instant::now(),
        }
    }

    /// For a route whose connection `holder` ended while others, up to the
    /// peer ID `suspects`, were in their handshake.
    fn suspected(identity: &Bytes, holder: u64, suspects: u64) -> Self {
        Self {
            suspects: Some(suspects),
            holder: Some(holder),
            ..Self::new(identity)
        }
    }

    /// The connection that `claimant` took the identity from, if that is why
    /// the route lost it.
    fn lost_to(&self, claimant: u64) -> Option<u64> {
        self.suspects
            .is_some_and(|last| claimant <= last)
            .then_some(self.holder)?
    }

    /// The same for a route that dials again.
    pub(super) fn dialing(self) -> Self {
        Self {
            waits_for: None,
            ..self
        }
    }

    pub(super) const fn waits_for(&self) -> Option<u64> {
        self.waits_for
    }

    /// Another connection claimed the identity from `holder`. That is one
    /// round, however many more are refused because of `holder`.
    fn count_round(&mut self, holder: u64) {
        if self.holder == Some(holder) {
            return;
        }

        self.rounds = self.rounds_in_series().saturating_add(1);
        self.holder = Some(holder);
        self.last_round = Instant::now();
    }

    fn rounds_in_series(&self) -> u32 {
        if self.last_round.elapsed() < SERIES_GAP {
            self.rounds
        } else {
            0
        }
    }

    /// A connection to the peer was `accepted`, or this socket dialed it.
    fn note_direction(&mut self, accepted: bool) {
        self.mutual = accepted || (self.mutual && self.rounds_in_series() > 0);
    }

    /// Whether the route dials while another connection holds the identity.
    /// This socket refuses a second one, and by then another peer may answer
    /// at the endpoint. A socket that dials this one might take the second
    /// one, though, and close its own.
    const fn dials_anyway(&self) -> bool {
        self.refused && !self.mutual
    }

    /// How much longer than the reconnect policy says a redial waits.
    /// `ahead` routes of this socket dial first. Of two sockets that dial
    /// each other, the one with the smaller identity does.
    fn head_start(&self, own_identity: &Bytes, ahead: u32) -> Duration {
        let second = match own_identity.cmp(&self.identity) {
            Ordering::Less => false,
            Ordering::Equal => rand::random(),
            Ordering::Greater => true,
        };
        let turn = if self.mutual {
            ahead.saturating_mul(2).saturating_add(u32::from(second))
        } else {
            ahead
        };
        let doublings = self.rounds_in_series().saturating_sub(1);
        HEAD_START * (1 << doublings.min(MAX_HEAD_START_DOUBLINGS)) * turn
    }

    /// Whether the route leads back to this socket: the peer has the socket's
    /// own identity, and no connection to it lasts.
    fn leads_back(&self, own_identity: &Bytes) -> bool {
        self.identity == *own_identity && self.rounds_in_series() > MAX_HEAD_START_DOUBLINGS
    }
}

impl DialerEntry {
    /// The connection that this route waits for instead of dialing.
    pub(super) fn waits_for(&self) -> Option<u64> {
        self.contested.as_ref()?.waits_for()
    }
}

impl EndpointTable {
    /// The ID of every dialed route, with its contested identity.
    fn contests(&mut self) -> impl Iterator<Item = (u64, &mut Option<ContestedIdentity>)> {
        let routes = self
            .dialers
            .iter_mut()
            .map(|dialer| (dialer.route_id, &mut dialer.contested));
        #[cfg(feature = "dart")]
        let routes = routes.chain(
            self.dart_endpoints
                .iter_mut()
                .map(super::dart::Entry::contest),
        );

        routes
    }

    /// The contested identity of one route.
    fn contest(&mut self, route_id: u64) -> Option<&mut Option<ContestedIdentity>> {
        self.contests()
            .find_map(|(id, contested)| (id == route_id).then_some(contested))
    }

    /// The routes to a contested `identity`.
    fn contested_routes(
        &mut self,
        identity: &Bytes,
    ) -> impl Iterator<Item = (u64, &mut ContestedIdentity)> {
        self.contests().filter_map(move |(route_id, contested)| {
            let contested = contested.as_mut()?;
            (contested.suspects.is_none() && contested.identity == *identity)
                .then_some((route_id, contested))
        })
    }
}

impl SocketDriver {
    /// Only ROUTER and PEER route by the peer's identity, so only they hand
    /// one over. Other types keep every peer: two REP or SERVER clients
    /// with one identity would evict each other on every reconnect.
    pub(super) const fn routes_by_identity(&self) -> bool {
        matches!(self.socket_type, SocketType::Router | SocketType::Peer)
    }

    /// Peer `peer_id` is ready and holds `identity`, which it may have taken
    /// over from the peer `replaced`.
    pub(super) async fn hand_identity_over(
        &mut self,
        peer_id: u64,
        identity: &Bytes,
        replaced: Option<u64>,
    ) {
        if let Some(old_id) = replaced {
            self.contest_identity(identity, old_id, peer_id, false)
                .await;
            self.evict_peer(old_id);
        }
        self.contest_lost_identity(identity, peer_id).await;
        self.hold_routes_to(identity, peer_id).await;

        // The actor can learn of the connection's end before its handshake.
        let ended = |peer: &PeerEntry| peer.progress.ended();
        if self.peers.get(&peer_id).is_some_and(ended) {
            self.redial_routes_waiting_for(peer_id).await;
        }
    }

    /// The peer `claimant` claims the `identity` of the peer `holder`. Either
    /// connection can end now, so note that at the routes of both.
    async fn contest_identity(
        &mut self,
        identity: &Bytes,
        holder: u64,
        claimant: u64,
        refused: bool,
    ) {
        let accepted = self.accepted(holder) || self.accepted(claimant);
        for peer_id in [holder, claimant] {
            self.mark_contested(peer_id, identity).await;
        }
        for (_, contested) in self.endpoints.contested_routes(identity) {
            contested.refused = refused;
            contested.note_direction(accepted);
            contested.count_round(holder);
        }
    }

    /// The connection of peer `peer_id` ended. If this socket dialed it, the
    /// other one may have closed it for a connection whose handshake is not
    /// complete here yet.
    pub(super) fn suspect_rivals(&mut self, peer_id: u64) {
        let Some(peer) = self.peers.get(&peer_id) else {
            return;
        };
        if !self.routes_by_identity() || !peer.handshake.ready || !peer.origin.side.is_connect() {
            return;
        }
        let (route_id, identity) = (peer.origin.route_id, peer.handshake.identity.clone());

        let shaking = self.peers.iter().filter(|(_, peer)| !peer.handshake.ready);
        let Some(last) = shaking.map(|(&id, _)| id).max() else {
            return;
        };
        if let Some(contested @ None) = self.endpoints.contest(route_id) {
            *contested = Some(ContestedIdentity::suspected(&identity, peer_id, last));
        }
    }

    /// Contest the `identity` at the routes that lost it to `claimant`.
    async fn contest_lost_identity(&mut self, identity: &Bytes, claimant: u64) {
        let routes = self
            .endpoints
            .contests()
            .filter_map(|(route_id, contested)| {
                let contested = contested.as_ref()?;
                let holder = contested.lost_to(claimant)?;
                (contested.identity == *identity).then_some((route_id, holder))
            });
        let routes: Vec<_> = routes.collect();

        let accepted = self.accepted(claimant);
        for (route_id, holder) in routes {
            self.mark_route_contested(route_id, identity).await;
            for (_, contested) in self.endpoints.contested_routes(identity) {
                contested.note_direction(accepted);
                contested.count_round(holder);
            }
        }
    }

    /// Peer `peer_id` is refused, maybe because another one holds `identity`.
    pub(super) async fn refuse_identity(&mut self, peer_id: u64, identity: &Bytes) {
        if let Some(holder) = self.identity_holder(peer_id, identity) {
            self.contest_identity(identity, holder, peer_id, true).await;
        }
    }

    /// Whether `holder` and `claimant` are the connections of two sockets that
    /// connected to each other at once. The other socket may keep the one that
    /// this socket gives up. Both would then go on for as long as either sends,
    /// so the older one ends at once.
    pub(super) fn rivals(&self, holder: u64, claimant: u64) -> bool {
        let since = self
            .peers
            .get(&holder)
            .and_then(|peer| peer.handshake.ready_since);

        self.accepted(holder) != self.accepted(claimant)
            && since.is_some_and(|since| since.elapsed() < RIVALRY)
    }

    fn accepted(&self, peer_id: u64) -> bool {
        self.peers
            .get(&peer_id)
            .is_some_and(|peer| !peer.origin.side.is_connect())
    }

    /// Mark the route that dialed a peer, if any did, as one to a contested
    /// `identity`.
    async fn mark_contested(&mut self, peer_id: u64, identity: &Bytes) {
        if let Some(peer) = self.peers.get(&peer_id) {
            self.mark_route_contested(peer.origin.route_id, identity)
                .await;
        }
    }

    #[cfg_attr(
        not(feature = "dart"),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "only a DART worker is told"
        )
    )]
    async fn mark_route_contested(&mut self, route_id: u64, identity: &Bytes) {
        let known = self.endpoints.contested_routes(identity).next();
        let state = known.map_or_else(
            || ContestedIdentity::new(identity),
            |(_, contested)| contested.clone().dialing(),
        );
        if let Some(contested) = self.endpoints.contest(route_id) {
            *contested = Some(state);
        }
        // It would dial by itself once this peer ends.
        #[cfg(feature = "dart")]
        self.hold_dart_worker(route_id).await;
    }

    fn evict_peer(&mut self, peer_id: u64) {
        if let Some(peer) =
            PeerLifecycle::new(self).remove_peer(peer_id, DisconnectReason::Handover)
        {
            peer.handle.cancel.cancel();
        }
    }

    /// Let the routes to `identity` without a connection wait for the end of
    /// `peer_id`: the route just replaced, those that waited for that one, and
    /// those about to dial, which would only take the identity back.
    async fn hold_routes_to(&mut self, identity: &Bytes, peer_id: u64) {
        if self.endpoints.contested_routes(identity).next().is_some() {
            self.mark_contested(peer_id, identity).await;
        } else if let Some(peer) = self.peers.get(&peer_id)
            && let Some(contested) = self.endpoints.contest(peer.origin.route_id)
        {
            // Another peer than before answered at the route's endpoint.
            *contested = None;
        }

        let accepted = self.accepted(peer_id);
        let mut held = Vec::new();
        for (route_id, contested) in self.endpoints.contested_routes(identity) {
            contested.note_direction(accepted);
            let mut peers = self.peers.values();
            let connects = peers.any(|peer| peer.origin.route_id == route_id);
            if !connects && !contested.dials_anyway() {
                contested.waits_for = Some(peer_id);
                held.push(route_id);
            }
        }
        for route_id in held {
            if let Some(dialer) = self.endpoints.dialer(route_id) {
                dialer.task.halt();
            }
            #[cfg(feature = "dart")]
            self.hold_dart_worker(route_id).await;
        }
    }

    /// Dial the routes that waited for the end of `peer_id`. A closing socket
    /// does not: they have no queue to deliver.
    #[cfg_attr(
        not(feature = "dart"),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "only a DART worker is told"
        )
    )]
    pub(super) async fn redial_routes_waiting_for(&mut self, peer_id: u64) {
        if self.close.started {
            return;
        }

        let waiting: Vec<_> = self
            .endpoints
            .dialers
            .iter()
            .filter(|dialer| dialer.waits_for() == Some(peer_id))
            .map(LostRoute::waiting)
            .collect();
        for route in waiting {
            self.redial_closed_peer(route);
        }
        #[cfg(feature = "dart")]
        self.redial_dart_routes_waiting_for(peer_id).await;
    }

    /// How much longer than the reconnect policy says the redial of a route
    /// waits. `None` if it leads back to this socket and stops here.
    pub(super) fn redial_head_start(
        &mut self,
        route_id: u64,
        endpoint: &Endpoint,
        own_identity: &Bytes,
    ) -> Option<Duration> {
        let contested = self.endpoints.contest(route_id).and_then(|c| c.clone());
        let Some(contested) = contested.filter(|contested| contested.suspects.is_none()) else {
            return Some(Duration::ZERO);
        };

        if contested.leads_back(own_identity) {
            self.link.monitor.publish(MonitorEvent::ConnectStopped {
                endpoint: endpoint.clone(),
                reason: DisconnectReason::Error("the peer has this socket's own identity".into()),
            });
            return None;
        }

        // The routes of this socket that dial already.
        let ahead = self
            .endpoints
            .contested_routes(&contested.identity)
            .filter(|(id, other)| *id != route_id && other.waits_for.is_none())
            .filter(|(id, _)| {
                let mut peers = self.peers.values();
                !peers.any(|peer| peer.origin.route_id == *id && peer.handshake.ready)
            })
            .count();
        let ahead = u32::try_from(ahead).unwrap_or(u32::MAX);
        Some(contested.head_start(own_identity, ahead))
    }
}

#[cfg(test)]
mod tests;
