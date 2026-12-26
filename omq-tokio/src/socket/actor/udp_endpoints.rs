//! UDP endpoints: DISH listeners and RADIO senders without ZMTP peers.

use std::sync::{Arc, Mutex};

use super::peer_materialize::PeerChannels;
use super::{
    Endpoint, EndpointTask, Error, MonitorEvent, PeerDriverCommand, PeerIdent, Result,
    SocketDriver, SocketType, UdpDialerEntry, spawn_dish_listener, spawn_radio_sender,
};
use crate::socket::udp::{RadioData, RadioInboxes};

impl super::Resources {
    /// A receive queue for the datagrams of one listener, if the socket
    /// receives each message with the properties of its peer.
    fn datagram_queue(&self) -> Option<crate::engine::AuthenticatedSender> {
        self.authenticated_recv_sink.as_ref()?;
        let sink = self.recv_sink_config.as_ref()?.take_sink()?;
        sink.authenticated_sender()
    }
}

impl SocketDriver {
    /// Returns how many UDP dialers to `endpoint` were removed.
    pub(super) fn remove_udp_dialers_to(&mut self, endpoint: &Endpoint) -> usize {
        // Cancel matching UDP dialers AND tell the SendStrategy the
        // synthetic peer is gone so RADIO stops queuing through it.
        let removed_peers: Vec<u64> = self
            .endpoints
            .udp_dialers
            .extract_if(.., |d| d.task.endpoint == *endpoint)
            .map(|d| d.peer_id)
            .collect();

        let removed = removed_peers.len();
        for pid in removed_peers {
            // UDP dialers use their peer id as route id.
            self.routing
                .send_strategy
                .connection_removed(pid, pid, false);
        }

        removed
    }

    /// Let each UDP sender send the datagram it still holds. They stop at the
    /// linger deadline. Returns whether the socket ended meanwhile.
    pub(super) async fn finish_udp_senders(&mut self) -> bool {
        let deadline = self.close.deadline;
        for dialer in &self.endpoints.udp_dialers {
            // A sender that has ended holds nothing.
            let _ = dialer
                .inbox
                .try_send(PeerDriverCommand::DrainAndClose { deadline });
        }

        for dialer in &mut self.endpoints.udp_dialers {
            tokio::select! {
                biased;
                () = self.link.cancel.cancelled() => return true,
                _ = &mut dialer.task.task => {}
            }
        }

        false
    }

    /// Bind a UDP DISH listener. Validates socket type, opens the
    /// socket, registers the listener task, publishes
    /// [`MonitorEvent::Listening`]. UDP listeners do not register a
    /// peer entry - datagrams are pushed straight onto `recv_tx`. Datagrams
    /// from sources outside `allowlist` are dropped.
    pub(super) async fn bind_udp(
        &mut self,
        endpoint: Endpoint,
        allowlist: Option<omq_proto::IpAllowlist>,
    ) -> Result<Endpoint> {
        if self.socket_type != SocketType::Dish {
            return Err(Error::Protocol(
                "udp:// bind is only supported on DISH sockets".into(),
            ));
        }

        let network = self.resources.io_pool.network_primary();
        network.validate_datagrams(crate::transport::udp::MAX_DATAGRAM_SIZE)?;
        let sock = crate::transport::udp::bind(&endpoint).await?;
        let local = sock.local_addr()?;

        let resolved = match &endpoint {
            Endpoint::Udp { group, host, .. } => Endpoint::Udp {
                group: group.clone(),
                // A multicast bind holds the wildcard address. Its endpoint
                // names the group, which is what a RADIO connects to.
                host: match host {
                    omq_proto::endpoint::Host::Ip(ip) if ip.is_multicast() => host.clone(),
                    _ => omq_proto::endpoint::Host::Ip(local.ip()),
                },
                port: local.port(),
            },
            _ => unreachable!("checked above"),
        };

        self.link.monitor.publish(MonitorEvent::Listening {
            endpoint: resolved.clone(),
        });

        let cancel = self.link.cancel.child_token();
        let delivery = crate::socket::udp::DishDelivery {
            recv_tx: self.link.recv_tx.clone(),
            latest: self.link.spsc.conflate_slot.clone(),
            authenticated: self.resources.datagram_queue(),
            joined: self.routing.joined_groups.clone(),
            pool: self.resources.payload_pools.receive(),
            allowlist,
        };
        let task = spawn_dish_listener(
            sock,
            delivery,
            cancel.clone(),
            &self.resources.io_pool,
            self.resources.io_pool.reserve_thread(),
        );

        let ret = resolved.clone();
        self.endpoints.udp_listeners.push(EndpointTask {
            endpoint: resolved,
            cancel,
            task,
        });

        Ok(ret)
    }

    /// Establish a UDP RADIO outbound. Validates socket type, opens
    /// the socket, registers a synthetic peer with the `SendStrategy`
    /// so `send` routes through the sender task's inbox. `original` is
    /// the endpoint the caller connected, which `disconnect()` names; the
    /// caller never sees the resolved one.
    pub(super) async fn start_dial_udp(
        &mut self,
        endpoint: Endpoint,
        original: Endpoint,
    ) -> Result<()> {
        if self.socket_type != SocketType::Radio {
            return Err(Error::Protocol(
                "udp:// connect is only supported on RADIO sockets".into(),
            ));
        }

        let network = self.resources.io_pool.network_primary();
        network.validate_datagrams(crate::transport::udp::MAX_DATAGRAM_SIZE)?;
        let sock = crate::transport::udp::connect(&endpoint).await?;
        let peer_id = self
            .alloc_id()
            .ok_or_else(|| Error::Config("peer ID exhausted".into()))?;

        let PeerChannels {
            mut handle,
            control,
            data,
        } = self.peer_channels(true);
        let cancel = handle.cancel.clone();
        let inbox = handle.inbox.clone();
        let pipe = self.options.conflate.then(|| {
            let (producer, consumer) = crate::engine::latest_per_group_pipe();
            handle.routes.send_pipe = Some(Arc::new(Mutex::new(Some(producer))));
            consumer
        });

        let assignment = self.resources.io_pool.reserve_thread();
        let index = assignment.index();
        let inboxes = RadioInboxes {
            control,
            data: RadioData::new(pipe, data),
        };
        let task = spawn_radio_sender(
            sock,
            inboxes,
            cancel.clone(),
            &self.resources.io_pool,
            assignment,
        );

        // Register the synthetic peer with SendStrategy as an
        // any-groups RADIO target - UDP DISH never sends JOIN, so the
        // sender must fan out unconditionally. The receiver filters.
        self.routing
            .send_strategy
            .connection_added_any_groups(peer_id, handle, index);

        // Synthesise Connected so users see the same monitor signal
        // they'd get for any other transport. PeerIdent is the
        // post-connect remote address when known.
        let peer_ident = PeerIdent::Path(format!("{endpoint}"));
        self.link.monitor.publish(MonitorEvent::Connected {
            endpoint: endpoint.clone(),
            peer_ident,
            connection_id: peer_id,
        });

        self.endpoints.udp_dialers.push(UdpDialerEntry {
            task: EndpointTask {
                endpoint: original,
                cancel,
                task,
            },
            inbox,
            peer_id,
            _wire_route: self.link.shared.wire_routes.hold(),
        });

        Ok(())
    }
}
