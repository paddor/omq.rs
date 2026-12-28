use super::Socket;
use crate::socket::actor::{EndpointOverrides, SocketCommand};
use crate::transport::StdListener;
use futures::channel::oneshot;
use omq_proto::{
    endpoint::Endpoint,
    error::{Error, Result},
};

#[cfg(test)]
mod tests;

impl Socket {
    /// Send the actor the command built around a reply channel, then wait
    /// for the reply. The command is built before the future, which then
    /// holds it once.
    pub(super) fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> SocketCommand,
    ) -> impl Future<Output = Result<T>> {
        let (ack, reply) = oneshot::channel();
        let command = command(ack);

        async move {
            self.inner
                .cmd_tx
                .send(command)
                .await
                .map_err(|_| Error::Closed)?;

            self.reply(reply).await
        }
    }

    /// Wait for the actor's reply to a command. A command that arrives while
    /// the actor ends is never read, and this handle keeps it alive, so the
    /// end of the actor has to count as a reply too.
    pub(super) async fn reply<T>(&self, reply: oneshot::Receiver<T>) -> Result<T> {
        tokio::select! {
            biased;
            reply = reply => reply.map_err(|_| Error::Closed),
            () = self.inner.ended.cancelled() => Err(Error::Closed),
        }
    }

    /// Bind a URI string or typed endpoint. Returns the resolved endpoint once
    /// the listener is active. For wildcard binds (`tcp://...:0`), the returned
    /// endpoint contains the actual port.
    pub async fn bind(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
    ) -> Result<Endpoint> {
        self.bind_with_overrides(
            endpoint.try_into().map_err(Into::into)?,
            EndpointOverrides::default(),
        )
        .await
    }

    /// Accept connections on `listener`, a TCP or Unix socket that already
    /// listens, for example one that a supervisor passed on. Returns its
    /// `tcp://` or `ipc://` endpoint.
    ///
    /// The listen backlog is the one the listener was opened with. The file of
    /// a Unix socket stays when this socket closes.
    ///
    /// # Errors
    /// Returns an error for invalid configuration, a Unix socket without a
    /// usable address, or a closed socket.
    pub async fn bind_listener(&self, listener: impl Into<StdListener>) -> Result<Endpoint> {
        self.inner.payload_pools.freeze();
        let listener = listener.into();
        let resolved = self
            .request(|ack| SocketCommand::BindListener { listener, ack })
            .await??;
        *self.inner.last_bound_endpoint.write().unwrap() = Some(resolved.clone());
        Ok(resolved)
    }

    /// Bind a URI string or typed endpoint with a compression-parameter snapshot.
    /// The endpoint selects the codec; `None` parameter fields use codec
    /// defaults. Existing listeners/connections and decoder limits retain their
    /// configuration. CURVE and unsupported carrier profiles remain rejected.
    ///
    /// # Errors
    /// Returns an error for invalid configuration, bind failure, or a closed socket.
    pub async fn bind_with_compression_options(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
        compression: omq_proto::CompressionOptions,
    ) -> Result<Endpoint> {
        self.bind_with_overrides(endpoint.try_into().map_err(Into::into)?, compression.into())
            .await
    }

    /// [`Self::bind`] with the options of this endpoint. `conflate`,
    /// `on_mute` and `workload_profile` stay the socket's. For the C API,
    /// whose sockets can change their options between two binds.
    #[doc(hidden)]
    pub async fn bind_with_options(
        &self,
        endpoint: Endpoint,
        options: omq_proto::Options,
    ) -> Result<Endpoint> {
        self.bind_with_overrides(endpoint, EndpointOverrides::with_options(options))
            .await
    }

    async fn bind_with_overrides(
        &self,
        endpoint: Endpoint,
        overrides: EndpointOverrides,
    ) -> Result<Endpoint> {
        self.inner.payload_pools.freeze();
        let resolved = self
            .request(|ack| SocketCommand::Bind {
                endpoint,
                overrides,
                ack,
            })
            .await??;
        *self.inner.last_bound_endpoint.write().unwrap() = Some(resolved.clone());
        Ok(resolved)
    }

    /// Return the most recently bound endpoint, if any.
    pub fn last_bound_endpoint(&self) -> Option<Endpoint> {
        self.inner.last_bound_endpoint.read().unwrap().clone()
    }

    /// Last STREAM route allocated by connect or accept. Connecting routes
    /// accept bounded sends before TCP is established; reconnect allocates a
    /// new identity. Used by the C API's `ZMQ_IDENTITY` option.
    #[doc(hidden)]
    pub async fn last_stream_routing_id(&self) -> Result<Option<bytes::Bytes>> {
        if self.socket_type() != omq_proto::SocketType::Stream {
            return Err(Error::Protocol("expected a STREAM socket".into()));
        }

        self.request(|ack| SocketCommand::QueryStreamRoutingId { ack })
            .await
    }

    /// Number of distinct prefixes that a SUB or XSUB subscribed to, or that
    /// the peers of a PUB or XPUB did. Zero on other sockets. The C API's
    /// `ZMQ_TOPICS_COUNT`.
    #[doc(hidden)]
    pub async fn topics_count(&self) -> Result<usize> {
        self.request(|ack| SocketCommand::QueryTopicsCount { ack })
            .await
    }

    /// Replace the options that only the C library has. Connections keep those
    /// that their bind or connect captured.
    #[doc(hidden)]
    pub async fn set_libzmq_options(
        &self,
        options: omq_proto::options::LibzmqOptions,
    ) -> Result<()> {
        let options = Box::new(options);
        self.request(|ack| SocketCommand::SetLibzmqOptions { options, ack })
            .await
    }

    /// In the manual mode of the C API's `ZMQ_XPUB_MANUAL`: subscribe the peer
    /// of the notification that was received last to `prefix`, or cancel that.
    /// Counts for what is sent from now on. No-op if the peer is gone.
    #[doc(hidden)]
    pub fn change_subscriber(&self, prefix: &[u8], subscribe: bool) {
        self.send_submitter.change_subscriber(prefix, subscribe);
    }

    /// Whether the endpoints of later `connect` calls take sends only while
    /// they are connected, not while they are still dialed. Not for inproc
    /// names, whose sends always wait for the bind. The C API's
    /// `ZMQ_IMMEDIATE`.
    #[doc(hidden)]
    pub fn queue_only_for_connections(&self, only: bool) {
        let connections_only = &self.inner.shared.connections_only;
        connections_only.store(only, std::sync::atomic::Ordering::Relaxed);
    }

    /// Queue a connect attempt to a URI string or typed endpoint.
    /// The background reconnect loop handles retries per `ReconnectPolicy`.
    /// With a bound `inproc://` endpoint, both sockets can send to each other
    /// when this returns.
    pub async fn connect(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
    ) -> Result<()> {
        self.connect_with_overrides(
            endpoint.try_into().map_err(Into::into)?,
            EndpointOverrides::default(),
        )
        .await
    }

    /// Connect a URI string or typed endpoint with a compression snapshot.
    /// The snapshot is retained across retries and reconnects. The endpoint
    /// selects the codec kind. Existing peers retain their settings;
    /// this does not reconfigure a live dictionary.
    ///
    /// # Errors
    /// Returns an error for invalid local configuration or a closed socket.
    pub async fn connect_with_compression_options(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
        compression: omq_proto::CompressionOptions,
    ) -> Result<()> {
        self.connect_with_overrides(endpoint.try_into().map_err(Into::into)?, compression.into())
            .await
    }

    /// [`connect`](Self::connect) as libzmq does it, with the options of this
    /// endpoint as in [`Self::bind_with_options`]. With `resolve_later`, a
    /// `tcp://` host name that does not resolve is no error. The dialer looks
    /// it up until it does.
    #[doc(hidden)]
    pub async fn connect_with_options(
        &self,
        endpoint: Endpoint,
        options: omq_proto::Options,
        resolve_later: bool,
    ) -> Result<()> {
        let overrides = EndpointOverrides {
            resolve_later,
            ..EndpointOverrides::with_options(options)
        };
        self.connect_with_overrides(endpoint, overrides).await
    }

    /// Connect a URI string or typed endpoint to the CURVE server with the
    /// long-term key `server_public`. The connection authenticates with the
    /// socket's own keypair and keeps the server key across retries and
    /// reconnects. Other connections and binds keep the socket's mechanism.
    ///
    /// Use it on a [`CurveClient`](omq_proto::MechanismSetup::CurveClient)
    /// socket to reach servers with different keys, or on a
    /// [`CurveServer`](omq_proto::MechanismSetup::CurveServer) socket that
    /// also connects. A socket type that ignores a repeated connect to one
    /// endpoint keeps the first key. If the server connects back with the same
    /// key, it is the same peer, whatever user ID an authenticator gives it.
    ///
    /// # Errors
    /// Returns [`Error::Config`] when the socket's mechanism is not CURVE or
    /// the endpoint's transport cannot use CURVE, [`Error::InvalidEndpoint`]
    /// for `inproc://`, or [`Error::Closed`] after close.
    #[cfg(feature = "curve")]
    pub async fn connect_with_curve_server_key(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
        server_public: omq_proto::CurvePublicKey,
    ) -> Result<()> {
        self.connect_with_overrides(
            endpoint.try_into().map_err(Into::into)?,
            server_public.into(),
        )
        .await
    }

    async fn connect_with_overrides(
        &self,
        endpoint: Endpoint,
        overrides: EndpointOverrides,
    ) -> Result<()> {
        self.inner.payload_pools.freeze();
        self.request(|ack| SocketCommand::Connect {
            endpoint,
            overrides,
            ack,
        })
        .await?
    }

    /// Replace the IP allowlist for later binds. `None` admits every peer; an
    /// empty list admits none. See [`omq_proto::Options::ip_allowlist`] for
    /// the transports it covers. A bind started after this returns uses the
    /// new list.
    ///
    /// # Errors
    /// Returns [`Error::Config`] while a TCP, WS, QUIC, DART, or UDP endpoint
    /// is bound or resolving, or [`Error::Closed`] after close.
    pub async fn set_ip_allowlist(&self, allowlist: Option<omq_proto::IpAllowlist>) -> Result<()> {
        self.request(|ack| SocketCommand::SetIpAllowlist { allowlist, ack })
            .await?
    }

    /// Subscribe to a topic prefix. Only valid on SUB / XSUB sockets; other
    /// types return `Error::Protocol`. An empty prefix subscribes to all
    /// topics. Sends a ZMTP SUBSCRIBE command to every currently-connected
    /// publisher and is replayed to new publishers on connect.
    pub async fn subscribe(&self, prefix: impl Into<bytes::Bytes>) -> Result<()> {
        self.request(|ack| SocketCommand::Subscribe {
            prefix: prefix.into(),
            ack,
        })
        .await?
    }

    /// Cancel a previously-registered subscription prefix. No-op if the
    /// prefix wasn't subscribed.
    pub async fn unsubscribe(&self, prefix: impl Into<bytes::Bytes>) -> Result<()> {
        self.request(|ack| SocketCommand::Unsubscribe {
            prefix: prefix.into(),
            ack,
        })
        .await?
    }

    /// Join a group. Only valid on DISH sockets. Sends a ZMTP JOIN command
    /// to every connected RADIO peer; replayed to new peers on connect.
    pub async fn join(&self, group: impl Into<bytes::Bytes>) -> Result<()> {
        self.request(|ack| SocketCommand::Join {
            group: group.into(),
            ack,
        })
        .await?
    }

    /// Leave a previously-joined group. No-op if not joined.
    pub async fn leave(&self, group: impl Into<bytes::Bytes>) -> Result<()> {
        self.request(|ack| SocketCommand::Leave {
            group: group.into(),
            ack,
        })
        .await?
    }

    /// Subscribe, cancel, join or leave, as the methods above do. While a
    /// peer is a whole `send_hwm` of such changes behind, this waits, but no
    /// longer than `timeout`. Then it fails with `Error::WouldBlock`, and
    /// nothing has changed.
    #[doc(hidden)]
    pub async fn change_topics(
        &self,
        change: omq_proto::proto::Command,
        timeout: Option<std::time::Duration>,
    ) -> Result<()> {
        // The deadline covers only the wait for room. A request that is under
        // way always ends, so no change is made and reported as refused.
        let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);

        loop {
            let backlog = self
                .request(|ack| SocketCommand::TryChangeTopics {
                    change: change.clone(),
                    ack,
                })
                .await??;
            if backlog.is_empty() {
                return Ok(());
            }

            let Some(deadline) = deadline else {
                backlog.relieved().await;
                continue;
            };

            // No wait at all without time for one: a timer takes a tick.
            let relieved = backlog.clone().relieved();
            let in_time = timeout != Some(std::time::Duration::ZERO)
                && self
                    .timer(|| tokio::time::timeout_at(deadline, relieved))
                    .await
                    .is_ok();
            if !in_time {
                *self.refused_topics() = backlog;
                return Err(Error::WouldBlock);
            }
        }
    }

    /// What the last refused subscription change waits for. An XSUB is not
    /// writable before that.
    pub(super) fn refused_topics(
        &self,
    ) -> std::sync::MutexGuard<'_, crate::socket::actor::Backlog> {
        let refused = &self.inner.shared.refused_topics;
        refused.lock().expect("refused topics")
    }

    /// Tear down a previously-established bind. Cancels the listener's
    /// accept loop and releases its socket file (filesystem IPC). Peers that
    /// completed their handshake stay connected, except over `dart://`. A
    /// connection that is still in its handshake is closed. Returns
    /// `Error::Unroutable` if no listener at `endpoint` is registered.
    /// Accepts a URI string or typed endpoint.
    pub async fn unbind(&self, endpoint: impl TryInto<Endpoint, Error: Into<Error>>) -> Result<()> {
        let endpoint = endpoint.try_into().map_err(Into::into)?;
        self.request(|ack| SocketCommand::Unbind { endpoint, ack })
            .await?
    }

    /// [`Self::unbind`] every endpoint. For the C library, whose close returns
    /// before the output of the socket is written: the endpoints are free then.
    #[doc(hidden)]
    pub async fn unbind_all(&self) -> Result<()> {
        self.request(|ack| SocketCommand::UnbindAll { ack }).await
    }

    /// Tear down a previously-started connect. Cancels the dial loop,
    /// any in-flight reconnect backoff, and live peers connected through
    /// `endpoint`. Returns `Error::Unroutable` if no dialer or live peer
    /// at `endpoint` is registered. Accepts a URI string or typed endpoint.
    pub async fn disconnect(
        &self,
        endpoint: impl TryInto<Endpoint, Error: Into<Error>>,
    ) -> Result<()> {
        let endpoint = endpoint.try_into().map_err(Into::into)?;
        self.request(|ack| SocketCommand::Disconnect { endpoint, ack })
            .await?
    }

    /// Close one peer connection by `connection_id`, as listed by
    /// [`Self::connections`]. Its queued messages are dropped. The peer heals
    /// like after any drop: a dialed peer redials with backoff, and an
    /// accepted peer reconnects from its side, so a SUB resubscribes through
    /// `Options::subscription_admission`. Returns `Error::Unroutable` if no
    /// such connection exists.
    pub async fn disconnect_peer(&self, connection_id: u64) -> Result<()> {
        self.request(|ack| SocketCommand::DisconnectPeer { connection_id, ack })
            .await?
    }
}

#[cfg(feature = "iroh")]
impl Socket {
    /// Bind with an operation-specific Iroh identity and policy snapshot.
    /// Used by language bindings whose socket options can change after bind.
    ///
    /// # Errors
    /// Rejects a non-Iroh endpoint, invalid configuration, or bind failure.
    #[doc(hidden)]
    pub async fn bind_with_iroh_options(
        &self,
        endpoint: Endpoint,
        options: omq_proto::Options,
    ) -> Result<Endpoint> {
        if !matches!(endpoint, Endpoint::Iroh(_)) {
            return Err(Error::InvalidEndpoint("expected Iroh endpoint".into()));
        }
        self.bind_with_overrides(endpoint, options.into()).await
    }

    /// Connect with an immutable Iroh configuration retained across reconnects.
    ///
    /// # Errors
    /// Rejects a non-Iroh endpoint, invalid configuration, or a closed socket.
    #[doc(hidden)]
    pub async fn connect_with_iroh_options(
        &self,
        endpoint: Endpoint,
        options: omq_proto::Options,
    ) -> Result<()> {
        if !matches!(endpoint, Endpoint::Iroh(_)) {
            return Err(Error::InvalidEndpoint("expected Iroh endpoint".into()));
        }
        self.connect_with_overrides(endpoint, options.into()).await
    }
}
