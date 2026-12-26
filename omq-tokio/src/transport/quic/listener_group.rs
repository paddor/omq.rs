//! Listener UDP ownership and reuse within one socket-control runtime.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use omq_proto::{Error, Options, Result};
use tokio_util::sync::CancellationToken;

use super::ListenerEndpoint;

static GROUPS: OnceLock<Mutex<Registry>> = OnceLock::new();
/// Limits how long a bind waits for a runtime that no longer runs its tasks.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(100);
static BINDS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Registry = HashMap<(tokio::runtime::Id, SocketAddr), ListenerSockets>;

/// The UDP sockets of a [`ListenerGroup`]. Quinn's tasks close them some time
/// after the group is gone.
#[derive(Clone, Debug)]
pub(crate) struct ListenerSockets {
    group: Weak<ListenerGroup>,
    closed: Vec<CancellationToken>,
}

impl ListenerSockets {
    /// Wait until the port is free. Does not wait for connections, which keep
    /// the group and its port.
    pub(crate) async fn released(&self) {
        if self.group.strong_count() > 0 {
            return;
        }

        for socket in &self.closed {
            socket.cancelled().await;
        }
    }

    fn in_use(&self) -> bool {
        self.group.strong_count() > 0 || !self.closed.iter().all(CancellationToken::is_cancelled)
    }
}

/// All reuseport members must outlive every accepted connection: removing
/// even an idle member changes the kernel's socket indices. An unbound group
/// can accept a new listener without rebinding its still-live UDP sockets.
#[derive(Debug)]
pub(super) struct ListenerGroup {
    endpoints: Vec<ListenerEndpoint>,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    generation: u64,
    cancel: Option<CancellationToken>,
}

impl ListenerGroup {
    pub(super) async fn bind_guard() -> tokio::sync::MutexGuard<'static, ()> {
        // The plain port probe and reuseport group creation must be one
        // operation across contexts; otherwise two fresh groups can merge.
        BINDS.lock().await
    }

    pub(super) fn cached(addr: SocketAddr) -> Option<Arc<Self>> {
        let mut groups = GROUPS
            .get_or_init(Mutex::default)
            .lock()
            .expect("QUIC groups");
        groups.retain(|_, sockets| sockets.in_use());

        groups
            .get(&(tokio::runtime::Handle::current().id(), addr))?
            .group
            .upgrade()
    }

    /// Wait for the sockets of ended groups on `port`, which may still be open.
    pub(super) async fn wait_for_port(port: u16) {
        let ended: Vec<_> = GROUPS
            .get_or_init(Mutex::default)
            .lock()
            .expect("QUIC groups")
            .iter()
            .filter(|((_, addr), _)| addr.port() == port)
            .map(|(_, sockets)| sockets.clone())
            .collect();

        for sockets in ended {
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, sockets.released()).await;
        }
    }

    pub(super) fn sockets(group: &Arc<Self>) -> ListenerSockets {
        ListenerSockets {
            group: Arc::downgrade(group),
            closed: group.endpoints.iter().map(|e| e.udp.closed()).collect(),
        }
    }

    pub(super) fn new(
        addr: SocketAddr,
        endpoints: Vec<ListenerEndpoint>,
        cancel: CancellationToken,
    ) -> Arc<Self> {
        let group = Arc::new(Self {
            endpoints,
            state: Mutex::new(State {
                generation: 1,
                cancel: Some(cancel),
            }),
        });

        GROUPS
            .get_or_init(Mutex::default)
            .lock()
            .expect("QUIC groups")
            .insert(
                (tokio::runtime::Handle::current().id(), addr),
                Self::sockets(&group),
            );

        group
    }

    pub(super) fn claim(
        &self,
        server: &quinn::ServerConfig,
        cancel: CancellationToken,
        options: &Options,
    ) -> Result<u64> {
        let mut state = self.state.lock().expect("QUIC listener state");
        if state
            .cancel
            .as_ref()
            .is_some_and(|token| !token.is_cancelled())
        {
            return Err(Error::Io(std::io::ErrorKind::AddrInUse.into()));
        }

        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::Config("QUIC listener generation exhausted".into()))?;

        for endpoint in &self.endpoints {
            endpoint.udp.set_server_config(Some(server.clone()));
            endpoint
                .udp
                .raise_buffers(options.recv_buffer_size, options.send_buffer_size);
        }

        state.cancel = Some(cancel);
        Ok(state.generation)
    }

    pub(super) fn release(&self, generation: u64) {
        let mut state = self.state.lock().expect("QUIC listener state");
        // An unbind acknowledges cancellation before its task exits. Its
        // eventual drop must not disable a newer listener on this group.
        if state.generation == generation {
            for endpoint in &self.endpoints {
                endpoint.udp.set_server_config(None);
            }

            state.cancel = None;
        }
    }

    /// Keep the group registered until its connections have ended. Quinn
    /// answers late packets of a closed connection for a while and holds the
    /// UDP socket that long. A new listener on the port then reuses the group;
    /// a new socket could not be bound yet.
    pub(super) fn keep_until_idle(group: &Arc<Self>) {
        // Without connections the port is free as soon as the group drops.
        let mut endpoints = group.endpoints.iter();
        if endpoints.all(|endpoint| endpoint.udp.open_connections() == 0) {
            return;
        }

        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };

        let group = group.clone();
        runtime.spawn(async move {
            for endpoint in &group.endpoints {
                endpoint.udp.wait_idle().await;
            }
        });
    }
}

impl std::ops::Deref for ListenerGroup {
    type Target = [ListenerEndpoint];

    fn deref(&self) -> &Self::Target {
        &self.endpoints
    }
}
