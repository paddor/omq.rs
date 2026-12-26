//! Closed sockets that still send. As in pyzmq, `close()` returns at once, and
//! `Context.term()` waits until all of them have finished.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;

use omq_tokio::Socket;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::runtime::ContextInner;
use crate::send::SendQueue;
use crate::slot::detached;

/// Counts the closed sockets of one runtime that still send.
#[derive(Default)]
pub(crate) struct Lingering {
    sockets: Mutex<usize>,
    fewer: Condvar,
}

/// One such socket. The closing task owns it, so it also ends with the runtime.
pub(crate) struct LingerGuard(Arc<Lingering>);

/// By the share key of the runtime. `Context.from_share_key()` finds the one
/// that the owner waits for.
static OWNED: Mutex<Option<HashMap<u128, Weak<Lingering>>>> = Mutex::new(None);

impl Lingering {
    /// For a context that will wait for the sockets on its runtime.
    pub fn of_owner(share_key: u128) -> Arc<Self> {
        let lingering = Arc::new(Self::default());
        let mut owned = OWNED.lock().unwrap();
        let owned = owned.get_or_insert_default();
        owned.retain(|_, lingering| lingering.strong_count() > 0);
        owned.insert(share_key, Arc::downgrade(&lingering));
        lingering
    }

    /// `None` if nobody waits, because no PyOMQ context owns the runtime.
    pub fn of_shared(share_key: u128) -> Option<Arc<Self>> {
        OWNED.lock().unwrap().as_ref()?.get(&share_key)?.upgrade()
    }

    pub fn begin(self: &Arc<Self>) -> LingerGuard {
        *self.sockets.lock().unwrap() += 1;
        LingerGuard(self.clone())
    }

    /// Whether no socket sends any more, after at most `timeout`.
    pub fn wait(&self, timeout: Duration) -> bool {
        let sockets = self.sockets.lock().unwrap();
        let waited = self.fewer.wait_timeout_while(sockets, timeout, |n| *n > 0);
        *waited.unwrap().0 == 0
    }
}

impl Drop for LingerGuard {
    fn drop(&mut self) {
        *self.0.sockets.lock().unwrap() -= 1;
        self.0.fewer.notify_all();
    }
}

/// What lies between an asyncio socket and its application.
pub(crate) struct Relay {
    pub send_queue: Arc<SendQueue>,
    pub send_pump: JoinHandle<()>,
    pub recv_pump: Option<JoinHandle<()>>,
    /// Whether the socket dials an endpoint, so that a peer may come later.
    pub dials: bool,
}

impl ContextInner {
    /// Close `socket`. It sends what is queued for up to `linger`, but this
    /// returns once its endpoints are free. Without a context that waits for
    /// the rest, it returns after that.
    pub fn close_socket(&self, socket: Socket, relay: Option<Relay>, linger: Option<Duration>) {
        let Some((handle, guard)) = self.begin_close() else {
            return;
        };
        let background = guard.is_some() && linger != Some(Duration::ZERO);
        let (free_tx, free_rx) = flume::bounded(1);
        handle.spawn(async move {
            let started = Instant::now();
            let mut listens = socket.last_bound_endpoint().is_some();
            if background && listens {
                listens = !free_endpoints(&socket, relay.as_ref()).await;
            }
            if background {
                let _ = free_tx.try_send(());
            }
            if let Some(relay) = relay {
                relay.finish(&socket, listens, linger).await;
            }
            let linger = linger.map(|limit| limit.saturating_sub(started.elapsed()));
            let _ = socket.close_with_linger(linger).await;
            // Before the reply: whoever waited for the close finds no socket left.
            drop(guard);
            let _ = free_tx.try_send(());
        });
        // Fails if the runtime ends first.
        let _ = detached(|| free_rx.recv());
    }
}

/// Let another socket bind the same endpoints. Messages that no peer could
/// take yet keep them: one that connects now is their only way out.
async fn free_endpoints(socket: &Socket, relay: Option<&Relay>) -> bool {
    let waits = relay.is_some_and(|relay| !relay.send_queue.is_empty());
    if waits && !has_peers(socket).await {
        return false;
    }
    let _ = socket.unbind_all().await;
    true
}

async fn has_peers(socket: &Socket) -> bool {
    socket.connections().await.is_ok_and(|all| !all.is_empty())
}

/// Returns when a socket that has no endpoints any more loses its last peer.
async fn last_peer_left(socket: &Socket) {
    let mut seen = socket.connections_generation();
    while has_peers(socket).await {
        match socket.connections_changed(seen).await {
            Ok(generation) => seen = generation,
            Err(_) => return,
        }
    }
}

impl Relay {
    /// Hand the queued messages to the socket for up to `linger`, and while
    /// there is or may come a peer that takes them.
    async fn finish(self, socket: &Socket, listens: bool, linger: Option<Duration>) {
        if let Some(pump) = self.recv_pump {
            let _ = pump.await;
        }
        let mut send_pump = self.send_pump;
        let no_peers = async {
            if listens || self.dials {
                std::future::pending::<()>().await;
            }
            last_peer_left(socket).await;
        };
        tokio::select! {
            biased;
            _ = &mut send_pump => return,
            _ = tokio::time::timeout(linger.unwrap_or(Duration::MAX), no_peers) => {}
        }
        send_pump.abort();
        let _ = send_pump.await;
    }
}
