use std::{
    sync::Weak,
    time::{Duration, Instant},
};

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::Node;

#[derive(Debug)]
pub(super) enum Incoming {
    Network(Ready),
    Local(super::buffers::LocalIo),
}

/// Closing a queued or established session never closes its shared endpoint.
#[derive(Debug)]
pub(super) struct Accepted(pub(super) iroh::endpoint::Connection);

#[derive(Debug)]
pub(super) struct Ready {
    pub(super) connection: Accepted,
    pub(super) send: iroh::endpoint::SendStream,
    pub(super) recv: iroh::endpoint::RecvStream,
}

impl Drop for Accepted {
    fn drop(&mut self) {
        self.0.close(0_u32.into(), b"ZMTP session closed");
    }
}

pub(super) async fn run(endpoint: iroh::Endpoint, node: Weak<Node>, cancel: CancellationToken) {
    let mut pending = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            _ = pending.join_next(), if !pending.is_empty() => {}
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let Some((limit, timeout)) = node.upgrade().and_then(|node| budgets(&node)) else {
                    incoming.refuse();
                    continue;
                };
                if pending.len() >= limit {
                    incoming.refuse();
                    continue;
                }
                let started = Instant::now();
                let node = node.clone();
                pending.spawn(async move {
                    let _ = tokio::time::timeout(timeout, route(incoming, node, started)).await;
                });
            }
        }
    }
    pending.abort_all();
}

// Before TLS identifies a service we can only enforce a node-wide bound.
// After ALPN, each service also enforces its own socket's admission budget.
pub(super) fn budgets(node: &Node) -> Option<(usize, Duration)> {
    node.services
        .lock()
        .values()
        .map(|service| (service.sender.max_capacity(), service.timeout()))
        .reduce(|(a, x), (b, y)| (a.saturating_add(b), x.max(y)))
}

async fn route(incoming: iroh::endpoint::Incoming, node: Weak<Node>, started: Instant) {
    let Ok(connection) = incoming.await else {
        return;
    };
    let accepted = Accepted(connection);
    let service = node
        .upgrade()
        .and_then(|node| node.services.lock().get(accepted.0.alpn()).cloned());
    let Some(service) = service else { return };
    service.buffers.apply(&accepted.0);
    let peer = *accepted.0.remote_id().as_bytes();
    let Ok(setup) = service.admit(started, peer) else {
        return;
    };
    let Ok(permit) = service.sender.try_reserve() else {
        service.reject(
            peer,
            &std::io::Error::new(std::io::ErrorKind::WouldBlock, "Iroh service queue is full")
                .into(),
        );
        return;
    };
    let Some(deadline) = setup.deadline else {
        return;
    };
    let streams = tokio::select! {
        biased;
        () = service.cancel.cancelled() => return,
        () = setup.cancel.cancelled() => return,
        streams = tokio::time::timeout_at(deadline.into(), accepted.0.accept_bi()) => streams,
    };
    match streams {
        Ok(Ok((send, recv))) => permit.send(super::admission::Queued {
            incoming: Incoming::Network(Ready {
                connection: accepted,
                send,
                recv,
            }),
            setup,
        }),
        Ok(Err(error)) => service.reject(peer, &super::network_error(error)),
        Err(_) => service.reject(peer, &omq_proto::Error::Timeout),
    }
}
