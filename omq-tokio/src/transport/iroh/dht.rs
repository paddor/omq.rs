//! Mainline resolves bootstrap hostnames synchronously during construction.
//! The IO thread and its shutdown must never wait for that resolver.

use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, Shared},
    stream::{self, BoxStream},
};
use iroh::{
    EndpointId,
    address_lookup::{AddressLookup, EndpointData, Error, Item},
};
use iroh_mainline_address_lookup::DhtAddressLookup;
use tokio::sync::{Semaphore, oneshot, watch};

type Ready = Shared<BoxFuture<'static, Result<DhtAddressLookup, String>>>;

#[derive(Debug)]
pub(super) struct DeferredDht {
    ready: Ready,
    _cancel: tokio_util::sync::DropGuard,
    updates: watch::Sender<Option<EndpointData>>,
}

impl DeferredDht {
    pub(super) fn new(key: Option<iroh::SecretKey>) -> Self {
        Self::start(move || {
            let mut builder = DhtAddressLookup::builder();
            if let Some(key) = key {
                builder = builder.secret_key(key);
            } else {
                builder = builder.no_publish();
            }
            builder.build().map_err(|error| error.to_string())
        })
    }

    fn start(build: impl FnOnce() -> Result<DhtAddressLookup, String> + Send + 'static) -> Self {
        let (updates, mut latest) = watch::channel(None);
        let ready = bootstrap(build).boxed().shared();
        let init = ready.clone();
        let cancel = tokio_util::sync::CancellationToken::new();
        let guard = cancel.clone().drop_guard();
        tokio::spawn(async move {
            // Coalesce address changes while starting. Dropping the endpoint
            // closes the channel and cancels a queued bootstrap.
            let dht = tokio::select! {
                result = init => {
                    let Ok(dht) = result else { return };
                    dht
                }
                () = cancel.cancelled() => return,
            };
            while latest.changed().await.is_ok() {
                if let Some(data) = latest.borrow_and_update().as_ref() {
                    dht.publish(data);
                }
            }
        });
        Self {
            ready,
            updates,
            _cancel: guard,
        }
    }
}

impl AddressLookup for DeferredDht {
    fn publish(&self, data: &EndpointData) {
        self.updates.send_replace(Some(data.clone()));
    }

    fn resolve(&self, id: EndpointId) -> Option<BoxStream<'static, Result<Item, Error>>> {
        let ready = self.ready.clone();
        Some(
            stream::once(async move {
                match ready.await {
                    Ok(dht) => dht.resolve(id).unwrap_or_else(|| stream::empty().boxed()),
                    Err(message) => stream::iter([Err(Error::from_err(
                        "pkarr-dht",
                        std::io::Error::other(message),
                    ))])
                    .boxed(),
                }
            })
            .flatten()
            .boxed(),
        )
    }
}

async fn bootstrap(
    build: impl FnOnce() -> Result<DhtAddressLookup, String> + Send + 'static,
) -> Result<DhtAddressLookup, String> {
    // Tokio waits for spawn_blocking calls during runtime drop. Instead,
    // bound the number of independent resolver threads across all contexts.
    static SLOTS: Semaphore = Semaphore::const_new(4);
    let permit = SLOTS.acquire().await.map_err(|e| e.to_string())?;
    let runtime = tokio::runtime::Handle::current();
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .name("omq-iroh-bootstrap".into())
        .spawn(move || {
            let _permit = permit;
            if !send.is_closed() {
                // Mainline spawns its async actor onto this node's runtime.
                let _guard = runtime.enter();
                let _ = send.send(build());
            }
        })
        .map_err(|e| e.to_string())?;
    receive.await.map_err(|e| e.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_does_not_hold_the_io_runtime_open() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let caller = std::thread::current().id();
        let (started, running) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        runtime.block_on(async {
            let lookup = DeferredDht::start(move || {
                let _ = started.send(std::thread::current().id());
                let _ = blocked.recv_timeout(std::time::Duration::from_secs(5));
                Err("offline".into())
            });
            assert_ne!(running.await.unwrap(), caller);
            assert!(lookup.ready.peek().is_none());
            drop(lookup);
        });
        // If runtime drop waited for the resolver, its bounded wait would
        // already have expired and sending this release would fail.
        drop(runtime);
        release.send(()).unwrap();
    }
}
