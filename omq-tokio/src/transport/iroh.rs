//! Per-context Iroh node ownership and service dispatch.

mod accept;
mod admission;
mod buffers;
mod config;
mod connect;
mod dht;
mod service;
mod stream;
pub(crate) use buffers::Buffers;
pub(crate) use stream::IrohStream;

pub(crate) use service::Registration;

use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use omq_proto::{Error, IrohDiscovery, IrohOptions, IrohRelayMode, Result};
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};

/// Network settings which determine whether operations share a node.
/// The public key uniquely identifies its configured secret without retaining
/// another copy of secret material in the registry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct NodeKey {
    public_key: [u8; 32],
    discovery: IrohDiscovery,
    relay_mode: IrohRelayMode,
    relay_url: String,
}

impl NodeKey {
    fn new(options: &IrohOptions) -> Result<Self> {
        options.validate_endpoint()?;
        Ok(Self {
            public_key: options.public_key()?,
            discovery: options.discovery,
            relay_mode: options.relay_mode,
            relay_url: if options.relay_mode == IrohRelayMode::Custom {
                options.relay_url().to_owned()
            } else {
                String::new()
            },
        })
    }
}

type Directory = Arc<Mutex<HashMap<([u8; 32], String), Weak<Node>>>>;

/// Weak entries never keep an otherwise unused UDP endpoint alive.
#[derive(Debug, Default)]
pub(crate) struct Registry {
    nodes: Mutex<HashMap<NodeKey, Weak<Node>>>,
    bindings: Directory,
    closed: AtomicBool,
    closing: TaskTracker,
}

impl Registry {
    /// Stop new acquisitions and finish endpoint closes before runtime teardown.
    pub(crate) fn shutdown(&self) -> Option<impl Future<Output = ()> + Send + 'static> {
        // The node-map lock orders acquisition against this terminal transition.
        let nodes: Vec<_> = {
            let nodes = self.nodes.lock();
            self.closed.store(true, Ordering::Release);
            nodes.values().filter_map(Weak::upgrade).collect()
        };
        if self.closing.is_empty() {
            return None;
        }
        let closing = self.closing.clone();
        Some(async move {
            futures::future::join_all(nodes.iter().map(|node| node.close())).await;
            drop(nodes);
            closing.close();
            closing.wait().await;
        })
    }

    /// Reserve synchronously so connect reports configuration conflicts before
    /// scheduling the asynchronous dial, including connect-before-bind.
    pub(crate) fn acquire(&self, options: &IrohOptions) -> Result<Arc<Node>> {
        let key = NodeKey::new(options)?;
        let mut nodes = self.nodes.lock();
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        nodes.retain(|_, node| node.strong_count() > 0);
        if let Some(node) = nodes.get(&key).and_then(Weak::upgrade) {
            return Ok(node);
        }
        if !options.handover
            && nodes
                .keys()
                .any(|active| active.public_key == key.public_key)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                "Iroh identity already has different active network settings",
            )
            .into());
        }
        let node = Arc::new(Node {
            options: options.clone(),
            public_key: key.public_key,
            directory: self.bindings.clone(),
            services: Mutex::new(HashMap::new()),
            endpoint: OnceCell::new(),
            cancel: CancellationToken::new(),
            runtime: tokio::runtime::Handle::current(),
            close_token: Mutex::new(Some(self.closing.token())),
        });
        nodes.insert(key, Arc::downgrade(&node));
        Ok(node)
    }
}

/// Held by bind registrations, outgoing dialers, and established sessions.
#[derive(Debug)]
pub(crate) struct Node {
    options: IrohOptions,
    public_key: [u8; 32],
    directory: Directory,
    services: Mutex<HashMap<Vec<u8>, Arc<admission::Service>>>,
    endpoint: OnceCell<iroh::Endpoint>,
    cancel: CancellationToken,
    runtime: tokio::runtime::Handle,
    close_token: Mutex<Option<TaskTrackerToken>>,
}

impl Node {
    pub(crate) async fn endpoint(self: &Arc<Self>) -> Result<&iroh::Endpoint> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        let endpoint = self
            .endpoint
            .get_or_try_init(|| {
                Box::pin(async {
                    let endpoint = tokio::select! {
                        biased;
                        () = self.cancel.cancelled() => return Err(Error::Closed),
                        endpoint = config::builder(&self.options)?.bind() => {
                            endpoint.map_err(network_error)?
                        }
                    };
                    self.runtime.spawn(accept::run(
                        endpoint.clone(),
                        Arc::downgrade(self),
                        self.cancel.clone(),
                    ));
                    Ok::<_, Error>(endpoint)
                })
            })
            .await?;
        self.update_alpns();
        Ok(endpoint)
    }

    async fn close(&self) {
        self.cancel.cancel();
        let token = self.close_token.lock().take();
        if token.is_none() {
            return;
        }
        // Wait for any in-flight initialization to finish or observe cancellation.
        if let Ok(endpoint) = self
            .endpoint
            .get_or_try_init(|| async { Err::<iroh::Endpoint, _>(Error::Closed) })
            .await
        {
            endpoint.close().await;
        }
        drop(token);
    }

    fn update_alpns(&self) {
        let services = self.services.lock();
        if let Some(endpoint) = self.endpoint.get() {
            endpoint.set_alpns(services.keys().cloned().collect());
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.cancel.cancel();
        let token = self.close_token.get_mut().take();
        if let Some(endpoint) = self.endpoint.take()
            && let Some(token) = token
        {
            // The token was reserved at node creation, so context teardown also
            // sees a close whose final Arc is concurrently being dropped.
            self.runtime.spawn(async move {
                endpoint.close().await;
                drop(token);
            });
        }
    }
}

const MAX_ERROR_LEN: usize = 256;

/// Sanitize peer-influenced QUIC error strings before surfacing them in errors
/// or monitor events: replace control characters and cap length.
pub(super) fn sanitize_error(error: &impl std::fmt::Display) -> String {
    sanitize_message(&error.to_string())
}

pub(super) fn sanitize_io_error(error: std::io::Error) -> std::io::Error {
    if error.raw_os_error().is_some() {
        return error;
    }
    std::io::Error::new(error.kind(), sanitize_message(&error.to_string()))
}

fn sanitize_message(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_ERROR_LEN));
    let mut truncated = false;
    for ch in raw.chars() {
        let replacement = if ch.is_control() { ' ' } else { ch };
        if out.len() + replacement.len_utf8() > MAX_ERROR_LEN {
            truncated = true;
            break;
        }
        out.push(replacement);
    }
    if truncated {
        out.push_str("...");
    }
    out
}

fn network_error(error: impl std::fmt::Display) -> Error {
    std::io::Error::other(sanitize_error(&error)).into()
}

#[cfg(test)]
mod tests;
