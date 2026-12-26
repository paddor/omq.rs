//! Subscriptions and groups of a socket. They wait for its first use, so that
//! options set until then still apply, and outlive a fork.

use std::sync::Arc;

use bytes::Bytes;
use omq_proto::error::Result;
use omq_proto::proto::{Command, SocketType};
use pyo3::prelude::*;

use crate::error::map_err;
use crate::socket::SocketInner;

#[derive(Clone, Default)]
pub(crate) struct Topics {
    subscriptions: Vec<Bytes>,
    groups: Vec<Bytes>,
}

impl Topics {
    pub(crate) fn is_empty(&self) -> bool {
        self.subscriptions.is_empty() && self.groups.is_empty()
    }

    fn record(&mut self, change: Command) {
        match change {
            Command::Subscribe(prefix) => self.subscriptions.push(prefix),
            Command::Cancel(prefix) => {
                if let Some(index) = self.subscriptions.iter().position(|p| *p == prefix) {
                    self.subscriptions.remove(index);
                }
            }
            Command::Join(group) if !self.groups.contains(&group) => self.groups.push(group),
            Command::Leave(group) => self.groups.retain(|joined| *joined != group),
            _ => {}
        }
    }

    pub(crate) async fn replay(self, socket: Arc<omq_tokio::Socket>) -> Result<()> {
        for prefix in self.subscriptions {
            socket.subscribe(prefix).await?;
        }
        for group in self.groups {
            socket.join(group).await?;
        }
        Ok(())
    }

    pub(crate) fn replay_blocking(self, socket: &omq_tokio::blocking::Socket) -> Result<()> {
        for prefix in self.subscriptions {
            socket.subscribe(prefix)?;
        }
        for group in self.groups {
            socket.join(group)?;
        }
        Ok(())
    }
}

fn takes(socket_type: SocketType, change: &Command) -> bool {
    match change {
        Command::Join(_) | Command::Leave(_) => socket_type == SocketType::Dish,
        _ => matches!(socket_type, SocketType::Sub | SocketType::XSub),
    }
}

async fn apply(socket: Arc<omq_tokio::Socket>, change: Command) -> Result<()> {
    match change {
        Command::Subscribe(prefix) => socket.subscribe(prefix).await,
        Command::Cancel(prefix) => socket.unsubscribe(prefix).await,
        Command::Join(group) => socket.join(group).await,
        Command::Leave(group) => socket.leave(group).await,
        _ => Ok(()),
    }
}

fn apply_blocking(socket: &omq_tokio::blocking::Socket, change: Command) -> Result<()> {
    match change {
        Command::Subscribe(prefix) => socket.subscribe(prefix),
        Command::Cancel(prefix) => socket.unsubscribe(prefix),
        Command::Join(group) => socket.join(group),
        Command::Leave(group) => socket.leave(group),
        _ => Ok(()),
    }
}

impl SocketInner {
    /// Subscribe, cancel, join or leave on an `AsyncSocket`.
    pub(crate) fn change_topics(&self, py: Python<'_>, change: Command) -> PyResult<()> {
        {
            // The guard keeps another thread from building the socket meanwhile.
            let slot = self.materialized.read();
            if self.can_wait(slot.as_ref().map(|m| m.fork_gen), &change) {
                self.topics.lock().unwrap().record(change);
                return Ok(());
            }
        }
        let socket = self.ensure_socket()?;
        let applied = change.clone();
        py.detach(|| self.ctx.with_socket(&socket, |s| apply(s, applied)))
            .map_err(map_err)?;
        self.topics.lock().unwrap().record(change);
        Ok(())
    }

    /// Subscribe, cancel, join or leave on a synchronous `Socket`.
    pub(crate) fn change_topics_blocking(&self, py: Python<'_>, change: Command) -> PyResult<()> {
        {
            let slot = self.blocking_materialized.read();
            if self.can_wait(slot.as_ref().map(|m| m.fork_gen), &change) {
                self.topics.lock().unwrap().record(change);
                return Ok(());
            }
        }
        let socket = self.ensure_blocking_socket()?;
        let applied = change.clone();
        py.detach(|| apply_blocking(&socket, applied))
            .map_err(map_err)?;
        self.topics.lock().unwrap().record(change);
        Ok(())
    }

    /// Whether `change` can wait for the first use of the socket. A type that
    /// does not take it reports that at once.
    fn can_wait(&self, built: Option<u32>, change: &Command) -> bool {
        self.unused(built) && takes(self.socket_type, change)
    }
}
