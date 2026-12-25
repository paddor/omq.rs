use super::Socket;
use crate::engine::RecvSinkConfig;
use crate::socket::actor::{CloseLinger, SocketCommand};
use crate::socket::recv::SharedRecvPipe;
use futures::channel::oneshot;
use omq_proto::error::Result;
use std::sync::{Arc, Weak};

/// What tells the connections that the socket receives no more. A socket that
/// drops its receive queues closes this first.
#[derive(Debug)]
pub(super) struct ReceiveSide {
    /// The actor owns it.
    pipe: Weak<SharedRecvPipe>,
    /// The queues of a binding that drains its own.
    config: Option<Arc<RecvSinkConfig>>,
}

impl ReceiveSide {
    pub(super) fn new(pipe: &Arc<SharedRecvPipe>, config: Option<Arc<RecvSinkConfig>>) -> Self {
        Self {
            pipe: Arc::downgrade(pipe),
            config,
        }
    }

    /// Close the pipe, and only then the queues: a connection that loses its
    /// queue while the socket is open ends, and with it the output that waits.
    /// The connections let go of the queues too, so that no message stays.
    pub(super) fn close(&self) {
        if let Some(pipe) = self.pipe.upgrade() {
            pipe.abandon();
            pipe.close();
        }

        if let Some(config) = &self.config {
            config.close_receive();
        }
    }
}

impl Socket {
    /// Graceful close. Stops accepting new app work, drains pending sends up
    /// to `options.linger`, then cancels the driver. Non-zero linger keeps
    /// bind/connect endpoints alive while draining, so late peers can receive
    /// queued connect-side pre-ready sends before the deadline. Zero linger
    /// cancels endpoints and drops queued sends immediately. It also ends a
    /// close that another clone started with a longer linger, and it
    /// returns without waiting for the driver to release the endpoints.
    ///
    /// Consumes the handle; other clones remain valid until they also drop
    /// (subsequent calls on them return `Error::Closed`).
    pub async fn close(self) -> Result<()> {
        self.close_inner(CloseLinger::Configured).await
    }

    /// Graceful close with a one-shot linger override.
    ///
    /// `None` waits forever; `Some(Duration::ZERO)` drops immediately. This
    /// override only applies to this close call. It is mainly for compatibility
    /// layers whose close call accepts a per-call linger value.
    pub async fn close_with_linger(self, linger: Option<std::time::Duration>) -> Result<()> {
        self.close_inner(CloseLinger::Override(linger)).await
    }

    /// Stop receiving before the close, for a binding that drains its own
    /// queues and drops them next. Messages that wait are lost, and the
    /// connections discard their input from now on. They still send.
    #[doc(hidden)]
    pub fn close_external_recv(&self) {
        self.inner.stop_receiving();
    }

    async fn close_inner(mut self, linger: CloseLinger) -> Result<()> {
        self.receive_handle.retire();

        let (ack, rx) = oneshot::channel();
        let effective_linger = linger.resolve(self.inner.linger);
        let close = SocketCommand::Close {
            ack: Some(ack),
            linger,
        };
        let zero_linger = matches!(effective_linger, Some(std::time::Duration::ZERO));

        let ack = if zero_linger {
            // A full inbox cannot take the command. A closed one means the
            // close of another clone is lingering. Zero linger ends both.
            if self.inner.cmd_tx.try_send(close).is_err() {
                self.inner.cancel.cancel();
            }

            tokio::select! {
                biased;
                res = self.reply(rx) => Some(res),
                () = tokio::task::yield_now() => {
                    self.inner.cancel.cancel();
                    None
                }
            }
        } else {
            let complete = async {
                let _ = self.inner.cmd_tx.send(close).await;
                self.reply(rx).await
            };

            // Include admission: a full protocol inbox can block the actor's
            // current command before it can start its own linger timer.
            if let Some(duration) = effective_linger {
                if let Ok(result) = tokio::time::timeout(duration, complete).await {
                    Some(result)
                } else {
                    self.inner.cancel.cancel();
                    None
                }
            } else {
                Some(complete.await)
            }
        };

        let actor_task = self.inner.actor_task.lock().unwrap().take();
        let res = match ack {
            Some(Ok(res)) => res,
            // No answer: the close of another clone owns the drain.
            Some(Err(_)) if !zero_linger => {
                self.join_other_close(actor_task, effective_linger).await;
                return Ok(());
            }
            Some(Err(_)) | None => Ok(()),
        };

        self.send_submitter.shutdown();
        self.inner.recv_rx.shutdown();

        if let Some(task) = actor_task
            && !zero_linger
        {
            let _ = task.await;
        }

        res
    }

    /// Wait for a close that another clone started, at most `linger`.
    /// Shutting the send side down earlier would discard the queue that
    /// close still drains.
    async fn join_other_close(
        &self,
        actor_task: Option<tokio::task::JoinHandle<()>>,
        linger: Option<std::time::Duration>,
    ) {
        // Without the task, the clone that joins the actor finishes up.
        let Some(task) = actor_task else {
            return;
        };
        match linger {
            Some(duration) => {
                if tokio::time::timeout(duration, task).await.is_err() {
                    self.inner.cancel.cancel();
                }
            }
            None => {
                let _ = task.await;
            }
        }
        self.send_submitter.shutdown();
        self.inner.recv_rx.shutdown();
    }
}
