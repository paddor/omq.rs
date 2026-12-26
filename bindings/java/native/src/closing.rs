//! Ends calls that wait on a socket or monitor when it closes.

use futures::future::{Either, select};
use omq_tokio::Error;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::Semaphore;

/// An event that happens once. Later waits see it too.
#[derive(Clone)]
pub(crate) struct Closing(Arc<Semaphore>);

impl Closing {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Semaphore::new(0)))
    }

    /// Ends all calls of [`Self::end`], also those to come.
    pub(crate) fn begin(&self) {
        self.0.close();
    }

    /// Runs `work`, or fails with [`Error::Closed`] once closing begins.
    pub(crate) async fn end<T>(
        self,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        match select(pin!(work), pin!(self.0.acquire())).await {
            Either::Left((result, _)) => result,
            Either::Right(_) => Err(Error::Closed),
        }
    }
}
