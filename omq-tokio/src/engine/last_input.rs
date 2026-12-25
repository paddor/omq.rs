//! How long a PEER connection goes on reading once another one took over its
//! identity.
//!
//! Its client may have closed and started again. What that client sent last is
//! still on the way, and the new connection waits for it. A path that went dead
//! ends the wait soon, and a client that is still there cannot prolong it for
//! ever.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::{Instant, Sleep};

/// Silence that ends the input. Leaves room for a round trip and for a packet
/// that got lost.
const QUIET: Duration = Duration::from_millis(500);
/// All waits for input together. The time that the connection waits for the
/// application doesn't count, however long that takes.
const PATIENCE: Duration = Duration::from_secs(30);
/// More than the queues and socket buffers of a client hold with the default
/// limits. The time until then depends on the application.
const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct LastInput {
    /// The end of the current wait for input.
    quiet: Pin<Box<Sleep>>,
    /// The start of the current wait for input.
    waits_since: Option<Instant>,
    patience: Duration,
    bytes: usize,
}

impl LastInput {
    pub(crate) fn new() -> Self {
        Self {
            quiet: Box::pin(tokio::time::sleep_until(Instant::now() + QUIET)),
            waits_since: None,
            patience: PATIENCE,
            bytes: MAX_BYTES,
        }
    }

    /// Wait for input. Ready once that is no longer worth it.
    pub(crate) fn poll_end(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.waits_since.is_none() {
            let now = Instant::now();
            self.waits_since = Some(now);
            self.quiet.as_mut().reset(now + QUIET.min(self.patience));
        }

        self.quiet.as_mut().poll(cx)
    }

    /// Input came, or the connection doesn't read for now.
    pub(crate) fn pause(&mut self) {
        if let Some(since) = self.waits_since.take() {
            self.patience = self.patience.saturating_sub(since.elapsed());
        }
    }

    /// Count `bytes` of input.
    pub(crate) fn received(&mut self, bytes: usize) {
        self.pause();
        self.bytes = self.bytes.saturating_sub(bytes);
    }

    /// Whether the client sent too much to be one that has closed.
    pub(crate) fn used_up(&self) -> bool {
        self.bytes == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn end(input: &mut LastInput) -> Duration {
        let start = Instant::now();
        std::future::poll_fn(|cx| input.poll_end(cx)).await;
        start.elapsed()
    }

    /// Input after each `gap`, until the wait for more ends.
    async fn input_every(gap: Duration, input: &mut LastInput) -> Duration {
        let start = Instant::now();
        while tokio::time::timeout(gap, end(input)).await.is_err() {
            input.received(1);
        }

        start.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn silence_ends_the_input() {
        let mut input = LastInput::new();
        assert_eq!(end(&mut input).await, QUIET);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_goes_on_sending_is_cut_off() {
        let mut input = LastInput::new();
        let time = input_every(QUIET / 2, &mut input).await;
        assert!(time >= PATIENCE && time < PATIENCE + QUIET, "{time:?}");

        let mut input = LastInput::new();
        input.received(MAX_BYTES - 1);
        assert!(!input.used_up());
        input.received(1);
        assert!(input.used_up());
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_the_application_do_not_count() {
        let mut input = LastInput::new();
        for _ in 0..10 {
            assert!(
                tokio::time::timeout(QUIET / 2, end(&mut input))
                    .await
                    .is_err()
            );
            input.pause();
            tokio::time::sleep(PATIENCE).await;
        }
        assert_eq!(end(&mut input).await, QUIET);
    }
}
