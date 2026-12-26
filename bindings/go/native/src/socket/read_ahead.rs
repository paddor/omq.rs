//! Messages taken from the engine ahead of the receive that returns them.

use omq_tokio::blocking::Socket as BlockingSocket;
use omq_tokio::{Error, Message};
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

const BATCH: usize = 64;

/// All receives of a socket look here first. One that then waits in the
/// engine does not see messages that come here later. So while one waits, the
/// others take no more than they return.
#[derive(Default)]
pub(crate) struct ReadAhead {
    state: Mutex<State>,
    put_back: Notify,
}

#[derive(Default)]
struct State {
    messages: VecDeque<Message>,
    scratch: Vec<Message>,
    waiting: usize,
}

pub(crate) enum Next<'a> {
    Message(Message),
    /// Nothing is there. The caller may wait in the engine for as long as it
    /// holds this.
    Wait(Waiting<'a>),
}

pub(crate) struct Waiting<'a>(&'a ReadAhead);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.lock().waiting -= 1;
    }
}

impl State {
    fn next(&mut self, native: &BlockingSocket) -> Result<Option<Message>, Error> {
        if let Some(message) = self.messages.pop_front() {
            return Ok(Some(message));
        }

        match native.try_recv_many_into(self.batch(BATCH), &mut self.scratch) {
            Ok(_) => {}
            Err(Error::WouldBlock) => return Ok(None),
            Err(error) => return Err(error),
        }
        self.messages.extend(self.scratch.drain(..));
        Ok(self.messages.pop_front())
    }

    fn next_many(
        &mut self,
        native: &BlockingSocket,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize, Error> {
        if self.messages.is_empty() {
            return match native.try_recv_many_into(self.batch(max), out) {
                Err(Error::WouldBlock) => Ok(0),
                result => result,
            };
        }

        let count = max.min(self.messages.len());
        out.extend(self.messages.drain(..count));
        Ok(count)
    }

    const fn batch(&self, max: usize) -> usize {
        if self.waiting == 0 { max } else { 1 }
    }
}

impl ReadAhead {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a message that is there.
    pub(crate) fn next(&self, native: &BlockingSocket) -> Result<Option<Message>, Error> {
        self.lock().next(native)
    }

    pub(crate) fn next_or_wait(&self, native: &BlockingSocket) -> Result<Next<'_>, Error> {
        let mut state = self.lock();
        if let Some(message) = state.next(native)? {
            return Ok(Next::Message(message));
        }

        state.waiting += 1;
        Ok(Next::Wait(Waiting(self)))
    }

    /// Moves up to `max` messages that are there to `out`.
    pub(crate) fn next_many(
        &self,
        native: &BlockingSocket,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize, Error> {
        self.lock().next_many(native, max, out)
    }

    /// Like `next_many`. If nothing is there, the caller may wait in the
    /// engine for as long as it holds the result.
    pub(crate) fn next_many_or_wait(
        &self,
        native: &BlockingSocket,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<Option<Waiting<'_>>, Error> {
        let mut state = self.lock();
        if state.next_many(native, max, out)? > 0 {
            return Ok(None);
        }

        state.waiting += 1;
        Ok(Some(Waiting(self)))
    }

    /// Returns messages that `next_many` took, in front of all others.
    pub(crate) fn put_back(&self, messages: impl DoubleEndedIterator<Item = Message>) {
        let mut state = self.lock();
        for message in messages.rev() {
            state.messages.push_front(message);
        }
        drop(state);
        self.put_back.notify_waiters();
    }

    /// Completes at the next `put_back` after this call.
    pub(crate) fn next_put_back(&self) -> Notified<'_> {
        self.put_back.notified()
    }
}
