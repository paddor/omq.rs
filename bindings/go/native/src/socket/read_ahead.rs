//! Messages taken from the engine ahead of the receive that returns them.

use omq_tokio::blocking::Socket as BlockingSocket;
use omq_tokio::{Error, Message};
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

const BATCH: usize = 64;

/// All receives of a socket look here first. One that then waits in the
/// engine does not see messages that come here later. So while one waits, the
/// others take no more than they return.
#[derive(Default)]
pub(crate) struct ReadAhead(Mutex<State>);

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

        let batch = if self.waiting == 0 { BATCH } else { 1 };
        match native.try_recv_many_into(batch, &mut self.scratch) {
            Ok(_) => {}
            Err(Error::WouldBlock) => return Ok(None),
            Err(error) => return Err(error),
        }
        self.messages.extend(self.scratch.drain(..));
        Ok(self.messages.pop_front())
    }
}

impl ReadAhead {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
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
}
