use super::Socket;
use crate::socket::recv::BlockingRecvCancel;
use omq_proto::{
    error::{Error, Result},
    flow::DrainBudget,
    message::Message,
};

impl Socket {
    /// Admit a received REQ/REP message. Rejected messages count toward
    /// `budget`, so a flood of them yields this thread.
    fn admit_or_yield(&self, message: Message, budget: &mut DrainBudget) -> Option<Message> {
        let byte_len = message.byte_len();
        let admitted = self.prepare_external_recv(message);

        if admitted.is_none() && !budget.account(byte_len) {
            std::thread::yield_now();
            budget.reset();
        }

        admitted
    }

    /// Blocking receive for sync callers. Register the caller and park until
    /// a valid complete message arrives.
    pub(crate) fn blocking_recv(&self) -> Result<Message> {
        if !self.admits_on_receive() {
            return self.inner.recv_rx.blocking_recv();
        }

        let mut budget = DrainBudget::WORKER;
        loop {
            let message = self.inner.recv_rx.blocking_recv()?;
            if let Some(message) = self.admit_or_yield(message, &mut budget) {
                return Ok(message);
            }
        }
    }

    pub(crate) fn blocking_recv_cancelable(
        &self,
        cancel: &BlockingRecvCancel,
    ) -> Result<Option<Message>> {
        if !self.admits_on_receive() {
            return self.inner.recv_rx.blocking_recv_cancelable(cancel);
        }

        let mut budget = DrainBudget::WORKER;
        loop {
            let Some(message) = self.inner.recv_rx.blocking_recv_cancelable(cancel)? else {
                return Ok(None);
            };

            if let Some(message) = self.admit_or_yield(message, &mut budget) {
                return Ok(Some(message));
            }
        }
    }

    #[inline]
    pub(crate) fn blocking_recv_registered_cancelable(
        &self,
        cancel: &BlockingRecvCancel,
    ) -> Result<Option<Message>> {
        if !self.admits_on_receive() {
            return self
                .inner
                .recv_rx
                .blocking_recv_registered_cancelable(cancel);
        }

        let mut budget = DrainBudget::WORKER;
        loop {
            let Some(message) = self
                .inner
                .recv_rx
                .blocking_recv_registered_cancelable(cancel)?
            else {
                return Ok(None);
            };

            if let Some(message) = self.admit_or_yield(message, &mut budget) {
                return Ok(Some(message));
            }
        }
    }

    /// Apply receive admission while respecting a dispatch-wide deadline.
    pub(crate) fn blocking_recv_for_dispatch(
        &self,
        deadline: Option<std::time::Instant>,
        cancel: Option<&BlockingRecvCancel>,
    ) -> Result<Option<Message>> {
        if deadline.is_none() && cancel.is_none() && !self.admits_on_receive() {
            return self.inner.recv_rx.blocking_recv().map(Some);
        }

        let mut budget = DrainBudget::WORKER;
        loop {
            if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                return Err(Error::Timeout);
            }

            let received = if let Some(cancel) = cancel {
                self.inner
                    .recv_rx
                    .blocking_recv_registered_cancelable_until(cancel, deadline)?
            } else if let Some(deadline) = deadline {
                Some(self.inner.recv_rx.blocking_recv_until(deadline)?)
            } else {
                Some(self.inner.recv_rx.blocking_recv()?)
            };

            let Some(message) = received else {
                return Ok(None);
            };

            if let Some(message) = self.admit_or_yield(message, &mut budget) {
                return Ok(Some(message));
            }

            if cancel.is_some_and(BlockingRecvCancel::is_canceled) {
                return Ok(None);
            }
        }
    }

    pub(crate) fn blocking_recv_timeout(&self, timeout: std::time::Duration) -> Result<Message> {
        if !self.admits_on_receive() {
            return self.inner.recv_rx.blocking_recv_timeout(timeout);
        }

        let Some(deadline) = std::time::Instant::now().checked_add(timeout) else {
            return self.blocking_recv();
        };

        let mut budget = DrainBudget::WORKER;
        loop {
            let message = self.inner.recv_rx.blocking_recv_until(deadline)?;
            if let Some(message) = self.admit_or_yield(message, &mut budget) {
                return Ok(message);
            }
        }
    }

    pub(crate) fn blocking_recv_many(&self, max: usize) -> Result<Vec<Message>> {
        let mut messages = Vec::with_capacity(max.min(crate::socket::recv::RECV_BATCH_MESSAGES));
        self.blocking_recv_many_into(max, &mut messages)?;
        Ok(messages)
    }

    pub(crate) fn blocking_recv_many_into(
        &self,
        max: usize,
        out: &mut Vec<Message>,
    ) -> Result<usize> {
        if max == 0 {
            return Ok(0);
        }

        match self.try_recv_many_into(max, out) {
            Err(Error::WouldBlock) => {}
            result => return result,
        }

        let first = self.blocking_recv()?;
        self.append_ready(first, max, out)
    }

    pub(crate) fn blocking_recv_many_cancelable_into(
        &self,
        max: usize,
        cancel: &BlockingRecvCancel,
        out: &mut Vec<Message>,
    ) -> Result<Option<usize>> {
        if max == 0 {
            return Ok(Some(0));
        }

        let Some(first) = self.blocking_recv_cancelable(cancel)? else {
            return Ok(None);
        };

        self.append_ready(first, max, out).map(Some)
    }

    #[inline]
    pub(crate) fn blocking_recv_many_registered_cancelable_into(
        &self,
        max: usize,
        cancel: &BlockingRecvCancel,
        out: &mut Vec<Message>,
    ) -> Result<Option<usize>> {
        if max == 0 {
            return Ok(Some(0));
        }

        let Some(first) = self.blocking_recv_registered_cancelable(cancel)? else {
            return Ok(None);
        };

        self.append_ready(first, max, out).map(Some)
    }

    pub(crate) fn blocking_recv_many_timeout(
        &self,
        max: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<Message>> {
        let mut messages = Vec::with_capacity(max.min(crate::socket::recv::RECV_BATCH_MESSAGES));
        self.blocking_recv_many_timeout_into(max, timeout, &mut messages)?;
        Ok(messages)
    }

    pub(crate) fn blocking_recv_many_timeout_into(
        &self,
        max: usize,
        timeout: std::time::Duration,
        out: &mut Vec<Message>,
    ) -> Result<usize> {
        if max == 0 {
            return Ok(0);
        }

        match self.try_recv_many_into(max, out) {
            Err(Error::WouldBlock) => {}
            result => return result,
        }

        let first = self.blocking_recv_timeout(timeout)?;
        self.append_ready(first, max, out)
    }
}
