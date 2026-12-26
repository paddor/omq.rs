//! One select over the driver's waits, and the handler for each ready branch.

use super::activation::{ControlCredit, ControlPermit};
use super::{
    AuthenticatedPermit, Flow, OffloadResult, PacedIo, Session, SlotWait, Turn, Waits, end_output,
};
use crate::engine::driver::{
    DriverStep, DriverWrite, PeerDriverCommand, PeerDriverData,
    control::sleep_until_opt,
    write::{claim_direct_writer, write_driver_progress},
};
use crate::engine::{
    SendPipeError, control_inbox, data_inbox, send_pipe::SendPipeConsumer, signal::WakeGate,
};
use omq_proto::error::{Error, Result};
use std::{future::Future, io, time::Instant};

impl Session<'_> {
    /// Park until one wait is ready and service it. Arm order is priority:
    /// teardown and control first, then credits, writes, slot wakeups, reads,
    /// and timers.
    pub(super) async fn wait<'e, 'x, R, W, D, F, G, A, H, S>(
        &mut self,
        io: &mut PacedIo<R, W>,
        waits: &mut Waits<'_, D, F, G, A, H, S>,
        turn: &Turn,
    ) -> Result<Flow>
    where
        R: tokio::io::AsyncRead + Unpin,
        W: DriverWrite,
        D: Future<Output = Result<()>>,
        F: Future<Output = ControlPermit<'e>>,
        G: Fn() -> F,
        A: Future<Output = AuthenticatedPermit<'x>>,
        H: Fn() -> A,
        S: Future<Output = ()>,
    {
        let (slot_early, slot_late) = slot_arms(&mut waits.slot.ready, self.latency.profile);
        tokio::select! {
            biased;
            exited = &mut waits.shm_peer_death, if self.shm_driver.watches_peer() => self.shm_driver.peer_gone(exited, Flow::Next),

            () = &mut waits.cancelled => Ok(self.on_cancel()),

            () = sleep_until_opt(self.control.deadline()), if self.control.deadline().is_some() => Ok(Flow::Exit),

            cmd = gated_command(&mut waits.inbox_gate, &mut self.inbox), if !turn.control_exhausted => self.on_command(cmd),

            () = self.shm_driver.credit_returned(self.transmit_slot.as_deref()),
                if self.shm_driver.waiting_for_credit() => Ok(Flow::Next),

            permit = &mut waits.control.pending, if self.peer_events.control_ready(&mut self.outlet.output, self.delivery.pending.is_none()) => {
                Ok(rearm_after(&mut waits.control, Flow::exit_unless(self.send_control(permit))))
            }

            result = self.outlet.output.ready(),
                if (self.delivery.pending.is_some() && self.delivery.sink.is_none())
                    || (self.delivery.pending.is_none() && self.peer_events.notification_pending() && !self.outlet.output.has_capacity()) => {
                Ok(self.on_output_ready(result.is_ok()))
            }

            permit = &mut waits.authenticated.pending, if self.delivery.pending.is_some() && waits.reserved_admission => {
                Ok(rearm_after(&mut waits.authenticated, self.on_authenticated_permit(permit)))
            }

            res = async {
                if turn.shutdown_ready {
                    end_output(&mut io.writer, self.control.peer_closed_first()).await
                } else {
                    write_driver_progress(
                        &mut io.writer,
                        &mut self.output.frames,
                        &mut self.output.pending,
                        &mut self.connection,
                        &mut self.heartbeat.probe,
                    ).await
                }
            }, if turn.want_write || turn.shutdown_ready => self.on_written(res, turn),

            // Latency-routed sends are written by the socket handle into
            // the slot. Poll this wakeup before the reader: otherwise a
            // reply can cause an unnecessary zero-time reactor poll
            // before the next request is written.
            () = ready_or_pending(slot_early),
                if self.latency.profile && self.slot_handshake_done() && turn.can_accept_data => Ok(self.on_slot_wake(&mut waits.slot)),

            // Space, or a queue that may never have any.
            () = self.delivery.queue_changed(waits.reserved_admission, turn),
                if turn.message_blocked || turn.watch_closed_socket => Ok(Flow::Next),

            () = tokio::task::yield_now(), if (!turn.message_blocked || (turn.watch_blocked_peer && !turn.recv_blocked)) && !self.peer_events.has_pending() && (self.peer_events.needs_drain() || (self.pending_input_error.is_none() && (turn.resume_input || self.delivery.discard_pending))) => {
                Ok(self.after_yield(turn.resume_input))
            }

            res = self.read.read(&mut io.reader), if turn.want_read => self.on_read(res),

            // Drain completed offloaded compression in wire order. The
            // resulting frames are written by the write arm above.
            Some(first) = self.output.encoding.next_offload(),
                if turn.data_plane_open && self.output.encoding.has_pending_offload() => self.on_offload(first),

            // OPTIMIZE: gate this arm like the control inbox (`WakeGate`) to skip
            // the empty fanring scan on idle turns. `poll_recv` also retires
            // the lanes of dropped clones, so their places depend on this poll.
            data = next_data(self.output.data.as_mut()),
                if turn.can_accept_data && self.output.inbox_ready() => Ok(self.on_data(data)),

            // Wire-slot arm: the socket handle encoded ZMTP frames
            // into the per-peer PeerTransmitSlot. Stage one bounded batch;
            // the main write arm performs the I/O.
            () = ready_or_pending(slot_late),
                if !self.latency.profile && self.slot_handshake_done() && turn.can_accept_data => Ok(self.on_slot_wake(&mut waits.slot)),

            // Per-peer send pipe: active round-robin pushes raw
            // messages to this driver, which encodes and writes locally.
            // OPTIMIZE: keep this wait registered across turns like the slot
            // (`SlotWait`). It needs an owned consumer handle for the future.
            () = pipe_ready(self.output.pipe.get()),
                if self.output.pipe_ready() && turn.can_accept_data => Ok(self.claim_writer()),

            () = sleep_until_opt(turn.peer_ttl_deadline),
                if turn.peer_ttl_deadline.is_some() && self.pending_input_error.is_none() => peer_ttl_expired(io.reader.blocked()),

            // Heartbeat tick: enabled only post-handshake when
            // `heartbeat_interval` is set. Uses a persistent pinned
            // sleep so the safety-net timeout doesn't reset it.
            //
            // Only time a probe after its complete wire prefix reaches
            // the writer. Locally queued probes cannot prove silence.
            // Any actual peer input acknowledges the outstanding probe.
            () = sleep_until_opt(self.heartbeat.deadline),
                if self.heartbeat.deadline.is_some() && (!self.control.is_closing() || turn.watch_last_output) && self.pending_input_error.is_none() && !self.output.writer_closed() => {
                self.on_heartbeat(turn.recv_blocked || io.reader.blocked())
            }

            () = tokio::task::yield_now(), if turn.control_exhausted => Ok(Flow::Next),

            // Keep the reactor polling for a follow-up send or reply, or end
            // an output pause. Yield every turn; idle and backpressured
            // peers still park.
            () = tokio::task::yield_now(), if turn.poll_transport || turn.output_paused => Ok(Flow::Next),
        }
    }

    fn on_cancel(&self) -> Flow {
        self.mark_slot_dead();
        Flow::Exit
    }

    /// A direct writer may own the transport. Every arm that can stage or
    /// write output takes it back first.
    fn claim_writer(&self) -> Flow {
        Flow::exit_unless(claim_direct_writer(self.transmit_slot.as_deref()))
    }

    fn on_command(&mut self, cmd: Option<PeerDriverCommand>) -> Result<Flow> {
        if self.claim_writer() == Flow::Exit {
            return Ok(Flow::Exit);
        }

        let input_failed = self.pending_input_error.is_some();
        let step = self
            .control
            .handle_command(cmd, &mut self.connection, input_failed)?;

        Ok(Flow::exit_unless(step != DriverStep::Close))
    }

    /// Actor output has room: refresh the control prefix, then retry a
    /// message parked for a full actor mailbox.
    fn on_output_ready(&mut self, ready: bool) -> Flow {
        if !ready {
            return Flow::Exit;
        }

        self.delivery.full_queue.note_space();
        self.outlet
            .output
            .set_control_prefix(self.peer_events.control_prefix());

        if self.delivery.sink.is_none()
            && let Some(message) = self.delivery.pending.take()
        {
            match self.outlet.view().try_send(message, false) {
                Ok(()) => {}
                Err(SendPipeError::Full(message)) => self.delivery.pending = Some(message),
                Err(SendPipeError::Closed(_)) => return Flow::Exit,
                #[cfg(feature = "dart")]
                Err(SendPipeError::Invalid(_)) => {
                    unreachable!("receive output has no transport send validator")
                }
            }
        }

        Flow::Next
    }

    fn on_authenticated_permit(&mut self, permit: AuthenticatedPermit<'_>) -> Flow {
        self.delivery.full_queue.note_space();
        match permit {
            Ok(permit) => {
                let message = self.delivery.pending.take().unwrap();
                let _ = self
                    .delivery
                    .sink
                    .as_mut()
                    .unwrap()
                    .send_reserved(message, permit);
            }
            // A closed user receive side drops input but keeps draining output.
            Err(_) if self.delivery.receive_closed() => self.control.discard_receive = true,
            Err(_) => return Flow::Exit,
        }

        Flow::Next
    }

    fn on_written(&mut self, res: io::Result<()>, turn: &Turn) -> Result<Flow> {
        let shutdown = turn.shutdown_ready;
        if let Err(error) = res {
            // A receive-only socket has no messages a dead writer could
            // strand. Its input may still hold what the peer sent before
            // going away: deliver that, until the input ends.
            if shutdown || self.connection.socket_type().sends_messages() {
                return Err(error.into());
            }

            self.output.close_writer();
            return Ok(Flow::Next);
        }

        self.latency.note_progress();
        if turn.writes_last_messages {
            self.delivery.closed_socket.note_progress();
        }

        // A peer that takes output is alive, however late its PONG comes.
        let last_output = turn.writes_last_messages && turn.watch_last_output;
        if last_output || self.delivery.full_queue.abandoned() {
            self.heartbeat.last_input = Instant::now();
        }

        if !shutdown {
            return Ok(Flow::Next);
        }

        // A WS close handshake ends both directions.
        if self.connection.is_closed() {
            return Ok(Flow::Exit);
        }

        // The peer may still be reading what we sent. Bytes it sends to a
        // closed socket, such as a PING, make the kernel reset the
        // connection and discard what it hasn't sent yet. Read until the
        // peer closes too.
        self.output.close_writer();
        self.control.await_peer_close();
        Ok(Flow::Next)
    }

    /// The persistent slot wait fired: re-arm it, then stage the slot.
    fn on_slot_wake<S>(&mut self, slot: &mut SlotWait<'_, S>) -> Flow {
        slot.rearm();
        self.on_slot_ready()
    }

    fn on_slot_ready(&mut self) -> Flow {
        if self.claim_writer() == Flow::Exit {
            return Flow::Exit;
        }

        self.output.stage_slot(self.transmit_slot.as_ref().unwrap());
        Flow::Next
    }

    fn after_yield(&mut self, resume_input: bool) -> Flow {
        if !self.peer_events.needs_drain() && resume_input && !self.delivery.discard_pending {
            self.pending_input_error = self.connection.resume_input().err();
        }

        Flow::Next
    }

    fn on_read(&mut self, res: io::Result<usize>) -> Result<Flow> {
        // A connection that was replaced during the read still delivers what
        // it read.
        let flow = self.claim_writer();
        if flow == Flow::Exit && !matches!(res, Ok(n) if n > 0) {
            return Ok(flow);
        }

        let n = match res {
            Ok(n) => n,
            // After our own shutdown the input is discarded, and ends with
            // the peer's close, cleanly or not.
            Err(_) if self.control.is_closing() && self.output.writer_closed() => {
                return Ok(Flow::Exit);
            }
            Err(error) => return Err(error.into()),
        };

        self.latency.note_progress();
        self.control.note_input();

        // EOF: no later write can reach the peer.
        if n == 0 {
            self.close_on_eof();
            return Ok(Flow::Exit);
        }

        // Input read ahead of a full queue may be old. Only a PONG in it
        // acknowledges a probe.
        if self.delivery.full_queue.abandoned() {
            self.delivery.full_queue.note_read_ahead(n);
        } else {
            self.heartbeat.probe.received_input();
        }

        // A large body read in progress is input, but not a whole frame yet.
        if self.read.has_pending_body() {
            self.heartbeat.last_input = Instant::now();
        } else {
            self.pending_input_error = self
                .read
                .handle_input(
                    n,
                    &mut self.connection,
                    &self.config,
                    &mut self.heartbeat.last_input,
                )
                .err();
        }

        Ok(flow)
    }

    fn on_offload(&mut self, first: OffloadResult) -> Result<Flow> {
        if self.claim_writer() == Flow::Exit {
            return Ok(Flow::Exit);
        }

        self.output.encoding.drain_ready_offload_batch(
            first,
            &self.connection,
            &mut self.output.frames,
        )?;

        Ok(Flow::Next)
    }

    fn on_data(&mut self, data: Option<PeerDriverData>) -> Flow {
        if self.claim_writer() == Flow::Exit {
            return Flow::Exit;
        }

        self.output
            .receive_data(data, self.transmit_slot.as_deref());
        Flow::Next
    }

    fn on_heartbeat(&mut self, recv_blocked: bool) -> Result<Flow> {
        if self.claim_writer() == Flow::Exit {
            return Ok(Flow::Exit);
        }

        self.heartbeat.tick(&mut self.connection, recv_blocked)?;
        Ok(Flow::Next)
    }
}

/// Re-arm a used credit unless the driver is exiting.
fn rearm_after<F, G>(credit: &mut ControlCredit<'_, F, G>, flow: Flow) -> Flow
where
    G: Fn() -> F,
{
    credit.rearm_if(flow == Flow::Next);
    flow
}

/// Control command. The inbox is polled only after a command or close woke
/// its gate.
fn gated_command<'a>(
    gate: &'a mut WakeGate,
    inbox: &'a mut control_inbox::Receiver,
) -> impl Future<Output = Option<PeerDriverCommand>> + 'a {
    std::future::poll_fn(move |cx| gate.poll(cx, |cx| inbox.poll_recv(cx)))
}

/// Hand the slot wakeup to the arm for this profile. Latency drivers poll it
/// before the reader, others after the data inbox.
fn slot_arms<T>(ready: &mut T, latency: bool) -> (Option<&mut T>, Option<&mut T>) {
    if latency {
        (Some(ready), None)
    } else {
        (None, Some(ready))
    }
}

/// Ready when `wait` is; pending without one.
async fn ready_or_pending<T: Future<Output = ()> + Unpin>(wait: Option<&mut T>) {
    match wait {
        Some(wait) => wait.await,
        None => std::future::pending().await,
    }
}

/// Fallback data-plane receive. Its select arm is gated on an open inbox.
async fn next_data(data: Option<&mut data_inbox::Receiver>) -> Option<PeerDriverData> {
    data.unwrap().recv().await
}

/// Send-pipe wakeup. Its select arm is gated on a pipe existing.
async fn pipe_ready(pipe: Option<&SendPipeConsumer>) {
    pipe.unwrap().ready().await;
}

/// Peer TTL expiry. Paced reads are local backpressure, not peer silence.
fn peer_ttl_expired(reader_blocked: bool) -> Result<Flow> {
    if reader_blocked {
        Ok(Flow::Next)
    } else {
        Err(Error::Timeout)
    }
}
