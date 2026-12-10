//! Multi-socket PUSH/PULL modes with per-socket counts.

use super::{
    RecvWindow, bench_options_client, cpu_time_secs, drain_warmup, multi_pull_drain_batch,
    quantile, send_fast, wait_for_start_barrier,
};
use crate::json_payload::bench_payload;
use omq_tokio::{Endpoint, Message, SocketType, blocking};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[allow(clippy::needless_pass_by_value)]
pub(super) fn run_multi_pull(
    ctx: &omq_tokio::Context,
    ep: Endpoint,
    size: usize,
    duration: Duration,
    socket_count: usize,
) {
    let mut sockets = Vec::with_capacity(socket_count);

    for _ in 0..socket_count {
        let s = ctx.blocking_socket(SocketType::Pull, bench_options_client(size));
        s.connect(ep.clone()).expect("pull connect");
        sockets.push(s);
    }

    measure_multi_recv(sockets, size, duration, "multi-pull");
}

/// Drains each connected socket on its own thread from the start barrier and
/// prints the per-socket counts of the measured window, labeled `mode`.
pub(super) fn measure_multi_recv(
    sockets: Vec<blocking::Socket>,
    size: usize,
    duration: Duration,
    mode: &str,
) {
    let drain_batch = multi_pull_drain_batch(size);
    std::thread::sleep(Duration::from_millis(500));
    wait_for_start_barrier();

    for s in &sockets {
        drain_warmup(s);
    }

    let started = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let handles = spawn_pull_drainers(sockets, drain_batch, &started, &stop);

    // Let the drainers reach steady state before the measured window opens.
    std::thread::sleep(Duration::from_millis(500));

    let cpu_before = cpu_time_secs();
    let t0 = Instant::now();
    started.store(true, Ordering::Release);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Release);

    let elapsed = t0.elapsed().as_secs_f64();
    let per_socket: Vec<u64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let cpu = cpu_time_secs() - cpu_before;

    RecvWindow {
        per_socket,
        elapsed,
        cpu,
    }
    .print_multi_recv(size, mode);
}

/// How long an idle drain thread blocks before it checks `stop` again.
const IDLE_RECV_TIMEOUT: Duration = Duration::from_millis(10);

/// One drain thread per socket. Each counts messages received in whole
/// `drain_batch` turns that start after `started` and end before `stop`.
fn spawn_pull_drainers(
    sockets: Vec<blocking::Socket>,
    drain_batch: usize,
    started: &Arc<AtomicBool>,
    stop: &Arc<AtomicBool>,
) -> Vec<std::thread::JoinHandle<u64>> {
    sockets
        .into_iter()
        .map(|sock| {
            let started = Arc::clone(started);
            let stop = Arc::clone(stop);

            std::thread::spawn(move || {
                let mut count = 0_u64;
                loop {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }

                    let measuring = started.load(Ordering::Acquire);
                    let mut received = 0;

                    for _ in 0..drain_batch {
                        if sock.try_recv().is_err() {
                            break;
                        }

                        received += 1;
                    }

                    // Nothing queued: block for the next message, as the
                    // libzmq peer does in `zmq_msg_recv`. Polling would take
                    // CPU time from the IO thread.
                    if received == 0 && sock.recv_timeout(IDLE_RECV_TIMEOUT).is_ok() {
                        received = 1;
                    }

                    // Count only whole turns inside the measured interval.
                    if measuring && !stop.load(Ordering::Acquire) {
                        count += received;
                    }
                }

                count
            })
        })
        .collect()
}

#[allow(clippy::needless_pass_by_value)]
pub(super) fn run_multi_push(
    ctx: &omq_tokio::Context,
    ep: Endpoint,
    size: usize,
    socket_count: usize,
    duration: Option<f64>,
) {
    let batch = multi_pull_drain_batch(size);
    let mut sockets = Vec::with_capacity(socket_count);

    for _ in 0..socket_count {
        let s = ctx.blocking_socket(SocketType::Push, bench_options_client(size));
        s.connect(ep.clone()).expect("push connect");
        sockets.push(s);
    }

    let payload = bench_payload(size);
    let counters: Vec<_> = (0..socket_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    wait_for_start_barrier();

    let _handles: Vec<_> = sockets
        .into_iter()
        .zip(counters.iter().cloned())
        .map(|(sock, counter)| {
            let p = payload.clone();
            std::thread::spawn(move || {
                let mut count = 0_u64;
                if p.len() <= omq_tokio::message::MAX_INLINE_MESSAGE {
                    loop {
                        for _ in 0..batch {
                            send_fast(&sock, Message::from_slice(&p));
                            count += 1;
                        }

                        counter.store(count, Ordering::Relaxed);
                    }
                }

                let msg = Message::single(p);
                loop {
                    for _ in 0..batch {
                        send_fast(&sock, msg.clone());
                        count += 1;
                    }

                    counter.store(count, Ordering::Relaxed);
                }
            })
        })
        .collect();

    // Without a duration the senders run until the process is killed.
    let Some(duration) = duration else {
        std::thread::park();
        return;
    };

    std::thread::sleep(Duration::from_secs_f64(duration));
    print_multi_push(&counters, duration, size);
}

/// Print totals and the per-socket send rate spread and quantiles.
fn print_multi_push(counters: &[Arc<AtomicU64>], elapsed: f64, size: usize) {
    let socket_count = counters.len();
    let rates: Vec<f64> = counters
        .iter()
        .map(|c| c.load(Ordering::Relaxed) as f64 / elapsed)
        .collect();
    let total: u64 = counters.iter().map(|c| c.load(Ordering::Relaxed)).sum();
    let mut sorted = rates.clone();
    sorted.sort_unstable_by(f64::total_cmp);

    println!(
        "{total} {elapsed:.6} {size} {:.6} {socket_count} {:.1} {:.1} {:.1} {:.1} {:.1} {:.1} {:.1}",
        cpu_time_secs(),
        sorted[0],
        sorted[socket_count - 1],
        quantile(&sorted, 0.10),
        quantile(&sorted, 0.25),
        quantile(&sorted, 0.50),
        quantile(&sorted, 0.75),
        quantile(&sorted, 0.90),
    );
}
