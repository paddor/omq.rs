//! Two-process Dart/TCP/QUIC peers. Only socket APIs carry measured messages.
//! Stdin coordinates the measurement window; stdout contains JSON events.

use std::collections::VecDeque;
use std::io::{BufRead, Write};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use omq_tokio::blocking::{BlockingRecvCancel, Socket};
use omq_tokio::diagnostics::{dart_capabilities, dart_stats};
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{
    Context, DartCongestion, DartStats, Message, Options, PayloadPool, SocketType, TrySendError,
};

#[path = "perf_verify/affinity.rs"]
mod affinity;

#[path = "dart_bench/current.rs"]
mod current;

#[cfg(feature = "quic")]
mod ws_bench_config;

const CLOCK_MESSAGES: usize = 64;
const POOL_SLOTS: usize = 8192;
const POOL_SLOT_BYTES: usize = 2048;
const SETUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuntimeMode {
    Owned,
    Current,
    CurrentPoll,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Scatter,
    Gather,
    Client,
    Server,
}

impl Role {
    fn parse(name: &str) -> Self {
        match name {
            "scatter" => Self::Scatter,
            "gather" => Self::Gather,
            "client" => Self::Client,
            "server" => Self::Server,
            _ => panic!("unknown role"),
        }
    }

    fn socket_type(self) -> SocketType {
        match self {
            Self::Scatter => SocketType::Scatter,
            Self::Gather => SocketType::Gather,
            Self::Client => SocketType::Client,
            Self::Server => SocketType::Server,
        }
    }

    fn receiving(self) -> bool {
        matches!(self, Self::Gather | Self::Server)
    }

    /// CLIENT/SERVER round trips; SCATTER/GATHER measure throughput.
    fn latency(self) -> bool {
        matches!(self, Self::Client | Self::Server)
    }
}

/// Spin budgets and DART settings applied to the socket options.
struct Tuning {
    spin: Duration,
    io_spin: Duration,
    window_messages: usize,
    congestion: DartCongestion,
}

struct Config {
    role: Role,
    endpoint: omq_tokio::Endpoint,
    size: usize,
    duration: Duration,
    iterations: usize,
    warmup: usize,
    throughput_warmup: Duration,
    drain: Duration,
    tuning: Tuning,
    runtime: RuntimeMode,
}

impl Config {
    fn parse() -> Self {
        let args: Vec<_> = std::env::args().collect();
        assert!(
            (10..=11).contains(&args.len()),
            "role endpoint size seconds iterations warmup spin_us io_spin_us lan|adaptive [current|current-poll]"
        );

        let runtime = match args.get(10).map(String::as_str) {
            None => RuntimeMode::Owned,
            Some("current") => RuntimeMode::Current,
            Some("current-poll") => RuntimeMode::CurrentPoll,
            Some(_) => panic!("unknown runtime mode"),
        };

        let size = args[3].parse().expect("body size");
        let spin = spin_budget(&args[7]);
        let io_spin = spin_budget(&args[8]);
        assert!((8..=8_388_608).contains(&size));

        #[cfg(feature = "quic")]
        ws_bench_config::set_endpoint(Some(&args[2]));

        assert!(spin <= Duration::from_micros(50) || spin == Duration::MAX);
        assert!(io_spin <= Duration::from_micros(50) || io_spin == Duration::MAX);
        assert!(runtime == RuntimeMode::Owned || (spin.is_zero() && io_spin.is_zero()));

        Self {
            role: Role::parse(&args[1]),
            endpoint: args[2].parse().expect("endpoint"),
            size,
            duration: Duration::from_secs_f64(args[4].parse().expect("seconds")),
            iterations: args[5].parse().expect("iterations"),
            warmup: args[6].parse().expect("warmup"),
            throughput_warmup: Duration::from_secs_f64(
                std::env::var("OMQ_DART_WARMUP_SECS")
                    .map_or(0.2, |value| value.parse().expect("warmup seconds")),
            ),
            drain: Duration::from_secs_f64(
                std::env::var("OMQ_DART_DRAIN_SECS")
                    .map_or(2.0, |value| value.parse().expect("drain seconds")),
            ),
            tuning: Tuning {
                spin,
                io_spin,
                window_messages: std::env::var("OMQ_DART_WINDOW_MESSAGES")
                    .map_or(256, |value| value.parse().expect("window_messages")),
                congestion: match args[9].as_str() {
                    "lan" => DartCongestion::Lan,
                    "adaptive" => DartCongestion::Adaptive,
                    _ => panic!("unknown congestion mode"),
                },
            },
            runtime,
        }
    }

    /// Native DART endpoint rather than TCP or QUIC.
    fn native(&self) -> bool {
        matches!(self.endpoint, omq_tokio::Endpoint::Dart { .. })
    }

    /// Every DART role but SCATTER receives into a payload pool.
    fn recv_pool(&self) -> bool {
        self.native() && self.role != Role::Scatter
    }

    /// Send-side body pool; receivers have none.
    fn send_pool(&self) -> Option<PayloadPool> {
        (!self.role.receiving()).then(|| {
            let (slot_bytes, slots) = if self.native() {
                (POOL_SLOT_BYTES, POOL_SLOTS)
            } else {
                (1024, 1024)
            };

            PayloadPool::new([(slot_bytes, slots)]).unwrap()
        })
    }

    fn options(&self) -> Options {
        let tuning = &self.tuning;
        let mut options = Options::default().recv_spin(tuning.spin);

        options.workload_profile = Some(if self.role.latency() {
            WorkloadProfile::Latency
        } else {
            WorkloadProfile::Throughput
        });

        options.recv_batching = !self.role.latency();
        options.dart.io_spin = tuning.io_spin;
        options.dart.window_messages = tuning.window_messages;
        options.dart.congestion = tuning.congestion;

        if self.recv_pool() {
            options.recv_payload_pool =
                Some(PayloadPool::new([(POOL_SLOT_BYTES, POOL_SLOTS)]).unwrap());
        }

        #[cfg(feature = "quic")]
        ws_bench_config::configure(&mut options);
        options
    }

    /// The coordinator's ready event: placement, offloads, and DART setup.
    fn ready_event(&self, affinity: &affinity::Affinity, offloads: &str) -> String {
        let wire_version = if self.native() {
            omq_proto::dart::VERSION.to_string()
        } else {
            "null".into()
        };

        let (capacity, slot_bytes) = if self.recv_pool() {
            (POOL_SLOTS, POOL_SLOT_BYTES)
        } else {
            (0, 0)
        };

        format!(
            "{{\"event\":\"ready\",\"affinity\":\"{}\",\"offloads\":{offloads},\"dart_wire_version\":{wire_version},\"dart_window_messages\":{},\"recv_pool_capacity\":{capacity},\"recv_pool_slot_bytes\":{slot_bytes}}}",
            affinity.description(),
            self.tuning.window_messages,
        )
    }
}

fn spin_budget(argument: &str) -> Duration {
    if argument == "continuous" {
        Duration::MAX
    } else {
        Duration::from_micros(argument.parse().expect("spin_us"))
    }
}

fn emit(event: &str) {
    println!("{event}");
    std::io::stdout().flush().unwrap();
}

fn emit_bound(endpoint: &omq_tokio::Endpoint) {
    emit(&format!(
        "{{\"event\":\"bound\",\"endpoint\":\"{endpoint}\"}}"
    ));
}

fn offloads(socket: &Socket) -> String {
    format_offloads(dart_capabilities(socket))
}

fn format_offloads(capabilities: Option<omq_tokio::DartCapabilities>) -> String {
    let Some(capabilities) = capabilities else {
        return "null".into();
    };

    let ecn = |available: Option<bool>| match available {
        Some(true) => "true",
        Some(false) => "false",
        None => "null",
    };

    format!(
        "{{\"gso_segments\":{},\"gro_segments\":{},\"ecn_ipv4\":{},\"ecn_ipv6\":{},\"may_fragment\":{}}}",
        capabilities.max_gso_segments,
        capabilities.max_gro_segments,
        ecn(capabilities.ecn_ipv4),
        ecn(capabilities.ecn_ipv6),
        capabilities.may_fragment,
    )
}

fn start() -> Instant {
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line).unwrap();
    let epoch = UNIX_EPOCH + Duration::from_nanos(line.trim().parse().expect("start_ns"));
    let delay = epoch.duration_since(SystemTime::now()).expect("late start");
    let at = Instant::now() + delay;
    std::thread::sleep(delay);

    at
}

fn timed_cancel(at: Instant) -> Arc<BlockingRecvCancel> {
    let cancel = Arc::new(BlockingRecvCancel::new());
    cancel.register_current_thread_once();
    let timer = cancel.clone();

    std::thread::spawn(move || {
        std::thread::sleep(at.saturating_duration_since(Instant::now()));
        timer.cancel();
    });

    cancel
}

fn make_body(pool: &PayloadPool, size: usize, tag: u64) -> Option<Message> {
    if size > pool.max_size() {
        let mut body = vec![7; size];
        body[..8].copy_from_slice(&tag.to_le_bytes());
        return Some(Message::single(body));
    }

    pool.try_message(size, |body| {
        body.fill(7);
        body[..8].copy_from_slice(&tag.to_le_bytes());
    })
    .unwrap()
}

// A failed attempt keeps polling for one bounded window before yielding.
// Any progress starts a fresh window; zero spin yields immediately.
struct CapacityWait {
    spin: Duration,
    deadline: Option<Instant>,
}

impl CapacityWait {
    fn stalled(&mut self, now: Instant) {
        if self.spin == Duration::MAX {
            std::hint::spin_loop();
            return;
        }

        let deadline = *self.deadline.get_or_insert_with(|| now + self.spin);
        if now >= deadline {
            std::thread::yield_now();
            self.deadline = None;
        } else {
            std::hint::spin_loop();
        }
    }

    fn progressed(&mut self) {
        self.deadline = None;
    }
}

/// Send counters for one scatter run. The tag's top bit marks a body sent
/// inside the measured window.
#[derive(Default)]
struct ScatterCounts {
    offered: u64,
    warmup_offered: u64,
    pool_empty: u64,
}

impl ScatterCounts {
    #[inline]
    fn sent(&mut self, measured: bool) {
        if measured {
            self.offered += 1;
        } else {
            self.warmup_offered += 1;
        }
    }
}

/// Bodies come from the send pool, or from a recycled cache when the
/// size exceeds the pool's largest slot.
struct BodySource<'a> {
    cache: Option<BodyCache>,
    pool: &'a PayloadPool,
    size: usize,
}

impl<'a> BodySource<'a> {
    fn new(pool: &'a PayloadPool, size: usize) -> Self {
        let cache = (size > pool.max_size()).then(|| BodyCache::new(size));
        Self { cache, pool, size }
    }

    /// A tagged body, or `None` while every slot is still in flight.
    #[inline]
    fn next(&mut self, tag: u64) -> Option<Message> {
        if let Some(cache) = &mut self.cache {
            cache.message(tag)
        } else {
            self.pool
                .try_message(self.size, |body| {
                    body.fill(7);
                    write_tag(body, tag);
                })
                .unwrap()
        }
    }
}

fn scatter(socket: &Socket, config: &Config, pool: &PayloadPool, at: Instant) {
    let mut bodies = BodySource::new(pool, config.size);
    let measure_at = at + config.throughput_warmup;
    let until = measure_at + config.duration;

    let mut pending = None;
    let mut counts = ScatterCounts::default();
    let mut sequence = 0u64;
    let mut wait = CapacityWait {
        spin: config.tuning.spin,
        deadline: None,
    };
    let mut now = at;
    let mut until_clock = 0;

    loop {
        // Submit messages individually. Read time every 64 successful sends,
        // or at most eight capacity probes while making no progress.
        if until_clock == 0 {
            now = Instant::now();
            until_clock = CLOCK_MESSAGES;
        }

        if now >= until {
            break;
        }

        if pending.is_none() {
            let measured = now >= measure_at;
            let tag = sequence | (u64::from(measured) << 63);

            if let Some(body) = bodies.next(tag) {
                sequence += 1;
                pending = Some((body, measured));
            } else {
                counts.pool_empty += 1;
            }
        }

        let Some((body, measured)) = pending.take() else {
            wait.stalled(now);
            until_clock = until_clock.min(8) - 1;
            continue;
        };

        match socket.try_send(body) {
            Ok(()) => {
                counts.sent(measured);
                wait.progressed();
                until_clock -= 1;
            }
            Err(TrySendError::Full(body)) => {
                pending = Some((body, measured));
                wait.stalled(now);
                until_clock = until_clock.min(8) - 1;
            }
            Err(error) => panic!("send failed: {error}"),
        }
    }

    drop(pending);
    std::thread::sleep((config.drain / 2).min(Duration::from_secs(1)));

    if config.native() {
        let all_offered = counts.offered + counts.warmup_offered;
        wait_acknowledged(socket, all_offered, until + config.drain, &mut wait);
    }

    scatter_result(socket, config, &counts);
}

fn scatter_result(socket: &Socket, config: &Config, counts: &ScatterCounts) {
    let native = config.native();
    let ScatterCounts {
        offered,
        warmup_offered,
        pool_empty,
    } = *counts;
    let stats = dart_stats(socket);

    let unacknowledged = if native {
        (offered + warmup_offered).saturating_sub(stats.acknowledged)
    } else {
        0
    };

    let sent = if native {
        stats
            .sent_messages
            .saturating_sub(warmup_offered)
            .to_string()
    } else {
        "null".into()
    };

    emit(&format!(
        "{{\"event\":\"result\",\"offered\":{offered},\"warmup_offered\":{warmup_offered},\"unacknowledged\":{unacknowledged},\"seconds\":{},\"sent\":{sent},\"pool_empty\":{pool_empty},\"send_failures\":{},\"retransmitted\":{},\"credit_stalls\":{},\"congestion_stalls\":{},\"ecn_failures\":{},\"offloads\":{}}}",
        config.duration.as_secs_f64(),
        stats.send_failures,
        stats.retransmitted,
        stats.credit_stalls,
        stats.congestion_stalls,
        stats.ecn_failures,
        offloads(socket),
    ));
}

#[inline]
fn write_tag(body: &mut [u8], tag: u64) {
    body[..8].copy_from_slice(&tag.to_le_bytes());
    if body.len() >= 16 {
        body[8..16].copy_from_slice(&(!tag).to_le_bytes());
    }
}

struct BodyCache {
    bodies: VecDeque<bytes::Bytes>,
}

impl BodyCache {
    fn new(size: usize) -> Self {
        let count = (1024 * 1024 / size).clamp(64, 1024);
        Self {
            bodies: (0..count)
                .map(|_| bytes::Bytes::from(vec![7; size]))
                .collect(),
        }
    }

    fn message(&mut self, tag: u64) -> Option<Message> {
        let bytes = self.bodies.pop_front().expect("bounded body cache");
        // Retained transport or repair views prevent mutation in flight.
        let mut body = match bytes.try_into_mut() {
            Ok(body) => body,
            Err(bytes) => {
                self.bodies.push_front(bytes);
                return None;
            }
        };

        write_tag(&mut body, tag);
        let body = body.freeze();
        let message = Message::single(body.clone());
        self.bodies.push_back(body);

        Some(message)
    }
}

fn wait_acknowledged(socket: &Socket, count: u64, deadline: Instant, wait: &mut CapacityWait) {
    while dart_stats(socket).acknowledged < count {
        let now = Instant::now();
        if now >= deadline {
            break;
        }

        wait.stalled(now);
    }
}

/// Receive-side integrity counters. `expected` is the next sequence number;
/// a lower one is a duplicate and a higher one skips a gap.
#[derive(Default)]
struct GatherTally {
    received: u64,
    total: u64,
    expected: u64,
    duplicates: u64,
    gaps: u64,
    corrupt: u64,
}

impl GatherTally {
    /// Validate one batch and return how many bodies carry the measured bit.
    #[inline]
    fn check_batch(&mut self, batch: &[Message], size: usize) -> u64 {
        let mut measured = 0u64;
        for message in batch {
            let body = message.part_slice(0).expect("single body");
            if body.len() != size {
                self.corrupt += 1;
                continue;
            }

            let tag = u64::from_le_bytes(body[..8].try_into().unwrap());
            let valid = if body.len() >= 16 {
                let check = u64::from_le_bytes(body[8..16].try_into().unwrap());
                check == !tag && valid_padding(&body[16..])
            } else {
                valid_padding(&body[8..])
            };

            if !valid {
                self.corrupt += 1;
            }

            let sequence = tag & !(1 << 63);
            if sequence < self.expected {
                self.duplicates += 1;
            } else {
                self.gaps += sequence - self.expected;
                self.expected = sequence + 1;
            }

            measured += tag >> 63;
        }

        measured
    }
}

fn gather(socket: &Socket, config: &Config, at: Instant) {
    let recycle_pooled = config.native() && config.size > omq_tokio::message::MAX_INLINE_MESSAGE;
    let until = at + config.throughput_warmup + config.duration;
    let cancel = timed_cancel(until + config.drain);
    let mut batch = Vec::with_capacity(256);
    let mut tally = GatherTally::default();

    while socket
        .recv_many_registered_cancelable_into(256, &cancel, &mut batch)
        .unwrap()
        .is_some()
    {
        let measured = tally.check_batch(&batch, config.size);
        tally.total += measured;

        // Bodies drained after the window still count toward the total only.
        if Instant::now() <= until {
            tally.received += measured;
        }

        if recycle_pooled {
            while !batch.is_empty() {
                PayloadPool::recycle_many(&mut batch, 64);
            }
        } else {
            batch.clear();
        }
    }

    gather_result(socket, config, &tally);
}

fn gather_result(socket: &Socket, config: &Config, tally: &GatherTally) {
    let GatherTally {
        received,
        total,
        duplicates,
        gaps,
        corrupt,
        ..
    } = *tally;

    let stats = dart_stats(socket);
    emit(&format!(
        "{{\"event\":\"result\",\"received\":{received},\"received_total\":{total},\"duplicates\":{duplicates},\"gaps\":{gaps},\"corrupt\":{corrupt},\"seconds\":{},\"received_datagrams\":{},\"pool_exhausted\":{},\"receive_overflow\":{},\"invalid_datagrams\":{},\"receive_failures\":{},\"ect0\":{},\"ect1\":{},\"ce\":{},\"ecn_unavailable\":{},\"offloads\":{}}}",
        config.duration.as_secs_f64(),
        stats.received_datagrams,
        stats.pool_exhausted,
        stats.receive_overflow,
        stats.invalid_datagrams,
        stats.receive_failures,
        stats.ect0,
        stats.ect1,
        stats.ce,
        stats.ecn_unavailable,
        offloads(socket),
    ));
}

fn valid_padding(bytes: &[u8]) -> bool {
    // Check every byte without a branch per byte. The reduction can be
    // vectorized; scalar early-exit iteration capped verified TCP at 2 GB/s.
    let (words, tail) = bytes.as_chunks::<8>();
    let difference = words.iter().fold(0, |difference, word| {
        difference | (u64::from_ne_bytes(*word) ^ 0x0707_0707_0707_0707)
    });

    difference == 0 && tail.iter().all(|byte| *byte == 7)
}

fn server(socket: &Socket) {
    let cancel = Arc::new(BlockingRecvCancel::new());
    cancel.register_current_thread_once();
    let stop = cancel.clone();

    std::thread::spawn(move || {
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line).unwrap();
        stop.cancel();
    });

    let mut replies = Vec::with_capacity(1);
    while socket
        .recv_many_registered_cancelable_into(1, &cancel, &mut replies)
        .unwrap()
        .is_some()
    {
        for reply in replies.drain(..) {
            socket.send(reply).unwrap();
        }
    }

    emit(&format!(
        "{{\"event\":\"result\",\"offloads\":{},{} }}",
        offloads(socket),
        latency_counters(dart_stats(socket)),
    ));
}

fn client(socket: &Socket, config: &Config, pool: &PayloadPool) {
    let mut samples = Vec::with_capacity(config.iterations);
    for index in 0..config.warmup + config.iterations {
        let tag = u64::try_from(index).unwrap();
        let body = make_body(pool, config.size, tag).expect("send pool exhausted");
        let at = Instant::now();
        socket.send(body).unwrap();
        let reply = socket
            .recv_timeout(Duration::from_secs(1))
            .expect("RTT timeout");
        let elapsed = at.elapsed().as_secs_f64() * 1e6;
        validate_reply(&reply, config.size, tag);

        if index >= config.warmup {
            samples.push(elapsed);
        }
    }

    latency_result(&mut samples, config, &offloads(socket), dart_stats(socket));
}

fn validate_reply(reply: &Message, size: usize, tag: u64) {
    assert_eq!(reply.byte_len(), size);
    assert_eq!(&reply.part_slice(0).unwrap()[..8], &tag.to_le_bytes());
    assert!(
        reply.part_slice(0).unwrap()[8..]
            .iter()
            .all(|byte| *byte == 7)
    );
}

fn save_latency_samples(samples: &[f64]) {
    let Some(path) = std::env::var_os("OMQ_DART_RTT_SAMPLES") else {
        return;
    };

    // Preserve chronological order. File I/O happens after every timed RTT.
    let mut output = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    writeln!(output, "sample,rtt_us").unwrap();

    for (index, sample) in samples.iter().enumerate() {
        writeln!(output, "{index},{sample:.6}").unwrap();
    }

    output.flush().unwrap();
}

fn latency_counters(stats: DartStats) -> String {
    format!(
        "\"retransmitted\":{},\"credit_stalls\":{},\"congestion_stalls\":{},\"send_failures\":{},\"receive_failures\":{},\"invalid_datagrams\":{},\"ecn_failures\":{}",
        stats.retransmitted,
        stats.credit_stalls,
        stats.congestion_stalls,
        stats.send_failures,
        stats.receive_failures,
        stats.invalid_datagrams,
        stats.ecn_failures,
    )
}

fn latency_result(samples: &mut [f64], config: &Config, offloads: &str, stats: DartStats) {
    save_latency_samples(samples);
    samples.sort_by(f64::total_cmp);

    let quantile = |numerator: usize, denominator: usize| {
        samples[((samples.len() - 1) * numerator).div_ceil(denominator)]
    };

    emit(&format!(
        "{{\"event\":\"result\",\"iterations\":{},\"p50_us\":{},\"p99_us\":{},\"p999_us\":{},\"max_us\":{},\"timeouts\":0,\"offloads\":{},{} }}",
        config.iterations,
        quantile(50, 100),
        quantile(99, 100),
        quantile(999, 1000),
        samples.last().unwrap(),
        offloads,
        latency_counters(stats),
    ));
}

fn main() {
    let config = Config::parse();
    let affinity = affinity::Affinity::from_env();

    if config.runtime != RuntimeMode::Owned {
        run_current_runtime(&config, &affinity);
        return;
    }

    let placement = if config.role.receiving() {
        affinity::Side::Receiver
    } else {
        affinity::Side::Sender
    };

    let context = Context::with_name("dartbench");
    affinity.pin_context("dartbench", 1, placement);
    pin_caller(&config, &affinity);
    let socket = context.blocking_socket(config.role.socket_type(), config.options());
    let pool = config.send_pool();

    if config.role.receiving() {
        emit_bound(&socket.bind(config.endpoint.clone()).unwrap());
    } else {
        socket.connect(config.endpoint.clone()).unwrap();
    }

    socket.wait_connected(1, SETUP_TIMEOUT).unwrap();
    emit(&config.ready_event(&affinity, &offloads(&socket)));

    let at = start();
    match config.role {
        Role::Scatter => scatter(&socket, &config, pool.as_ref().unwrap(), at),
        Role::Gather => gather(&socket, &config, at),
        Role::Client => client(&socket, &config, pool.as_ref().unwrap()),
        Role::Server => server(&socket),
    }

    socket.close().unwrap();
    context.term();
}

fn pin_caller(config: &Config, affinity: &affinity::Affinity) {
    if config.role.receiving() {
        affinity.pin_receiver();
    } else {
        affinity.pin(0);
    }
}

/// Run a latency role on the caller's current-thread runtime instead of an
/// owned OMQ context.
fn run_current_runtime(config: &Config, affinity: &affinity::Affinity) {
    assert!(config.role.latency());
    pin_caller(config, affinity);

    // A poll interval of 1 checks IO on every scheduler tick.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .event_interval(if config.runtime == RuntimeMode::CurrentPoll {
            1
        } else {
            61
        })
        .build()
        .unwrap()
        .block_on(current::run(config, affinity));
}
