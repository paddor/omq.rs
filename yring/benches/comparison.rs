use std::fs::{self, File, OpenOptions};
use std::hint::black_box;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIME_CHECK_INTERVAL: u64 = 1024;

fn before_deadline(deadline: Instant, polls: &mut u64) -> bool {
    let check_time = *polls & (TIME_CHECK_INTERVAL - 1) == 0;
    *polls += 1;
    !check_time || Instant::now() < deadline
}

#[derive(Clone, Copy)]
struct Config {
    duration: Duration,
    cpus: [core_affinity::CoreId; 2],
}

impl Config {
    fn pin(self, index: usize) {
        assert!(
            core_affinity::set_for_current(self.cpus[index]),
            "CPU pin failed"
        );
    }
}

fn cpu_pair() -> [core_affinity::CoreId; 2] {
    let mut available = core_affinity::get_core_ids().expect("CPU affinity unavailable");
    available.sort_unstable_by_key(|cpu| cpu.id);
    assert!(available.len() >= 2, "comparison needs two available CPUs");
    if let Ok(ids) = std::env::var("YRING_BENCH_CPUS") {
        let ids = ids
            .split(',')
            .map(|id| id.parse::<usize>().expect("invalid CPU ID"))
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 2, "YRING_BENCH_CPUS needs two CPU IDs");
        assert_ne!(ids[0], ids[1], "producer and consumer need different CPUs");
        let pair = [ids[0], ids[1]].map(|id| {
            *available
                .iter()
                .find(|cpu| cpu.id == id)
                .expect("CPU unavailable")
        });
        if let (Some(a), Some(b)) = (physical_core(pair[0].id), physical_core(pair[1].id)) {
            assert_ne!(a, b, "producer and consumer need different physical cores");
        }
        return pair;
    }
    let first = available[0];
    let second = available
        .iter()
        .copied()
        .find(|cpu| {
            cpu.id != first.id
                && match (physical_core(first.id), physical_core(cpu.id)) {
                    (Some(a), Some(b)) => a != b,
                    _ => true,
                }
        })
        .expect("comparison needs two physical cores");
    [first, second]
}

fn physical_core(cpu: usize) -> Option<(String, String)> {
    let base = PathBuf::from(format!("/sys/devices/system/cpu/cpu{cpu}/topology"));
    Some((
        fs::read_to_string(base.join("physical_package_id")).ok()?,
        fs::read_to_string(base.join("core_id")).ok()?,
    ))
}

fn rate(received: u64, sent: u64, start: Instant) -> f64 {
    assert_eq!(received, sent, "sent/received counts differ");
    received as f64 / start.elapsed().as_secs_f64()
}

fn yring_bench<T: Copy + Send + 'static>(
    config: Config,
    cap: usize,
    batch_size: usize,
    val: T,
) -> f64 {
    config.pin(1);
    let barrier = Arc::new(Barrier::new(2));
    let barrier2 = barrier.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (mut producer, mut consumer) = yring::spsc::<T>(cap);

    let stop2 = stop.clone();
    let sender = thread::spawn(move || {
        config.pin(0);
        barrier2.wait();
        let mut sent = 0u64;
        let mut pending = 0u64;
        while !stop2.load(Ordering::Relaxed) {
            if producer.push(val).is_ok() {
                sent += 1;
                pending += 1;
                if pending >= batch_size as u64 {
                    producer.flush();
                    pending = 0;
                }
            } else {
                producer.flush();
                thread::yield_now();
            }
        }
        producer.flush();
        sent
    });

    barrier.wait();
    let start = Instant::now();
    let mut received = 0u64;
    let deadline = start + config.duration;
    let mut polls = 0;
    while before_deadline(deadline, &mut polls) {
        if consumer.prefetch() > 0 {
            while let Some(value) = consumer.pop() {
                black_box(value);
                received += 1;
            }
            consumer.release();
        } else {
            thread::yield_now();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let sent = sender.join().unwrap();
    while consumer.prefetch() > 0 {
        while let Some(value) = consumer.pop() {
            black_box(value);
            received += 1;
        }
        consumer.release();
    }
    rate(received, sent, start)
}

fn rtrb_per_item<T: Copy + Send + 'static>(
    config: Config,
    cap: usize,
    _batch_size: usize,
    val: T,
) -> f64 {
    config.pin(1);
    let barrier = Arc::new(Barrier::new(2));
    let barrier2 = barrier.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (mut producer, mut consumer) = rtrb::RingBuffer::<T>::new(cap);

    let stop2 = stop.clone();
    let sender = thread::spawn(move || {
        config.pin(0);
        barrier2.wait();
        let mut sent = 0u64;
        while !stop2.load(Ordering::Relaxed) {
            if producer.push(val).is_ok() {
                sent += 1;
            } else {
                thread::yield_now();
            }
        }
        sent
    });

    barrier.wait();
    let start = Instant::now();
    let mut received = 0u64;
    let deadline = start + config.duration;
    let mut polls = 0;
    while before_deadline(deadline, &mut polls) {
        match consumer.pop() {
            Ok(value) => {
                black_box(value);
                received += 1;
            }
            Err(_) => thread::yield_now(),
        }
    }
    stop.store(true, Ordering::Relaxed);
    let sent = sender.join().unwrap();
    while let Ok(value) = consumer.pop() {
        black_box(value);
        received += 1;
    }
    rate(received, sent, start)
}

fn rtrb_chunked<T: Copy + Send + 'static>(
    config: Config,
    cap: usize,
    batch_size: usize,
    val: T,
) -> f64 {
    config.pin(1);
    let barrier = Arc::new(Barrier::new(2));
    let barrier2 = barrier.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (mut producer, mut consumer) = rtrb::RingBuffer::<T>::new(cap);

    let stop2 = stop.clone();
    let sender = thread::spawn(move || {
        config.pin(0);
        barrier2.wait();
        let mut sent = 0u64;
        while !stop2.load(Ordering::Relaxed) {
            match producer.write_chunk_uninit(batch_size) {
                Ok(chunk) => {
                    chunk.fill_from_iter(std::iter::repeat_n(val, batch_size));
                    sent += batch_size as u64;
                }
                Err(_) => thread::yield_now(),
            }
        }
        sent
    });

    barrier.wait();
    let start = Instant::now();
    let mut received = 0u64;
    let deadline = start + config.duration;
    let mut polls = 0;
    while before_deadline(deadline, &mut polls) {
        let avail = consumer.slots();
        if avail > 0 {
            if let Ok(chunk) = consumer.read_chunk(avail) {
                let (first, second) = chunk.as_slices();
                for &value in first.iter().chain(second) {
                    black_box(value);
                }
                received += chunk.len() as u64;
                chunk.commit_all();
            }
        } else {
            thread::yield_now();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let sent = sender.join().unwrap();
    while consumer.slots() > 0 {
        let chunk = consumer.read_chunk(consumer.slots()).unwrap();
        let (first, second) = chunk.as_slices();
        for &value in first.iter().chain(second) {
            black_box(value);
        }
        received += chunk.len() as u64;
        chunk.commit_all();
    }
    rate(received, sent, start)
}

fn crossbeam_bounded<T: Copy + Send + 'static>(
    config: Config,
    cap: usize,
    _batch_size: usize,
    val: T,
) -> f64 {
    config.pin(1);
    let barrier = Arc::new(Barrier::new(2));
    let barrier2 = barrier.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = crossbeam_channel::bounded::<T>(cap);

    let stop2 = stop.clone();
    let sender = thread::spawn(move || {
        config.pin(0);
        barrier2.wait();
        let mut sent = 0u64;
        while !stop2.load(Ordering::Relaxed) {
            if tx.try_send(val).is_ok() {
                sent += 1;
            } else {
                thread::yield_now();
            }
        }
        sent
    });

    barrier.wait();
    let start = Instant::now();
    let mut received = 0u64;
    let deadline = start + config.duration;
    let mut polls = 0;
    while before_deadline(deadline, &mut polls) {
        match rx.try_recv() {
            Ok(value) => {
                black_box(value);
                received += 1;
            }
            Err(_) => thread::yield_now(),
        }
    }
    stop.store(true, Ordering::Relaxed);
    let sent = sender.join().unwrap();
    while let Ok(value) = rx.try_recv() {
        black_box(value);
        received += 1;
    }
    rate(received, sent, start)
}

fn flume_bounded<T: Copy + Send + 'static>(
    config: Config,
    cap: usize,
    _batch_size: usize,
    val: T,
) -> f64 {
    config.pin(1);
    let barrier = Arc::new(Barrier::new(2));
    let barrier2 = barrier.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = flume::bounded::<T>(cap);

    let stop2 = stop.clone();
    let sender = thread::spawn(move || {
        config.pin(0);
        barrier2.wait();
        let mut sent = 0u64;
        while !stop2.load(Ordering::Relaxed) {
            if tx.try_send(val).is_ok() {
                sent += 1;
            } else {
                thread::yield_now();
            }
        }
        sent
    });

    barrier.wait();
    let start = Instant::now();
    let mut received = 0u64;
    let deadline = start + config.duration;
    let mut polls = 0;
    while before_deadline(deadline, &mut polls) {
        match rx.try_recv() {
            Ok(value) => {
                black_box(value);
                received += 1;
            }
            Err(_) => thread::yield_now(),
        }
    }
    stop.store(true, Ordering::Relaxed);
    let sent = sender.join().unwrap();
    while let Ok(value) = rx.try_recv() {
        black_box(value);
        received += 1;
    }
    rate(received, sent, start)
}

/// Channel names in result rows, in suite order.
const CHANNELS: [&str; 6] = [
    "yring (batch=1)",
    "yring (batch=64)",
    "rtrb per-item",
    "rtrb chunked",
    "crossbeam bounded",
    "flume bounded",
];

/// Payload names in result rows, in suite order.
const PAYLOADS: [&str; 4] = ["u64", "[u8; 32]", "[u8; 64]", "[u8; 128]"];

/// Names from the comma-separated variable `var`, or all `names` when it is
/// unset. Panics on an unknown name.
fn selected(var: &str, names: &[&'static str]) -> Vec<&'static str> {
    let Ok(value) = std::env::var(var) else {
        return names.to_vec();
    };
    let wanted: Vec<&str> = value.split(',').map(str::trim).collect();
    if let Some(unknown) = wanted.iter().find(|name| !names.contains(name)) {
        panic!("unknown {var} entry {unknown:?}");
    }
    names
        .iter()
        .copied()
        .filter(|name| wanted.contains(name))
        .collect()
}

struct Run {
    config: Config,
    samples: usize,
    warmup: Duration,
    id: String,
    source_revision: String,
    channels: Vec<&'static str>,
    results: BufWriter<std::fs::File>,
}

/// One measured sample of one channel.
struct Sample<'a> {
    channel: &'a str,
    payload: &'a str,
    payload_bytes: usize,
    batch_size: usize,
    index: usize,
    throughput: f64,
}

fn run_suite<T: Copy + Send + 'static>(run: &mut Run, payload: &str, val: T) {
    type Bench<T> = fn(Config, usize, usize, T) -> f64;
    let benches: [Bench<T>; 6] = [
        yring_bench,
        yring_bench,
        rtrb_per_item,
        rtrb_chunked,
        crossbeam_bounded,
        flume_bounded,
    ];
    let cases: Vec<usize> = (0..CHANNELS.len())
        .filter(|&index| run.channels.contains(&CHANNELS[index]))
        .collect();
    println!("--- {payload} ---");
    let batch_for = |index| if index == 1 || index == 3 { 64 } else { 1 };
    if !run.warmup.is_zero() {
        let warmup = Config {
            duration: run.warmup,
            ..run.config
        };
        for &index in &cases {
            benches[index](warmup, 1024, batch_for(index), val);
        }
    }
    for sample in 0..run.samples {
        for offset in 0..cases.len() {
            let index = cases[(offset + sample) % cases.len()];
            let throughput = benches[index](run.config, 1024, batch_for(index), val);
            let channel = CHANNELS[index];
            println!(
                "  {channel:<20} sample {}: {:>7.1}M items/s",
                sample + 1,
                throughput / 1_000_000.0
            );
            let sample = Sample {
                channel,
                payload,
                payload_bytes: std::mem::size_of::<T>(),
                batch_size: batch_for(index),
                index: sample,
                throughput,
            };
            write_row(run, &sample);
        }
    }
}

fn write_row(run: &mut Run, sample: &Sample<'_>) {
    let row = serde_json::json!({
        "run_id": run.id,
        "source_revision": run.source_revision,
        "channel": sample.channel,
        "payload": sample.payload,
        "payload_bytes": sample.payload_bytes,
        "capacity": 1024,
        "batch_size": sample.batch_size,
        "sample": sample.index,
        "samples": run.samples,
        // A full run's row count, also for filtered runs: the chart then
        // skips them as incomplete.
        "expected_rows": CHANNELS.len() * PAYLOADS.len() * run.samples,
        "duration_secs": run.config.duration.as_secs_f64(),
        "warmup_secs": run.warmup.as_secs_f64(),
        "producer_cpu": run.config.cpus[0].id,
        "consumer_cpu": run.config.cpus[1].id,
        "payload_handling": "read_each_value",
        "time_check_interval": TIME_CHECK_INTERVAL,
        "throughput_items_per_sec": sample.throughput,
    });
    serde_json::to_writer(&mut run.results, &row).expect("write benchmark row");
    writeln!(run.results).expect("write benchmark newline");
    run.results.flush().expect("flush benchmark results");
}

fn seconds(name: &str, default: f64) -> Duration {
    let seconds =
        std::env::var(name).map_or(default, |value| value.parse().expect("invalid duration"));
    assert!(seconds.is_finite() && seconds >= 0.0, "invalid duration");
    Duration::from_secs_f64(seconds)
}

fn results_path() -> PathBuf {
    std::env::var_os("YRING_BENCH_RESULTS").map_or_else(
        || {
            PathBuf::from(
                std::env::var_os("HOME").expect("set YRING_BENCH_RESULTS when HOME is absent"),
            )
            .join(".cache/yring/comparison.jsonl")
        },
        PathBuf::from,
    )
}

fn open_results(path: &Path) -> BufWriter<File> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).expect("create result directory");
    }
    BufWriter::new(
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open results"),
    )
}

fn source_revision() -> String {
    std::env::var("YRING_BENCH_SOURCE_REVISION").unwrap_or_else(|_| {
        let output = std::process::Command::new("git")
            .args(["rev-parse", "HEAD"])
            .output()
            .expect("read source revision");
        assert!(
            output.status.success(),
            "set YRING_BENCH_SOURCE_REVISION outside a Git checkout"
        );
        String::from_utf8(output.stdout)
            .expect("Git revision encoding")
            .trim()
            .to_owned()
    })
}

fn main() {
    let duration = seconds("YRING_BENCH_SECS", 2.0);
    assert!(!duration.is_zero(), "measurement duration must be positive");
    let samples = std::env::var("YRING_BENCH_SAMPLES")
        .map_or(5, |value| value.parse().expect("invalid sample count"));
    assert!(samples > 0, "sample count must be positive");
    let channels = selected("YRING_BENCH_CHANNELS", &CHANNELS);
    let payloads = selected("YRING_BENCH_PAYLOADS", &PAYLOADS);
    let cpus = cpu_pair();
    let path = results_path();
    let results = open_results(&path);
    let source_revision = source_revision();
    println!(
        "SPSC comparison ({samples} x {:.2}s, cap=1024, producer CPU {}, consumer CPU {}, results {})",
        duration.as_secs_f64(),
        cpus[0].id,
        cpus[1].id,
        path.display()
    );
    let mut run = Run {
        config: Config { duration, cpus },
        samples,
        warmup: seconds("YRING_BENCH_WARMUP_SECS", 0.25),
        id: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos()
            .to_string(),
        source_revision,
        channels,
        results,
    };
    for payload in payloads {
        match payload {
            "u64" => run_suite(&mut run, payload, 0u64),
            "[u8; 32]" => run_suite(&mut run, payload, [0u8; 32]),
            "[u8; 64]" => run_suite(&mut run, payload, [0u8; 64]),
            "[u8; 128]" => run_suite(&mut run, payload, [0u8; 128]),
            _ => unreachable!("selected payloads come from PAYLOADS"),
        }
    }
}
