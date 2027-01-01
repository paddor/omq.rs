//! Builds the benchmark targets and runs one benchmark process per run.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::Deserialize;

use crate::cells::{Bench, Cell, Metric, Run};

/// Keeps branches off 32-byte boundaries. On Skylake-derived CPUs the JCC
/// erratum otherwise moves identical loops by up to 20% between builds.
const JCC_FLAGS: &str = "-C llvm-args=-x86-branches-within-32B-boundaries";

/// Benchmark settings for one gate run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Sampling {
    pub(crate) samples: usize,
    pub(crate) secs: f64,
    pub(crate) warmup_secs: f64,
    pub(crate) wake_rounds: usize,
}

impl Sampling {
    pub(crate) const FULL: Self = Self {
        samples: 5,
        secs: 1.0,
        warmup_secs: 0.25,
        wake_rounds: 10_000,
    };
    pub(crate) const SMOKE: Self = Self {
        samples: 3,
        secs: 0.5,
        warmup_secs: 0.1,
        wake_rounds: 2_000,
    };
}

/// RUSTFLAGS for the benchmark build on this architecture.
pub(crate) const fn rustflags() -> Option<&'static str> {
    if cfg!(target_arch = "x86_64") {
        Some(JCC_FLAGS)
    } else {
        None
    }
}

/// Builds the benchmark targets in their own target directory, so the gate
/// flags never rebuild the default one. fanring gets the `async` feature and
/// yring its default features, as OMQ uses them.
pub(crate) fn build(repo: &Path) -> Result<HashMap<Bench, PathBuf>, String> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut command = Command::new(cargo);
    command
        .current_dir(repo)
        .args(["bench", "-p", "fanring", "-p", "yring", "--no-run"])
        .args(["--features", "fanring/async"])
        .arg("--message-format=json-render-diagnostics")
        .env("CARGO_TARGET_DIR", repo.join("target/perf-gate"))
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .stderr(Stdio::inherit());
    for bench in Bench::ALL {
        command.args(["--bench", bench.target()]);
    }
    match rustflags() {
        Some(flags) => command.env("RUSTFLAGS", flags),
        None => command.env_remove("RUSTFLAGS"),
    };
    let output = command
        .output()
        .map_err(|error| format!("cannot run cargo: {error}"))?;
    if !output.status.success() {
        return Err("building the benchmarks failed".into());
    }
    let executables = executables(&String::from_utf8_lossy(&output.stdout));
    match Bench::ALL
        .iter()
        .find(|bench| !executables.contains_key(bench))
    {
        Some(bench) => Err(format!("cargo built no {} executable", bench.target())),
        None => Ok(executables),
    }
}

#[derive(Debug, Deserialize)]
struct Artifact {
    reason: String,
    #[serde(default)]
    target: Option<Target>,
    #[serde(default)]
    executable: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
struct Target {
    name: String,
}

/// Bench executables from cargo's JSON messages.
pub(crate) fn executables(messages: &str) -> HashMap<Bench, PathBuf> {
    messages
        .lines()
        .filter_map(|line| serde_json::from_str::<Artifact>(line).ok())
        .filter(|artifact| artifact.reason == "compiler-artifact")
        .filter_map(|artifact| {
            let name = artifact.target?.name;
            let bench = Bench::ALL.into_iter().find(|b| b.target() == name)?;
            Some((bench, artifact.executable?))
        })
        .collect()
}

/// What one benchmark process measures.
#[derive(Debug)]
pub(crate) struct Request<'a> {
    pub(crate) run: Run,
    pub(crate) implementations: &'a [&'static str],
    pub(crate) sampling: Sampling,
}

/// Runs `executable` for `request` with results in the fresh `dir`.
pub(crate) fn run(
    executable: &Path,
    request: &Request<'_>,
    dir: &Path,
) -> Result<Vec<Row>, String> {
    fs::create_dir_all(dir).map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
    let mut command = Command::new(executable);
    // Settings from the caller's shell would change what the cells measure.
    for (key, _) in std::env::vars_os() {
        let key_text = key.to_string_lossy();
        if key_text.starts_with("FANRING_") || key_text.starts_with("YRING_BENCH_") {
            command.env_remove(key);
        }
    }
    let output = command
        .envs(environment(request, dir))
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("cannot run {}: {error}", executable.display()))?;
    if !output.status.success() {
        print!("{}", String::from_utf8_lossy(&output.stdout));
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
        return Err(format!(
            "{} failed: {}",
            executable.display(),
            output.status
        ));
    }
    read_rows(dir)
}

/// Benchmark environment for `request`, with results in `dir`.
pub(crate) fn environment(request: &Request<'_>, dir: &Path) -> Vec<(&'static str, OsString)> {
    if request.run.bench == Bench::Spsc {
        yring_environment(request, dir)
    } else {
        fanring_environment(request, dir)
    }
}

/// The yring comparison takes a result file and exact channel and payload
/// names. A fixed source revision saves it a `git` call.
fn yring_environment(request: &Request<'_>, dir: &Path) -> Vec<(&'static str, OsString)> {
    let Request {
        run,
        implementations,
        sampling,
    } = request;
    vec![
        (
            "YRING_BENCH_RESULTS",
            dir.join("yring").join("comparison.jsonl").into_os_string(),
        ),
        ("YRING_BENCH_CHANNELS", implementations.join(",").into()),
        ("YRING_BENCH_PAYLOADS", run.bench_payload().into()),
        ("YRING_BENCH_SAMPLES", sampling.samples.to_string().into()),
        ("YRING_BENCH_SECS", sampling.secs.to_string().into()),
        (
            "YRING_BENCH_WARMUP_SECS",
            sampling.warmup_secs.to_string().into(),
        ),
        ("YRING_BENCH_SOURCE_REVISION", "perf-gate".into()),
    ]
}

fn fanring_environment(request: &Request<'_>, dir: &Path) -> Vec<(&'static str, OsString)> {
    let Request {
        run,
        implementations,
        sampling,
    } = request;
    let mut env = vec![
        ("FANRING_BENCH_CACHE_DIR", dir.as_os_str().to_owned()),
        ("FANRING_BENCH_IMPLS", implementations.join(",").into()),
    ];
    if run.bench == Bench::Wake {
        env.push((
            "FANRING_WAKE_ROUNDS",
            sampling.wake_rounds.to_string().into(),
        ));
        return env;
    }
    env.extend([
        ("FANRING_BENCH_MODE", run.mode.label().into()),
        ("FANRING_BENCH_PAYLOADS", run.payload.into()),
        ("FANRING_BENCH_PRODUCERS", run.producers.to_string().into()),
        ("FANRING_BENCH_SAMPLES", sampling.samples.to_string().into()),
        ("FANRING_BENCH_SECS", sampling.secs.to_string().into()),
        (
            "FANRING_BENCH_WARMUP_SECS",
            sampling.warmup_secs.to_string().into(),
        ),
    ]);
    if run.bench == Bench::Mpmc {
        env.push(("FANRING_BENCH_CONSUMERS", run.consumers.to_string().into()));
    }
    env
}

/// The fields of a throughput or wake latency row the gate reads. yring
/// rows use other names for two of them.
#[derive(Debug, Deserialize, PartialEq)]
pub(crate) struct Row {
    /// fanring rows call it `implementation`, yring rows `channel`.
    #[serde(alias = "channel")]
    pub(crate) implementation: String,
    #[serde(default, alias = "throughput_items_per_sec")]
    pub(crate) items_per_sec: Option<f64>,
    #[serde(default)]
    pub(crate) operation: Option<String>,
    #[serde(default)]
    pub(crate) p50_ns: Option<u64>,
}

/// Rows of every JSONL file one level below `dir`.
fn read_rows(dir: &Path) -> Result<Vec<Row>, String> {
    let read_error = |error: std::io::Error| format!("cannot read {}: {error}", dir.display());
    let mut rows = Vec::new();
    for entry in fs::read_dir(dir).map_err(read_error)? {
        let implementation_dir = entry.map_err(read_error)?.path();
        for file in fs::read_dir(&implementation_dir).map_err(read_error)? {
            let path = file.map_err(read_error)?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            {
                let contents = fs::read_to_string(&path).map_err(read_error)?;
                rows.extend(
                    parse_rows(&contents)
                        .map_err(|error| format!("{}: {error}", path.display()))?,
                );
            }
        }
    }
    Ok(rows)
}

pub(crate) fn parse_rows(contents: &str) -> Result<Vec<Row>, serde_json::Error> {
    contents
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(serde_json::from_str)
        .collect()
}

/// The value of `cell` in `rows`: the median throughput of its samples or
/// its wake latency p50 in microseconds.
pub(crate) fn value(cell: &Cell, rows: &[Row]) -> Option<f64> {
    let values = rows
        .iter()
        .filter(|row| row.implementation == cell.implementation)
        .filter_map(|row| match cell.metric {
            Metric::Throughput => row.items_per_sec,
            Metric::WakeP50(operation) => row
                .p50_ns
                .filter(|_| row.operation.as_deref() == Some(operation))
                .map(|ns| ns as f64 / 1_000.0),
        })
        .collect();
    median(values)
}

/// Median, or the midpoint of the two middle values for an even count.
pub(crate) fn median(mut values: Vec<f64>) -> Option<f64> {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    match values.len() {
        0 => None,
        len if len % 2 == 0 => Some(values[middle - 1].midpoint(values[middle])),
        _ => Some(values[middle]),
    }
}
