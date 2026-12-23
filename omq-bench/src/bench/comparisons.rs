use super::make_run_id;
use super::pacing::{Paced, Pacer};
use crate::cli::ComparisonsArgs;
use crate::jsonl::{self, ComparisonRow};
use crate::process;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

mod build;
mod cells;
mod impls;
mod select;
mod table;

use build::{LIBZMQ_DRAFT_PEER, build_peers};
use cells::{
    Cell, CellResult, LatencyResult, LatencyWorkload, run_fanin_cell, run_fanout_cell,
    run_latency_cell, run_peer_fanout_cell, run_pubsub_cell, run_throughput_cell,
};
use impls::{
    ImplClass, ImplDef, TransportKind, find_impl, latency_env, supports_fanio,
    supports_latency_pair, supports_peer_fanout, supports_pushpull,
};
use select::{
    COMPARISON_CHART_SIZES, duration_and_rounds, exit_on_unknown_impls, latency_sizes_from,
    peer_features, random_base_port, selected_impl_names, selected_sizes, selected_transports,
};
use table::{
    Table, fmt_compact, fmt_full, median_by, print_latency_header, print_throughput_header,
};

// ---- Address generation ---------------------------------------------------

use std::sync::atomic::{AtomicU64, Ordering};

static ADDR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_addr_id() -> u64 {
    ADDR_COUNTER.fetch_add(1, Ordering::Relaxed)
}

fn uses_filesystem_ipc(impl_name: &str) -> bool {
    matches!(impl_name, "zmq.rs" | "rzmq" | "rzmq-iouring")
}

// ---- Cell functions -------------------------------------------------------

fn cleanup_ipc_addr(addr: &str, impl_name: &str) {
    if uses_filesystem_ipc(impl_name)
        && let Some(path) = addr.strip_prefix("ipc://")
        && !path.starts_with('@')
    {
        std::fs::remove_file(path).ok();
    }
}

// ---- Orchestration --------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum CellKind {
    Throughput,
    PubSub,
    FanOut,
    FanIn,
    PeerFanOut,
}

impl CellKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Throughput => "throughput",
            Self::PubSub => "pub_sub",
            Self::FanOut => "fan_out",
            Self::FanIn => "fan_in",
            Self::PeerFanOut => "peer_fan_out",
        }
    }
}

struct ComparisonRun<'a> {
    args: &'a ComparisonsArgs,
    sizes: &'a [u64],
    impl_names: &'a [&'a str],
    binaries: &'a HashMap<String, PathBuf>,
    duration: f64,
    rounds: u32,
    pacer: &'a Pacer,
    base_port: u16,
    run_id: &'a str,
    jsonl_path: &'a Path,
}

impl ComparisonRun<'_> {
    fn row(&self, name: &str, kind: &str, transport: TransportKind, size: u64) -> ComparisonRow {
        ComparisonRow {
            run_id: self.run_id.to_owned(),
            impl_name: name.to_owned(),
            kind: kind.to_owned(),
            transport: transport.as_str().to_owned(),
            msg_size: size,
            runtime_workers: find_impl(name)
                .is_some_and(ImplDef::uses_mt_runtime)
                .then(|| {
                    std::env::var("TOKIO_WORKER_THREADS")
                        .ok()
                        .and_then(|value| value.parse().ok())
                        .filter(|workers| *workers > 0)
                        .unwrap_or_else(|| {
                            std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
                        })
                }),
            ..ComparisonRow::default()
        }
    }

    /// Cell of `name` at `size`. Both sides run the same peer binary.
    fn cell(&self, name: &str, transport: TransportKind, size: u64) -> Cell<'_> {
        let binary = self.binaries[name].as_path();
        Cell {
            binary,
            peer_binary: binary,
            def: find_impl(name).unwrap(),
            transport,
            size,
            base_port: self.base_port,
        }
    }

    /// PEER fan-out cell. libzmq PEER is a draft API, so libzmq runs the
    /// draft-linked peer.
    fn peer_fanout_cell(&self, name: &str, transport: TransportKind, size: u64) -> Cell<'_> {
        let mut cell = self.cell(name, transport, size);
        if cell.def.binary_from.unwrap_or(name) == "libzmq" {
            let binary = self.binaries[LIBZMQ_DRAFT_PEER].as_path();
            cell.binary = binary;
            cell.peer_binary = binary;
        }

        cell
    }

    /// Whether `name` can run PEER fan-out with the peers that were built.
    fn runs_peer_fanout(&self, name: &str) -> bool {
        let def = find_impl(name).unwrap();
        if !supports_peer_fanout(def) {
            return false;
        }

        let runs = def.binary_from.unwrap_or(name) != "libzmq"
            || self.binaries.contains_key(LIBZMQ_DRAFT_PEER);
        if !runs {
            eprintln!("skipping {name} PEER fan-out: set OMQ_LIBZMQ_DRAFT_DIR to a draft libzmq");
        }

        runs
    }

    fn record_cell(
        &self,
        cell: &Cell<'_>,
        kind: CellKind,
        peers: Option<u64>,
        paced: &Paced<CellResult>,
    ) {
        let result = &paced.result;
        let mut row = self.row(cell.def.name, kind.as_str(), cell.transport, cell.size);
        row.peers = peers;
        row.cpu_speed = paced.cpu_speed;
        row.blocking_inproc.clone_from(&result.blocking_inproc);
        row.msgs_s = Some(result.msgs_s);
        row.mbps = Some(result.mbps);
        row.elapsed = Some(result.elapsed);

        row.cpu_time = match kind {
            CellKind::Throughput | CellKind::PubSub => match (result.push_cpu, result.pull_cpu) {
                (Some(push), Some(pull)) => Some(push + pull),
                (Some(push), None) => Some(push),
                _ => None,
            },
            CellKind::FanOut | CellKind::PeerFanOut => result.push_cpu,
            CellKind::FanIn => match (result.push_cpu, result.pull_cpu) {
                (Some(push), Some(pull)) => Some(push + pull),
                _ => result.pull_cpu,
            },
        };

        match kind {
            CellKind::Throughput | CellKind::FanOut | CellKind::FanIn | CellKind::PeerFanOut => {
                row.push_cpu_time = result.push_cpu;
                row.pull_cpu_time = result.pull_cpu;
            }
            CellKind::PubSub => {
                row.pub_cpu_time = result.push_cpu;
                row.pull_cpu_time = result.pull_cpu;
                row.receiver_io_threads = self.args.pubsub.pubsub_receiver_io_threads;
                row.receiver_workers = self.args.pubsub.pubsub_receiver_workers;
                row.receiver_cpus
                    .clone_from(&self.args.pubsub.pubsub_receiver_cpus);
            }
        }

        row.set_spread(result.spread);
        row.zero_transport = (result.msgs_s == 0.0).then_some(true);
        jsonl::append_jsonl(self.jsonl_path, &row);
    }

    fn record_latency(
        &self,
        cell: &Cell<'_>,
        workload: &LatencyWorkload<'_>,
        paced: &Paced<LatencyResult>,
    ) {
        let result = &paced.result;
        let name = cell.def.name;
        let mut row = self.row(name, "latency", cell.transport, cell.size);

        row.cpu_speed = paced.cpu_speed;
        row.elapsed = result.elapsed;
        row.cpu_time = result.cpu_time;
        row.req_cpu_time = result.req_cpu;

        row.p50_us = Some(result.p50_us);
        row.p99_us = Some(result.p99_us);
        row.p999_us = Some(result.p999_us);
        row.max_us = Some(result.max_us);
        row.iterations = Some(result.iterations);

        row.latency_pair = Some(workload.pair.to_owned());
        row.workload_profile = Some(workload.profile.to_owned());

        if name.starts_with("omq-") {
            row.recv_spin_us = Some(
                latency_env(cell.def, workload.pair, workload.profile)
                    .iter()
                    .find(|&&(key, _)| key == "OMQ_BENCH_RECV_SPIN_US")
                    .unwrap()
                    .1
                    .parse()
                    .unwrap(),
            );
        }

        jsonl::append_jsonl(self.jsonl_path, &row);
    }

    fn multi_peer(&self, name: &str) -> bool {
        find_impl(name).unwrap().class != Some(ImplClass::Curve)
            || self.args.impls.iter().any(|imp| imp == name)
    }

    fn chart_sizes(&self) -> Vec<u64> {
        self.sizes
            .iter()
            .copied()
            .filter(|size| COMPARISON_CHART_SIZES.contains(size))
            .collect()
    }

    fn run_transport(&self, transport: TransportKind) {
        let active: Vec<&str> = self
            .impl_names
            .iter()
            .copied()
            .filter(|name| find_impl(name).unwrap().transports.contains(&transport))
            .collect();

        if active.is_empty() {
            return;
        }

        if !self.args.no_throughput {
            self.run_throughput(transport, &active);
        }

        if !self.args.no_latency {
            self.run_latency(transport, &active);
        }

        if !self.args.pubsub.no_pubsub && transport != TransportKind::Inproc {
            let pubsub_impls: Vec<&str> = active
                .iter()
                .copied()
                .filter(|name| find_impl(name).unwrap().supports_pubsub && self.multi_peer(name))
                .collect();
            self.run_pubsub(
                transport,
                &pubsub_impls,
                &self.args.pubsub.pubsub_peers,
                false,
            );
        }

        if matches!(transport, TransportKind::Tcp | TransportKind::Quic) {
            if self.args.fanio.fanout {
                self.run_fanio(transport, &active, CellKind::FanOut);
            }

            if self.args.fanio.fanin {
                self.run_fanio(transport, &active, CellKind::FanIn);
            }

            if self.args.fanio.peer_fanout {
                self.run_fanio(transport, &active, CellKind::PeerFanOut);
            }
        }
    }

    fn run_throughput(&self, transport: TransportKind, active: &[&str]) {
        let impls: Vec<&str> = active
            .iter()
            .copied()
            .filter(|name| supports_pushpull(find_impl(name).unwrap()))
            .collect();

        if impls.is_empty() {
            return;
        }

        eprintln!("\n=== Throughput / {} ===", transport.as_str());
        print_throughput_header(&impls);

        self.table(self.sizes, &impls, 14).run(
            |name, size| {
                let cell = self.cell(name, transport, size);
                self.measure(&cell, || run_throughput_cell(&cell, self.duration))
            },
            |name, size, rounds| {
                let cell = self.cell(name, transport, size);
                let kept = median_by(rounds, |paced| paced.result.msgs_s);
                self.record_cell(&cell, CellKind::Throughput, None, &kept);

                fmt_full(&kept.result, size)
            },
        );
    }

    fn run_latency(&self, transport: TransportKind, active: &[&str]) {
        let sizes = latency_sizes_from(self.sizes);
        for pair in &self.args.latency_pairs {
            for profile in &self.args.latency_profiles {
                let impls: Vec<&str> = active
                    .iter()
                    .copied()
                    .filter(|name| {
                        let def = find_impl(name).unwrap();
                        supports_latency_pair(def, pair, profile)
                            && (transport != TransportKind::Inproc
                                || !def.inproc_lat_subcmd.is_empty())
                    })
                    .collect();

                if impls.is_empty() {
                    continue;
                }

                eprintln!(
                    "\n=== Latency / {pair} / {profile} / {} (p99 us) ===",
                    transport.as_str()
                );
                print_latency_header(&impls);
                let workload = LatencyWorkload::new(pair, profile, &self.args.latency);

                self.table(&sizes, &impls, 14).run(
                    |name, size| {
                        let cell = self.cell(name, transport, size);
                        self.measure_latency(&cell, &workload)
                    },
                    |name, size, rounds| {
                        let cell = self.cell(name, transport, size);
                        let kept = median_by(rounds, |paced| paced.result.p99_us);
                        self.record_latency(&cell, &workload, &kept);

                        format!("{:.1}", kept.result.p99_us)
                    },
                );
            }
        }
    }

    fn table<'t>(&self, sizes: &'t [u64], impls: &'t [&'t str], width: usize) -> Table<'t> {
        Table {
            sizes,
            impls,
            width,
            rounds: self.rounds,
        }
    }

    /// One paced round of one cell.
    fn measure<R>(&self, cell: &Cell<'_>, run: impl FnOnce() -> R) -> Paced<R> {
        let label = format!("{} {} B", cell.def.name, cell.size);
        self.pacer.measure(&label, run)
    }

    /// One latency round. Prints its percentiles when there are more.
    fn measure_latency(
        &self,
        cell: &Cell<'_>,
        workload: &LatencyWorkload<'_>,
    ) -> Paced<LatencyResult> {
        let paced = self.measure(cell, || {
            run_latency_cell(cell, workload).unwrap_or_else(|| {
                panic!(
                    "latency measurement failed: {} {} {} {} {} B",
                    cell.def.name,
                    workload.pair,
                    workload.profile,
                    cell.transport.as_str(),
                    cell.size
                )
            })
        });

        if self.rounds > 1 {
            let result = &paced.result;
            eprintln!(
                "  {} {} B: p50/p99/p99.9 {:.3}/{:.3}/{:.3} us",
                cell.def.name, cell.size, result.p50_us, result.p99_us, result.p999_us
            );
        }

        paced
    }

    fn run_pubsub(
        &self,
        transport: TransportKind,
        impls: &[&str],
        peer_counts: &[u64],
        curve: bool,
    ) {
        let sizes = self.chart_sizes();
        for &peers in peer_counts {
            let label = if curve { "CURVE PubSub" } else { "PubSub" };
            eprintln!("\n=== {label} {peers}p / {} ===", transport.as_str());
            print_throughput_header(impls);

            let width = if curve { 14 } else { 8 };
            self.table(&sizes, impls, width).run(
                |name, size| {
                    let cell = self.cell(name, transport, size);
                    self.measure(&cell, || {
                        run_pubsub_cell(&cell, peers, self.duration, &self.args.pubsub)
                    })
                },
                |name, size, rounds| {
                    let cell = self.cell(name, transport, size);
                    let kept = median_by(rounds, |paced| paced.result.msgs_s);
                    self.record_cell(&cell, CellKind::PubSub, Some(peers), &kept);

                    if curve {
                        fmt_full(&kept.result, size)
                    } else {
                        fmt_compact(&kept.result, size)
                    }
                },
            );
        }
    }

    fn run_curve_pubsub(&self) {
        let impls: Vec<&str> = self
            .impl_names
            .iter()
            .copied()
            .filter(|name| {
                let def = find_impl(name).unwrap();
                def.class == Some(ImplClass::Curve) && def.transports.contains(&TransportKind::Tcp)
            })
            .collect();

        if !impls.is_empty() {
            self.run_pubsub(
                TransportKind::Tcp,
                &impls,
                &[self.args.curve.curve_peers],
                true,
            );
        }
    }

    fn run_fanio(&self, transport: TransportKind, active: &[&str], kind: CellKind) {
        let impls: Vec<&str> = active
            .iter()
            .copied()
            .filter(|name| {
                let supported = match kind {
                    CellKind::PeerFanOut => self.runs_peer_fanout(name),
                    _ => supports_fanio(find_impl(name).unwrap()),
                };

                supported && self.multi_peer(name)
            })
            .collect();
        let sizes = self.chart_sizes();

        let (label, peer_counts) = match kind {
            CellKind::FanOut => ("FanOut", &self.args.fanio.fanout_peers),
            CellKind::FanIn => ("FanIn", &self.args.fanio.fanin_peers),
            CellKind::PeerFanOut => ("PeerFanOut", &self.args.fanio.peer_fanout_peers),
            _ => unreachable!(),
        };

        for &peers in peer_counts {
            eprintln!("\n=== {label} {peers}p / {} ===", transport.as_str());
            print_throughput_header(&impls);

            self.table(&sizes, &impls, 8).run(
                |name, size| {
                    let cell = self.fanio_cell(name, kind, transport, size);
                    self.measure(&cell, || match kind {
                        CellKind::FanOut => run_fanout_cell(&cell, peers, self.duration),
                        CellKind::FanIn => run_fanin_cell(&cell, peers, self.duration),
                        CellKind::PeerFanOut => run_peer_fanout_cell(&cell, peers, self.duration),
                        _ => unreachable!(),
                    })
                },
                |name, size, rounds| {
                    let cell = self.fanio_cell(name, kind, transport, size);
                    let kept = median_by(rounds, |paced| paced.result.msgs_s);
                    self.record_cell(&cell, kind, Some(peers), &kept);

                    fmt_compact(&kept.result, size)
                },
            );
        }
    }

    fn fanio_cell(
        &self,
        name: &str,
        kind: CellKind,
        transport: TransportKind,
        size: u64,
    ) -> Cell<'_> {
        match kind {
            CellKind::PeerFanOut => self.peer_fanout_cell(name, transport, size),
            _ => self.cell(name, transport, size),
        }
    }
}

pub(crate) fn run(args: &ComparisonsArgs) {
    assert!(
        args.pubsub.pubsub_receiver_cpus.is_none()
            || std::env::var_os("OMQ_BENCH_TASKSET").is_some(),
        "--pubsub-receiver-cpus requires OMQ_BENCH_TASKSET"
    );

    process::install_reaper();
    process::cleanup_ipc_sockets();

    let (duration, rounds) = duration_and_rounds(args);
    let sizes = selected_sizes(args);
    let impl_names = selected_impl_names(args);
    exit_on_unknown_impls(&impl_names);
    let transports = selected_transports(args);

    if transports.contains(&TransportKind::Quic) {
        crate::tls::install_bench_credentials();
    }

    eprintln!("Building peers...");
    let features = peer_features(args, &impl_names, &transports);
    let binaries = build_peers(&impl_names, &features);

    let base_port = args.base_port.unwrap_or_else(random_base_port);
    let run_id = make_run_id(args.id.as_deref());
    let jsonl_path = jsonl::cache_dir().join("comparisons.jsonl");

    let pacer = Pacer::new(args.cooldown);

    let run = ComparisonRun {
        args,
        sizes: &sizes,
        impl_names: &impl_names,
        binaries: &binaries,
        duration,
        rounds,
        pacer: &pacer,
        base_port,
        run_id: &run_id,
        jsonl_path: &jsonl_path,
    };

    for &transport in &transports {
        run.run_transport(transport);
    }

    if args.curve.enabled {
        run.run_curve_pubsub();
    }

    eprintln!("\nResults appended to {}", jsonl_path.display());
    if let Some(warning) = pacer.summary() {
        eprintln!("{warning}");
    }
}

#[cfg(test)]
mod tests;
