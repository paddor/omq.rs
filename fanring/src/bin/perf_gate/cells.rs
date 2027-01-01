//! The benchmark cells the gate measures, and their threshold names.

/// Benchmark target that measures a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Bench {
    Mpsc,
    Mpmc,
    Wake,
    Spsc,
}

impl Bench {
    pub(crate) const ALL: [Self; 4] = [Self::Mpsc, Self::Mpmc, Self::Wake, Self::Spsc];

    /// Cargo bench target name.
    pub(crate) const fn target(self) -> &'static str {
        match self {
            Self::Mpsc => "fanring_comparison",
            Self::Mpmc => "fanring_mpmc",
            Self::Wake => "fanring_wake_latency",
            Self::Spsc => "yring_comparison",
        }
    }
}

/// Send mode of a throughput run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Try,
    Blocking,
    /// `send_async` and `recv_async`, MPSC only.
    Async,
}

impl Mode {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Try => "try",
            Self::Blocking => "blocking",
            Self::Async => "async",
        }
    }
}

/// One benchmark process, shared by the cells it measures. Wake runs read
/// only the bench, SPSC runs the bench and payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub(crate) bench: Bench,
    pub(crate) mode: Mode,
    pub(crate) payload: &'static str,
    pub(crate) producers: usize,
    pub(crate) consumers: usize,
}

/// The value a cell reads from its run's result rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Metric {
    /// Median items per second over the run's samples.
    Throughput,
    /// Median wake latency of one operation, in microseconds.
    WakeP50(&'static str),
}

/// One gated measurement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cell {
    pub(crate) name: String,
    pub(crate) run: Run,
    /// Implementation label in the benchmark's rows.
    pub(crate) implementation: &'static str,
    pub(crate) metric: Metric,
}

impl Cell {
    /// Throughput thresholds are minimums, latency thresholds maximums.
    pub(crate) const fn higher_is_better(&self) -> bool {
        matches!(self.metric, Metric::Throughput)
    }

    pub(crate) const fn unit(&self) -> &'static str {
        if self.higher_is_better() {
            "items/s"
        } else {
            "us"
        }
    }
}

const fn mpsc(mode: Mode, payload: &'static str, producers: usize) -> Run {
    Run {
        bench: Bench::Mpsc,
        mode,
        payload,
        producers,
        consumers: 1,
    }
}

const fn mpmc(mode: Mode, payload: &'static str, producers: usize, consumers: usize) -> Run {
    Run {
        bench: Bench::Mpmc,
        mode,
        payload,
        producers,
        consumers,
    }
}

const fn spsc(payload: &'static str) -> Run {
    Run {
        bench: Bench::Spsc,
        mode: Mode::Try,
        payload,
        producers: 1,
        consumers: 1,
    }
}

/// yring payloads: threshold name and the benchmark's name.
const SPSC_PAYLOADS: [(&str, &str); 4] = [
    ("u64", "u64"),
    ("bytes32", "[u8; 32]"),
    ("bytes64", "[u8; 64]"),
    ("bytes128", "[u8; 128]"),
];

/// yring flush modes: threshold name and the benchmark's channel name.
const SPSC_CHANNELS: [(&str, &str); 2] = [
    ("batch1", "yring (batch=1)"),
    ("batch64", "yring (batch=64)"),
];

impl Run {
    /// Payload name in the benchmark's environment and rows.
    pub(crate) fn bench_payload(self) -> &'static str {
        SPSC_PAYLOADS
            .iter()
            .find(|(name, _)| self.bench == Bench::Spsc && *name == self.payload)
            .map_or(self.payload, |&(_, bench)| bench)
    }
}

const WAKE: Run = Run {
    bench: Bench::Wake,
    mode: Mode::Blocking,
    payload: "u64",
    producers: 1,
    consumers: 1,
};

/// Full gate. One-producer cells are left out: they swing by up to 30%
/// between runs of the same binary.
const THROUGHPUT: [Run; 12] = [
    mpsc(Mode::Try, "u64", 4),
    mpsc(Mode::Try, "u64", 8),
    mpsc(Mode::Try, "bytes64", 4),
    mpsc(Mode::Try, "bytes256", 4),
    mpsc(Mode::Blocking, "u64", 2),
    mpsc(Mode::Blocking, "u64", 4),
    mpsc(Mode::Blocking, "bytes64", 4),
    mpsc(Mode::Blocking, "bytes256", 4),
    mpsc(Mode::Async, "u64", 2),
    mpsc(Mode::Async, "u64", 4),
    mpmc(Mode::Try, "u64", 4, 2),
    mpmc(Mode::Blocking, "u64", 4, 2),
];

/// Smoke gate, run without `.perf_hw`.
const SMOKE_THROUGHPUT: [Run; 3] = [
    mpsc(Mode::Try, "u64", 4),
    mpsc(Mode::Blocking, "u64", 4),
    mpsc(Mode::Async, "u64", 4),
];

/// Threshold name and bench labels (MPSC, MPMC) of each teardown policy.
const POLICIES: [(&str, &str, &str); 2] = [
    ("deferred", "fanring", "fanring-mpmc"),
    (
        "coordinated",
        "fanring-coordinated",
        "fanring-coordinated-mpmc",
    ),
];

/// Every cell of the full or the smoke gate, grouped by run.
pub(crate) fn cells(smoke: bool) -> Vec<Cell> {
    let runs: &[Run] = if smoke {
        &SMOKE_THROUGHPUT
    } else {
        &THROUGHPUT
    };
    let mut cells: Vec<Cell> = runs
        .iter()
        .flat_map(|run| POLICIES.map(|policy| throughput_cell(*run, policy)))
        .collect();
    cells.extend(wake_cells(smoke));
    cells.extend(spsc_cells(smoke));
    cells
}

/// yring SPSC throughput, one run per payload with both flush modes.
fn spsc_cells(smoke: bool) -> impl Iterator<Item = Cell> {
    let payloads = if smoke {
        &SPSC_PAYLOADS[..1]
    } else {
        &SPSC_PAYLOADS[..]
    };
    payloads.iter().flat_map(|&(payload, _)| {
        SPSC_CHANNELS.map(|(flush, implementation)| Cell {
            name: format!("yring.{payload}_{flush}_items_s"),
            run: spsc(payload),
            implementation,
            metric: Metric::Throughput,
        })
    })
}

fn throughput_cell(run: Run, (policy, mpsc, mpmc): (&str, &'static str, &'static str)) -> Cell {
    let (family, shape, implementation) = match run.bench {
        Bench::Mpmc => (
            "mpmc",
            format!("{}p{}c", run.producers, run.consumers),
            mpmc,
        ),
        Bench::Mpsc | Bench::Wake | Bench::Spsc => ("mpsc", format!("{}p", run.producers), mpsc),
    };
    Cell {
        name: format!(
            "{family}_{}.{policy}_{}_{shape}_items_s",
            run.mode.label(),
            run.payload
        ),
        run,
        implementation,
        metric: Metric::Throughput,
    }
}

fn wake_cells(smoke: bool) -> impl Iterator<Item = Cell> {
    let channels: &[(&str, &'static str)] = if smoke {
        &[("mpsc", "fanring")]
    } else {
        &[("mpsc", "fanring"), ("mpmc", "fanring-mpmc")]
    };
    channels.iter().flat_map(|&(family, implementation)| {
        [("recv", "recv_wake"), ("send", "send_wake")].map(|(side, operation)| Cell {
            name: format!("wake.{family}_{side}_p50_us"),
            run: WAKE,
            implementation,
            metric: Metric::WakeP50(operation),
        })
    })
}

/// Cells whose name starts with `case`, or all cells.
pub(crate) fn select(cells: Vec<Cell>, case: Option<&str>) -> Vec<Cell> {
    match case {
        Some(case) => cells
            .into_iter()
            .filter(|cell| cell.name.starts_with(case))
            .collect(),
        None => cells,
    }
}

/// Cells grouped by run, in first-seen order.
pub(crate) fn by_run(cells: &[Cell]) -> Vec<(Run, Vec<&Cell>)> {
    let mut groups: Vec<(Run, Vec<&Cell>)> = Vec::new();
    for cell in cells {
        match groups.iter_mut().find(|(run, _)| *run == cell.run) {
            Some((_, group)) => group.push(cell),
            None => groups.push((cell.run, vec![cell])),
        }
    }
    groups
}
