//! Local performance gate: builds the benchmark targets, measures selected
//! cells, and checks them against `.perf_hw` thresholds or smoke defaults.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[path = "perf_gate/bench.rs"]
mod bench;
#[path = "perf_gate/cells.rs"]
mod cells;
#[path = "perf_gate/options.rs"]
mod options;
#[path = "perf_gate/quiet.rs"]
mod quiet;
#[cfg(test)]
#[path = "perf_gate/tests.rs"]
mod tests;
#[path = "perf_gate/thresholds.rs"]
mod thresholds;

use bench::{Request, Sampling};
use cells::{Bench, Cell, Run};
use options::{Options, USAGE};
use thresholds::{Source, Thresholds, Verdict};

fn main() -> ExitCode {
    match gate() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("perf gate: {error}");
            ExitCode::from(2)
        }
    }
}

/// Runs the gate and returns whether every checked cell passed.
fn gate() -> Result<bool, String> {
    let options = Options::parse(std::env::args().skip(1))?;
    if options.help {
        println!("{USAGE}");
        return Ok(true);
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
    let thresholds = Thresholds::read(&repo.join(".perf_hw"))?;
    let smoke = thresholds.source == Source::Smoke;
    let cells = cells::select(cells::cells(smoke), options.case.as_deref());
    if cells.is_empty() {
        return Err(format!(
            "no cell matches {:?}",
            options.case.unwrap_or_default()
        ));
    }
    if options.list {
        cells.iter().for_each(|cell| println!("{}", cell.name));
        return Ok(true);
    }
    // A cell without a threshold would pass unchecked, so a new cell would
    // go unnoticed until someone measured it.
    let missing = thresholds.missing(&cells);
    if !options.measure_only && !missing.is_empty() {
        return Err(format!(
            ".perf_hw has no threshold for {}; add them or pass --measure-only",
            missing.join(", ")
        ));
    }

    let sampling = if smoke {
        Sampling::SMOKE
    } else {
        Sampling::FULL
    };
    print_header(&options, &thresholds, sampling);
    let executables = bench::build(repo)?;
    quiet::wait(repo)?;
    let mut gate = Gate {
        executables,
        sampling,
        scratch: Scratch::new()?,
        runs: 0,
        repeat: options.repeat,
    };
    let mut passed = true;
    for (run, group) in cells::by_run(&cells) {
        passed &= gate.check(run, &group, &thresholds, options.measure_only)?;
    }
    println!("perf gate: {}", if passed { "passed" } else { "FAILED" });
    Ok(passed)
}

fn print_header(options: &Options, thresholds: &Thresholds, sampling: Sampling) {
    match (options.measure_only, thresholds.source) {
        (true, _) => println!("measurement only: thresholds are not checked"),
        (false, Source::Hardware) => println!("thresholds: .perf_hw"),
        (false, Source::Smoke) => println!(".perf_hw absent: using smoke thresholds"),
    }
    println!(
        "build: fanring/async, RUSTFLAGS={}",
        bench::rustflags().unwrap_or("(unset)")
    );
    println!(
        "sampling: {} x {}s after {}s warmup, {} wake rounds, repeat {}",
        sampling.samples, sampling.secs, sampling.warmup_secs, sampling.wake_rounds, options.repeat
    );
}

/// Benchmark executables and settings shared by every run.
#[derive(Debug)]
struct Gate {
    executables: HashMap<Bench, PathBuf>,
    sampling: Sampling,
    scratch: Scratch,
    runs: usize,
    repeat: usize,
}

impl Gate {
    /// Measures and checks the cells of one run. A failing cell is measured
    /// once more and keeps its better value.
    fn check(
        &mut self,
        run: Run,
        cells: &[&Cell],
        thresholds: &Thresholds,
        measure_only: bool,
    ) -> Result<bool, String> {
        let limits: Vec<Option<f64>> = cells
            .iter()
            .map(|cell| thresholds.get(&cell.name).filter(|_| !measure_only))
            .collect();
        let mut values = self.measure(run, cells)?;
        let failing: Vec<usize> = (0..cells.len())
            .filter(|&i| {
                let verdict = thresholds::verdict(cells[i], values[i], limits[i]);
                matches!(verdict, Verdict::Fail(_))
            })
            .collect();
        if !failing.is_empty() {
            let retry: Vec<&Cell> = failing.iter().map(|&i| cells[i]).collect();
            for &i in &failing {
                let (cell, value) = (cells[i], values[i]);
                println!(
                    "  {} failed at {} {}, measuring once more",
                    cell.name,
                    number(cell, value),
                    cell.unit()
                );
            }
            for (&i, value) in failing.iter().zip(self.measure(run, &retry)?) {
                values[i] = thresholds::best(cells[i], values[i], value);
            }
        }
        let mut passed = true;
        for ((cell, value), limit) in cells.iter().zip(values).zip(limits) {
            passed &= report(cell, value, thresholds::verdict(cell, value, limit));
        }
        Ok(passed)
    }

    /// The median value of each cell over `repeat` runs of its benchmark.
    fn measure(&mut self, run: Run, cells: &[&Cell]) -> Result<Vec<f64>, String> {
        let mut implementations = Vec::new();
        for cell in cells {
            if !implementations.contains(&cell.implementation) {
                implementations.push(cell.implementation);
            }
        }
        let request = Request {
            run,
            implementations: &implementations,
            sampling: self.sampling,
        };
        let executable = self.executables[&run.bench].clone();
        let mut samples = vec![Vec::with_capacity(self.repeat); cells.len()];
        for _ in 0..self.repeat {
            self.runs += 1;
            let dir = self.scratch.0.join(self.runs.to_string());
            let rows = bench::run(&executable, &request, &dir)?;
            for (cell, samples) in cells.iter().zip(&mut samples) {
                let value = bench::value(cell, &rows)
                    .ok_or_else(|| format!("{}: no result rows", cell.name))?;
                samples.push(value);
            }
        }
        if self.repeat > 1 {
            for (cell, samples) in cells.iter().zip(&samples) {
                let shown: Vec<String> = samples.iter().map(|&v| number(cell, v)).collect();
                println!("  {}: {}", cell.name, shown.join(" "));
            }
        }
        Ok(samples
            .into_iter()
            .map(|samples| bench::median(samples).expect("repeat is positive"))
            .collect())
    }
}

/// Prints one cell and returns whether it passed.
fn report(cell: &Cell, value: f64, verdict: Verdict) -> bool {
    let measured = format!(
        "{:<44} {:>12} {:<7}",
        cell.name,
        number(cell, value),
        cell.unit()
    );
    let bound = if cell.higher_is_better() {
        "min"
    } else {
        "max"
    };
    let (check, passed) = match verdict {
        Verdict::Pass(limit) => (format!("{bound} {:>12}  ok", number(cell, limit)), true),
        Verdict::Fail(limit) => (format!("{bound} {:>12}  FAIL", number(cell, limit)), false),
        Verdict::Unchecked => (String::new(), true),
    };
    println!("{}", format!("{measured}  {check}").trim_end());
    passed
}

/// Throughput as whole items per second, latency with two decimals.
fn number(cell: &Cell, value: f64) -> String {
    if cell.higher_is_better() {
        format!("{value:.0}")
    } else {
        format!("{value:.2}")
    }
}

/// Result root for the benchmark processes, removed on drop.
#[derive(Debug)]
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Result<Self, String> {
        let path = std::env::temp_dir().join(format!("fanring-perf-gate-{}", std::process::id()));
        std::fs::create_dir_all(&path)
            .map_err(|error| format!("cannot create {}: {error}", path.display()))?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
