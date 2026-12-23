//! Progress tables printed to stderr while comparisons run.

use super::cells::CellResult;
use crate::chart::fmt_size;

pub(super) fn print_throughput_header(impls: &[&str]) {
    eprint!("{:>8}", "");
    for &name in impls {
        eprint!("  {name:>14}");
    }

    eprintln!();
}

pub(super) fn print_latency_header(impls: &[&str]) {
    eprint!("{:>8}", "");
    for &name in impls {
        eprint!("  {name:>14}");
    }

    eprintln!("  (p99 us)");
}

/// Rows, columns, and rounds of one table with `width`-wide cells.
pub(super) struct Table<'a> {
    pub(super) sizes: &'a [u64],
    pub(super) impls: &'a [&'a str],
    pub(super) width: usize,
    pub(super) rounds: u32,
}

impl Table<'_> {
    /// Measures every implementation at every size and prints one row per
    /// size. `finish` records the rounds of one cell and returns its text.
    ///
    /// Each round visits every implementation before the next one starts, so
    /// slow drift affects all of them alike.
    pub(super) fn run<R>(
        &self,
        mut measure: impl FnMut(&str, u64) -> R,
        mut finish: impl FnMut(&str, u64, Vec<R>) -> String,
    ) {
        for &size in self.sizes {
            let mut results: Vec<Vec<R>> = self.impls.iter().map(|_| Vec::new()).collect();
            for round in 0..self.rounds as usize {
                for index in round_order(round, self.impls.len()) {
                    results[index].push(measure(self.impls[index], size));
                }
            }

            let cells: Vec<String> = self
                .impls
                .iter()
                .zip(results)
                .map(|(name, results)| finish(name, size, results))
                .collect();
            print_table_row(&fmt_size(size), &cells, self.width);
        }
    }
}

/// Column order of one round. Each round starts one column later.
fn round_order(round: usize, columns: usize) -> impl Iterator<Item = usize> {
    (0..columns).map(move |offset| (round + offset) % columns)
}

/// The result with the median `key`, the lower one of an even count.
pub(super) fn median_by<R>(mut results: Vec<R>, key: impl Fn(&R) -> f64) -> R {
    results.sort_by(|a, b| key(a).total_cmp(&key(b)));
    let middle = results.len().saturating_sub(1) / 2;

    results
        .into_iter()
        .nth(middle)
        .expect("at least one measurement round")
}

fn print_table_row(label: &str, cells: &[String], width: usize) {
    use std::fmt::Write as _;

    let mut line = format!("{label:>8}");
    for cell in cells {
        write!(&mut line, "  {cell:>width$}").expect("write to string");
    }

    eprintln!("{line}");
}

/// Bandwidth from 1 KiB, message rate below.
pub(super) fn fmt_full(result: &CellResult, size: u64) -> String {
    if size >= 1024 {
        fmt_gbps(result.mbps)
    } else {
        fmt_rate(result.msgs_s)
    }
}

/// GB/s from 1 KiB, thousand messages per second below.
pub(super) fn fmt_compact(result: &CellResult, size: u64) -> String {
    if size >= 1024 {
        format!("{:.1}", result.mbps / 1000.0)
    } else {
        format!("{:.0}", result.msgs_s / 1000.0)
    }
}

fn fmt_rate(val: f64) -> String {
    if val >= 1_000_000.0 {
        format!("{:.2}M msg/s", val / 1_000_000.0)
    } else if val >= 1000.0 {
        format!("{:.0}K msg/s", val / 1000.0)
    } else {
        format!("{val:.0} msg/s")
    }
}

fn fmt_gbps(val: f64) -> String {
    if val >= 1000.0 {
        format!("{:.2} GB/s", val / 1000.0)
    } else {
        format!("{val:.0} MB/s")
    }
}

#[cfg(test)]
mod tests;
