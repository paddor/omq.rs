//! Thresholds from `.perf_hw` or the smoke defaults, and the check of one
//! value against them.

use std::collections::HashMap;
use std::path::Path;

use crate::cells::{self, Cell};

/// Smoke minimum for throughput cells, in items per second.
const SMOKE_ITEMS_PER_SEC: f64 = 1_000_000.0;
/// Smoke maximum for wake latency cells, in microseconds.
const SMOKE_WAKE_US: f64 = 1_000.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    Hardware,
    Smoke,
}

#[derive(Debug)]
pub(crate) struct Thresholds {
    pub(crate) source: Source,
    values: HashMap<String, f64>,
}

impl Thresholds {
    /// Reads `path`, or falls back to the smoke thresholds when it is absent.
    pub(crate) fn read(path: &Path) -> Result<Self, String> {
        match std::fs::read_to_string(path) {
            Ok(contents) => Ok(Self::hardware(&contents)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::smoke()),
            Err(error) => Err(format!("cannot read {}: {error}", path.display())),
        }
    }

    /// Thresholds from the contents of a `.perf_hw` file.
    pub(crate) fn hardware(contents: &str) -> Self {
        Self {
            source: Source::Hardware,
            values: parse(contents),
        }
    }

    pub(crate) fn smoke() -> Self {
        let values = cells::cells(true)
            .into_iter()
            .map(|cell| {
                let limit = if cell.higher_is_better() {
                    SMOKE_ITEMS_PER_SEC
                } else {
                    SMOKE_WAKE_US
                };
                (cell.name, limit)
            })
            .collect();
        Self {
            source: Source::Smoke,
            values,
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<f64> {
        self.values.get(name).copied()
    }

    /// Names of `cells` without a threshold, in order.
    pub(crate) fn missing<'a>(&self, cells: &'a [Cell]) -> Vec<&'a str> {
        cells
            .iter()
            .map(|cell| cell.name.as_str())
            .filter(|name| !self.values.contains_key(*name))
            .collect()
    }
}

/// Parses `[section]` headers and `key=value` lines into `section.key`
/// names. Blank lines, `#` comments and unparsable values are skipped.
pub(crate) fn parse(contents: &str) -> HashMap<String, f64> {
    let mut section = "";
    let mut values = HashMap::new();
    for line in contents.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            section = name.trim();
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if let Ok(value) = value.trim().parse() {
            values.insert(format!("{section}.{}", key.trim()), value);
        }
    }
    values
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Verdict {
    Pass(f64),
    Fail(f64),
    Unchecked,
}

pub(crate) fn verdict(cell: &Cell, value: f64, limit: Option<f64>) -> Verdict {
    let Some(limit) = limit else {
        return Verdict::Unchecked;
    };
    let passed = if cell.higher_is_better() {
        value >= limit
    } else {
        value <= limit
    };
    if passed {
        Verdict::Pass(limit)
    } else {
        Verdict::Fail(limit)
    }
}

/// The better of two measurements of `cell`.
pub(crate) fn best(cell: &Cell, a: f64, b: f64) -> f64 {
    if cell.higher_is_better() {
        a.max(b)
    } else {
        a.min(b)
    }
}
