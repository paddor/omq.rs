//! Pauses between measurements and a CPU speed check after each one, for
//! machines that throttle under sustained load.

use std::cell::Cell;
use std::hint::black_box;
use std::thread;
use std::time::{Duration, Instant};

/// Speeds below this fraction of the reference count as throttled.
const MIN_SPEED: f64 = 0.95;
const PROBE_THREADS: usize = 4;
/// Idle cores take up to 150 ms to reach full clock speed.
const PROBE_RAMP: Duration = Duration::from_millis(200);
const PROBE_WINDOW: Duration = Duration::from_millis(50);
/// Iterations between clock reads, about 1 ms.
const PROBE_SLICE: u64 = 1_000_000;

/// Paces measurements. Without a cooldown it neither waits nor probes.
pub(crate) struct Pacer {
    cooldown: Option<Cooldown>,
    measured: Cell<u32>,
    throttled: Cell<u32>,
}

struct Cooldown {
    pause: Duration,
    /// Fastest probe so far. A run that starts hot corrects it once the
    /// machine cools down.
    reference: Cell<f64>,
}

/// A result with the CPU speed right after its measurement, as a fraction of
/// the cool machine's speed.
pub(crate) struct Paced<R> {
    pub(crate) result: R,
    pub(crate) cpu_speed: Option<f64>,
}

impl Pacer {
    /// Waits one cooldown, then probes the reference speed.
    pub(crate) fn new(cooldown: Option<Duration>) -> Self {
        let cooldown = cooldown.map(|pause| {
            thread::sleep(pause);
            Cooldown {
                pause,
                reference: Cell::new(probe_speed()),
            }
        });

        Self {
            cooldown,
            measured: Cell::new(0),
            throttled: Cell::new(0),
        }
    }

    pub(crate) fn measure<R>(&self, label: &str, run: impl FnOnce() -> R) -> Paced<R> {
        let Some(cooldown) = &self.cooldown else {
            return Paced {
                result: run(),
                cpu_speed: None,
            };
        };

        thread::sleep(cooldown.pause);
        let result = run();
        let speed = cooldown.relative(probe_speed());
        self.note_speed(label, speed);

        Paced {
            result,
            cpu_speed: Some(speed),
        }
    }

    fn note_speed(&self, label: &str, speed: f64) {
        self.measured.set(self.measured.get() + 1);
        if speed < MIN_SPEED {
            self.throttled.set(self.throttled.get() + 1);
            eprintln!(
                "  WARNING {label}: CPU at {:.0}% of its cool speed",
                speed * 100.0
            );
        }
    }

    /// Warning for the end of a run with throttled measurements.
    pub(crate) fn summary(&self) -> Option<String> {
        let throttled = self.throttled.get();
        (throttled > 0).then(|| {
            format!(
                "WARNING: {throttled} of {} measurements ran below full CPU speed. \
                 Raise --cooldown and rerun before charting.",
                self.measured.get()
            )
        })
    }
}

impl Cooldown {
    fn relative(&self, rate: f64) -> f64 {
        self.reference.set(self.reference.get().max(rate));
        rate / self.reference.get()
    }
}

/// Mean over the probe threads of each thread's median slice rate. Throttling
/// slows every slice. Other programs may go unnoticed: they take turns with
/// the probe instead of slowing its slices.
fn probe_speed() -> f64 {
    let threads = thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(PROBE_THREADS);

    let rates: Vec<f64> = thread::scope(|scope| {
        let probes: Vec<_> = (0..threads).map(|_| scope.spawn(median_rate)).collect();
        probes
            .into_iter()
            .map(|probe| probe.join().expect("CPU speed probe"))
            .collect()
    });

    rates.iter().sum::<f64>() / threads as f64
}

fn median_rate() -> f64 {
    let ramped = Instant::now() + PROBE_RAMP;
    while Instant::now() < ramped {
        spin_slice();
    }

    let end = Instant::now() + PROBE_WINDOW;
    let mut rates = Vec::new();
    while Instant::now() < end {
        let start = Instant::now();
        spin_slice();
        rates.push(PROBE_SLICE as f64 / start.elapsed().as_secs_f64());
    }

    rates.sort_by(f64::total_cmp);
    rates[rates.len() / 2]
}

/// A dependency chain, so its rate follows the clock speed.
fn spin_slice() {
    let mut value = black_box(0x9e37_79b9_7f4a_7c15_u64);
    for i in 0..PROBE_SLICE {
        value = value.wrapping_mul(0xff51_afd7_ed55_8ccd) ^ i;
    }

    black_box(value);
}

#[cfg(test)]
mod tests;
