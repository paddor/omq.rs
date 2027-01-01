# Development

Run all commands from this directory. Releases: [RELEASING.md](../RELEASING.md).

## Checks

```sh
cargo test -p fanring -p yring --all-features
cargo clippy -p fanring -p yring --all-targets --all-features -- -D warnings
python3 -m unittest discover -s ../yring/scripts -p 'test_*.py'
RUSTDOCFLAGS="-D warnings" cargo doc -p fanring -p yring --all-features --no-deps
RUSTFLAGS="--cfg loom" cargo test -p fanring --features async,loom --lib --test loom --test async_loom --test credit_loom --test lane_loom -- --test-threads=1
cargo +nightly miri test -p fanring --all-features -- --test-threads=1
MIRIFLAGS="-Zmiri-tree-borrows" \
  cargo +nightly miri test -p fanring --all-features -- --test-threads=1
```

`yring` lives in [`../yring`](../yring). Both crates remain independently
consumable. A versioned path dependency uses the local yring during
development and the published yring when fanring is packaged.

`.github/workflows/ci.yml` checks both crates in its `queues` jobs: tests on
Linux, macOS, Windows, and 32-bit Linux, both Loom suites, yring Miri,
packages, and WebAssembly. They run on PRs that change these crates.
`extended.yml` also runs fanring Miri in both aliasing modes and yring Miri
with multiple seeds.

```sh
RUSTFLAGS="--cfg loom" cargo test -p yring --features async,loom --test loom --release -- --test-threads=1
cargo +nightly miri test -p yring --features async
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-many-seeds=0..16" \
  cargo +nightly miri test -p yring --features async
```

The test suite covers per-sender FIFO, per-sender backpressure, disconnect and
timeout races, drop cleanup, dynamic lane registration and reuse, ready
page/group boundaries, starvation bounds, MPMC batch stealing and receiver
churn, randomized endpoint state machines, unusual value layouts, and the
64-bit ready mask. Small private wait-cell, readiness, and publication-tracker
Loom models are exhaustive. End-to-end channel models use a preemption bound
of two and at most 10,000 permutations.

Loom reduces pages and groups to two entries and the MPMC work-queue capacity
and release batch to two. Four-slot MPSC rings exercise the half-ring LWM with
a credit batch of two. Small models cross
topology and requeue boundaries. `LOOM_MAX_BRANCHES`,
`LOOM_MAX_PERMUTATIONS`, and `LOOM_MAX_PREEMPTIONS` override the end-to-end
defaults for deeper local runs.

`credit_loom` exercises the MPSC LWM protocol with both teardown policies:
blocking and async registration races, repeated half-ring releases, partial
flushes, bulk/admission boundaries, cancellation, waker replacement, timeout,
disconnect, and deferred publication. Endpoints stay alive across joins so
drop notifications cannot hide a missed capacity wake. Async wake counters
are Loom atomics. `lane_loom` covers pause/resume, targeted drainage, mixed
capacities, stale IDs, closure, and tagged receive cancellation with both
teardown policies. `loom/mpsc_deferred` covers deferred batches with both
policies: publication by flush, other sends, capacity waits and drop, and
receiver drop or lane closure racing an open batch. The dependency's
`AtomicWaker` internals are not instrumented;
these models check fanring's publication/registration protocol, assuming that
dependency's register/wake contract. They are bounded exploration, not a proof
of all schedules or arbitrary queue sizes.

`fanring` forbids direct `unsafe` code. Slot safety is delegated to
`yring`, which has its own Miri/Loom coverage. MPMC lane-token queues use
`concurrent-queue`'s Loom backend, while receiver work queues use the
compatibility mutex and are directly modeled. `ArcSwap` topology publication
is covered by normal stress tests and sanitizer runs.

## Benchmarks

```sh
cargo bench -p fanring --bench fanring_comparison
FANRING_BENCH_MODE=blocking cargo bench -p fanring --bench fanring_comparison
FANRING_BENCH_MODE=async cargo bench -p fanring --features async --bench fanring_comparison
cargo bench -p fanring --bench fanring_mpmc
FANRING_BENCH_MODE=blocking cargo bench -p fanring --bench fanring_mpmc
cargo bench -p fanring --bench fanring_wake_latency
FANRING_WAKE_SPIN_NS=50000 \
  FANRING_WAKE_SETTLE_NS=25000 \
  FANRING_WAKE_SETTLE_MODE=spin \
  cargo bench -p fanring --bench fanring_wake_latency
```

The benchmark compares `fanring` against:

- `crossbeam-channel`
- `crossfire`
- `flume`
- `kanal`
- `concurrent-queue`
- `thingbuf`

Defaults:

- warmup: 250 ms per implementation and configuration
- measurement: 5 samples of 1 second each
- producers: 1, 2, 4, 8
- MPMC consumers: 1, 2, 4, 8
- nominal capacity: 8192 items
- payloads: `u64`, `[u8; 64]`, `[u8; 256]`
- affinity: pin benchmark threads to physical cores first, then SMT siblings

Default runs let queue occupancy vary naturally (`uncontrolled`). Set
`FANRING_BENCH_PROFILE=saturated` with nonblocking mode to cycle occupancy from
full toward half capacity. Producers report actual full events. Consumers drain
half of nominal capacity, then wait until every producer has observed a full
queue again. This adds no shared atomic operation per item. Blocking mode does
not support this profile because blocking sends do not expose full events.

`FANRING_BENCH_MODE=async` runs only fanring, in the MPSC comparison. Each
thread drives `send_async` or `recv_async` to completion with
`futures_lite::future::block_on`, so it measures the futures and waker
registration without an executor. It needs the `async` feature.

Implementations rotate order between samples. Shutdown and queue draining are
included in elapsed time. Every run asserts that sent and received counts
match. Every sample is appended to
`~/.cache/fanring/<implementation>/throughput-{mpsc,mpmc}.jsonl`.

JSONL rows record `nominal_capacity`, `capacity_model`, `affinity`,
`throughput_profile`, `low_watermark`, and `high_watermark`. Fanring uses a per-ring HWM. MPMC
receiver staging is additional. Competing channels use one shared bound in
these benchmarks. The chart reader accepts legacy `total_capacity` rows but
does not combine uncontrolled and saturated throughput runs.

Comparison benches accept `FANRING_BENCH_MODE`, `FANRING_BENCH_SECS`,
`FANRING_BENCH_PRODUCERS`, `FANRING_BENCH_CAPACITY`,
`FANRING_BENCH_PAYLOADS`, `FANRING_BENCH_IMPLS`, `FANRING_BENCH_SAMPLES`,
`FANRING_BENCH_WARMUP_SECS`, `FANRING_BENCH_PROFILE`, and
`FANRING_BENCH_AFFINITY` (`auto` or `off`). MPMC also accepts
`FANRING_BENCH_CONSUMERS`. `auto` is the default and records the exact logical
CPU order in each row. Use `taskset` to restrict the available CPUs.

Wake latency accepts `FANRING_WAKE_ROUNDS`, `FANRING_WAKE_WARMUP`,
`FANRING_WAKE_SETTLE_NS`, and `FANRING_WAKE_SETTLE_MODE` (`sleep` or `spin`).
Set `FANRING_WAKE_SPIN_NS` to also measure `fanring-spin` and
`fanring-spin-mpmc` with `WaitStrategy::SpinFor`. It measures both a blocked
receiver woken by a send and a blocked sender woken by a receive on
capacity-one channels. `FANRING_BENCH_AFFINITY` also applies here: the calling
thread uses the first core and the waiting thread uses the next core, with
the same CPU order throughout the run. Restrict CPUs with `taskset` to select
a pair. Result rows record the affinity. Results are appended to
`~/.cache/fanring/<implementation>/latency-{mpsc,mpmc}.jsonl`.
Latency charts combine only runs with matching affinity; older rows with no
affinity remain readable and are compared with other older rows.

`FANRING_BENCH_CACHE_DIR` overrides the `~/.cache/fanring` result root for every
benchmark and the chart generator. Result files are append-only.

The batch receive bench compares repeated `try_recv` and `try_recv_fair`
against `recv_batch_into`, `try_recv_batch_into`, and
`try_recv_batch_into_while` (with a counting admission budget) on the MPSC channel:

```sh
cargo bench -p fanring --bench fanring_batch
```

Its `prefilled` profile lets producers fill their rings, stops them, and times
only the consumer's drain, so it reports receive cost per item. Its `stream`
profile keeps producers sending and reports end-to-end throughput. It accepts
`FANRING_BENCH_SECS`, `FANRING_BENCH_SAMPLES`, `FANRING_BENCH_WARMUP_SECS`,
`FANRING_BENCH_PRODUCERS`, `FANRING_BENCH_CAPACITY`, `FANRING_BENCH_PAYLOADS`,
`FANRING_BENCH_AFFINITY`, `FANRING_BENCH_BATCH` (batch limits, default
`64,1024`), `FANRING_BENCH_RECEIVES` (`try_recv`, `try_recv_fair`, `recv_batch_into`,
`try_recv_batch_into`, `try_recv_batch_into_while`), and
`FANRING_BENCH_PROFILE` (`prefilled`, `stream`).
Rows are appended to `~/.cache/fanring/fanring/batch-mpsc.jsonl`.

Select `try_recv_with_lane_ids` and `try_recv_fair_with_lane_ids` explicitly
through `FANRING_BENCH_RECEIVES` to compare the tagged receive view with plain
receives. These modes include constructing and passing each Copy lane ID. They
are excluded from the default mode list. Use `prefilled` to isolate consumer
cost and pin threads with `FANRING_BENCH_AFFINITY=auto`.

`stream` with one producer and small payloads is bistable. A consumer slower
than the producer stays behind it and drains large prefetch windows. A faster
one catches up and reads right behind the producer, so tail, slot, and
readiness cache lines move between cores on almost every value. A faster
receive path can therefore lower this cell, and its rate can shift between
runs of one binary. To tell this regime from a code regression, compare
per-core cross-core misses (`perf stat -C 0,1 -A` with
`mem_load_l3_hit_retired.xsnp_hitm` and `offcore_requests.demand_rfo` on
Intel), and confirm consumer cost with `prefilled`.

Short smoke run:

```sh
FANRING_BENCH_SECS=0.1 \
FANRING_BENCH_SAMPLES=1 \
FANRING_BENCH_WARMUP_SECS=0 \
cargo bench -p fanring --bench fanring_comparison
```

Focused run:

```sh
FANRING_BENCH_PAYLOADS=bytes64 \
FANRING_BENCH_PRODUCERS=8 \
FANRING_BENCH_IMPLS=fanring,crossbeam-channel \
cargo bench -p fanring --bench fanring_comparison
```

Saturated occupancy run:

```sh
FANRING_BENCH_PROFILE=saturated cargo bench -p fanring --bench fanring_comparison
```

Keep saturated rows in their own result root. The chart tool charts the shape
of the newest complete run, so mixed roots switch the default charts.

```sh
FANRING_BENCH_CACHE_DIR=target/saturated-results FANRING_BENCH_PROFILE=saturated \
  cargo bench -p fanring --bench fanring_comparison
FANRING_BENCH_CACHE_DIR=target/saturated-results FANRING_BENCH_PROFILE=saturated \
  cargo bench -p fanring --bench fanring_mpmc
cargo run --example fanring-chart -- --results-dir target/saturated-results \
  --output doc/charts/throughput-mpsc-saturated.svg
cargo run --example fanring-chart -- --mpmc --results-dir target/saturated-results \
  --output doc/charts/throughput-mpmc-saturated.svg
```

### Perf gate

The local perf gate measures fanring MPSC and MPMC throughput at 2 to 8
producers under both teardown policies, including MPSC `send_async` and
`recv_async`, fanring wake latency, and yring SPSC
throughput with per-item and batch-64 flushes. It checks each cell against
machine thresholds:

```sh
cargo run --example fanring-perf-gate
cargo run --example fanring-perf-gate -- --list
cargo run --example fanring-perf-gate -- --case mpsc_try --repeat 3 --measure-only
```

It builds the benchmark targets in `target/perf-gate`, fanring with the
`async` feature and yring with its default features, as OMQ uses them. On
x86_64 it adds `-C llvm-args=-x86-branches-within-32B-boundaries`: on
Skylake-derived CPUs the JCC erratum moves identical loops by up to 20%
between builds. Each run measures both policies or both flush modes in one
process with a scratch result root, so `~/.cache/fanring` and
`~/.cache/yring` stay untouched. A failing cell is measured once more and
keeps its better value; `--repeat N` reports the median of N measurements.
Before measuring, the gate waits up to `FANRING_PERF_WAIT_SECS` (default 30)
for cargo, rustc and test processes in this repository to exit, then
`FANRING_PERF_QUIESCE_SECS` (default 10) more.

Thresholds live in the ignored `.perf_hw` in this directory. Keys are
the names `--list` prints. `_items_s` keys are minimums and `_us` keys
maximums. The gate fails before measuring when a selected cell has no key,
so a new cell cannot pass unchecked; `--measure-only` skips this check:

```text
[mpsc_try]
deferred_u64_4p_items_s=205000000

[wake]
mpsc_recv_p50_us=10.8
```

Without `.perf_hw`, a smaller smoke gate checks MPSC (try, blocking and
async) and SPSC u64 throughput against 1M items/s and wake latency against 1 ms.

## Charts

### SPSC comparison

```sh
cargo bench -p yring --bench yring_comparison
python3 ../yring/scripts/gen_chart.py
```

The SPSC comparison runs five two-second samples per case after a 250 ms
warmup. Producer and consumer threads are pinned to distinct physical cores
when topology is available. Each sample drains accepted values and checks
sent/received counts. Implementations rotate order between samples. Raw rows
are appended to `~/.cache/yring/comparison.jsonl`; the chart selects the latest
complete compatible run and plots medians.

All consumers read each payload through `std::hint::black_box`, including
each value in `rtrb` read chunks. Receive loops check time once per 1024
iterations. Result rows record both settings; the chart rejects mixed workloads.

`YRING_BENCH_SECS`, `YRING_BENCH_SAMPLES`, `YRING_BENCH_WARMUP_SECS`,
`YRING_BENCH_CPUS` (producer,consumer CPU IDs), `YRING_BENCH_RESULTS`, and
`YRING_BENCH_SOURCE_REVISION` override defaults. `YRING_BENCH_CHANNELS` and
`YRING_BENCH_PAYLOADS` take comma-separated channel and payload names as rows
record them; the chart skips such filtered runs. Outside a Git checkout,
provide the source revision explicitly. The generator accepts `--results` and
`--output`.

### MPSC and MPMC

Generate an SVG from the latest benchmark run:

```sh
cargo run --example fanring-chart
```

Default output: `doc/charts/throughput-mpsc.svg`.

The chart tool reads every implementation's append-only result file. It merges
the latest compatible complete per-implementation runs, aggregates samples by
median, and shows relative median absolute deviation below each throughput
value. An explicit run ID selects one complete run and may select blocking data.

Generate the MPMC detail chart:

```sh
cargo run --example fanring-chart -- --mpmc
```

Generate the two-topology summary chart from the latest complete nonblocking
MPSC and MPMC runs:

```sh
cargo run --example fanring-chart -- --summary
```

Default output: `doc/charts/throughput-summary.svg`.

Generate blocking wake-latency charts from the latest complete run:

These charts include `fanring-spin`; collect that series with
`FANRING_WAKE_SPIN_NS=50000` using the wake-latency command above.

```sh
cargo run --example fanring-chart -- --latency mpsc
cargo run --example fanring-chart -- --latency mpmc
```

Default outputs: `doc/charts/latency-mpsc.svg` and
`doc/charts/latency-mpmc.svg`.

Chart subtitles automatically use the nearest `.chart_hw` in the current
directory or its ancestors. If none exists, they use `.chart_hw` in the build's
source directory. This also works when running a copied chart binary from the
repository or one of its subdirectories. The file is ignored by Git:

```text
prefix=Linux VM on a 2018 Mac Mini
postfix=6 physical cores / 12 threads, performance governor, turbo off
```

`FANRING_HW_LABEL` overrides the complete label. `FANRING_HW_PREFIX` and
`FANRING_HW_POSTFIX` override the corresponding file values.

Use a different result root:

```sh
cargo run --example fanring-chart -- \
  --results-dir /path/to/fanring-results \
  --output /path/to/throughput-mpsc.svg

cargo run --example fanring-chart -- \
  --summary \
  --results-dir /path/to/fanring-results \
  --output /path/to/throughput-summary.svg

cargo run --example fanring-chart -- \
  --latency mpsc \
  --results-dir /path/to/fanring-results \
  --run RUN_ID \
  --output /path/to/latency-mpsc.svg
```

## Teardown policy comparisons

`channel` uses Deferred. The comparison benches include a second monomorphized
fanring implementation using Coordinated, identified as `fanring-coordinated`
(MPSC) and `fanring-coordinated-mpmc` (MPMC). Both use the same harness and rotate
measurement order with the other implementations. Their result files live in
separate `fanring` and `fanring-coordinated` directories, so policies cannot be
combined as samples of the same implementation. General chart generation labels
both policies and can include both in detail and summary charts. Legacy summary
runs containing only Deferred remain supported.

The focused policy charts use `u64`, five samples per case, and all combinations
of 1, 2, 4, and 8 workers. Run each command sequentially on an idle system. Build,
format, and run Clippy before benchmarking; stop on any warning or timeout.

```sh
cargo fmt --all --check
cargo build --locked
cargo clippy -p fanring -p yring --all-targets --all-features -- -D warnings
cargo bench -p fanring --locked --no-run --bench fanring_comparison --bench fanring_mpmc

FANRING_BENCH_CACHE_DIR=target/teardown-policy-results \
FANRING_BENCH_PAYLOADS=u64 \
FANRING_BENCH_IMPLS=fanring,fanring-coordinated \
FANRING_BENCH_PRODUCERS=1,2,4,8 \
FANRING_BENCH_SAMPLES=5 FANRING_BENCH_SECS=1 \
FANRING_BENCH_WARMUP_SECS=0.25 FANRING_BENCH_CAPACITY=8192 \
FANRING_BENCH_MODE=try FANRING_BENCH_PROFILE=uncontrolled \
FANRING_BENCH_AFFINITY=auto \
cargo bench --locked --bench fanring_comparison

FANRING_BENCH_CACHE_DIR=target/teardown-policy-results \
FANRING_BENCH_PAYLOADS=u64 \
FANRING_BENCH_IMPLS=fanring-mpmc,fanring-coordinated-mpmc \
FANRING_BENCH_PRODUCERS=1,2,4,8 FANRING_BENCH_CONSUMERS=1,2,4,8 \
FANRING_BENCH_SAMPLES=5 FANRING_BENCH_SECS=1 \
FANRING_BENCH_WARMUP_SECS=0.25 FANRING_BENCH_CAPACITY=8192 \
FANRING_BENCH_MODE=try FANRING_BENCH_PROFILE=uncontrolled \
FANRING_BENCH_AFFINITY=auto \
cargo bench --locked --bench fanring_mpmc

cargo run --example fanring-chart -- \
  --results-dir target/teardown-policy-results \
  --output doc/charts/teardown-mpsc.svg
cargo run --example fanring-chart -- --mpmc \
  --results-dir target/teardown-policy-results \
  --output doc/charts/teardown-mpmc.svg

cargo run --locked --example teardown
```

The last command checks owned-payload destruction separately from throughput.
It prints destructor counts before and after dropping senders for the dependency
versions in `Cargo.lock`. These sequential observations do not establish a
competitor's behavior during concurrent publication. See
[teardown ownership](DESIGN.md#teardown-policies) for the policy contract and
[benchmark results](BENCHMARKS.md) for recorded charts.
