# Changelog

All notable changes to this project are documented here.

## [Unreleased]

## [0.3.19] - 2027-01-01

### Changed

- The crate moved to the [omq.rs](https://github.com/paddor/omq.rs) repository.
  The code is unchanged.
- Require `yring` 0.3.27.

## [0.3.18] - 2027-01-01

### Fixed

- A sender ring no longer grows while the receiver keeps up. The receiver held
  back consumed slots for up to half of the ring's capacity, which is more than
  the 64 slots that a ring starts with. It now counts the slots allocated so
  far. A full ring still resumes at half of its capacity.

## [0.3.17] - 2026-12-31

### Changed

- MPSC `release_consumed` visits only the lanes that were received from. Its
  cost no longer grows with the number of idle lanes: receiving and releasing
  one value with 1,000 lanes took 502 ns and takes 33 ns, as with two lanes.
- Sender rings start with 64 slots instead of 1024 and grow to their capacity as
  a backlog builds. Values pass through every slot of a ring, so one that never
  held more than a few still filled 1024.

## [0.3.16] - 2026-12-24

### Changed

- MPSC `recv_async` and `poll_recv` release consumed slots in batches, as
  `recv` does, and before they wait. Before, they released after every value,
  so producers waiting on full lanes were woken once per received value. Call
  `release_consumed` or use `recv_batch_into_async` when a sender must see
  freed slots at once.
- MPSC async sends and receives that complete without waiting leave the
  shared waker cell alone, and notifications wake an async waiter only when
  one is registered.
- MPSC lanes of up to 128 slots free consumed slots once half of them are
  consumed, like larger ones. Before, that took 64 values, or the whole lane
  if it was smaller.

### Fixed

- MPSC blocking receives publish slots that `try_recv_from` consumed from a
  paused lane before they wait. Before, that lane's sender stayed blocked on
  free slots for the whole wait, forever if the receiver waited for it.
- A completed send is visible to the next receive also while another sender
  on the same ready page is between its two readiness marks. Before,
  `try_recv` could return `Empty`.
- MPMC blocking receives no longer sleep through values or the final
  disconnect that another receiver had in transit during their last scan.
  Before, a receiver could stay parked with values available until the next
  send, or forever after the last sender dropped.
- MPMC timed receives return at their deadline also while other receivers keep
  moving work.
- An MPSC send that spins or parks for space first tells the receiver about
  unsignaled values that fill its lane. Before, a send after
  `try_send_unsignaled` calls that filled the lane waited forever if the
  receiver waited too.
- MPSC `close_lane` retires the lane when a payload destructor panics. Before,
  the next receive that reached the lane panicked.
- With `Coordinated` teardown, closing a lane drops all its unread payloads
  when several of their destructors panic, and propagates the first panic.
  Before, the second one aborted the process.
- Dropping the last MPMC receiver drops all values that receivers had staged
  when one of their destructors panics. Before, the others stayed until the
  last sender dropped.

## [0.3.15] - 2026-12-12

### Changed

- Loom is an optional dependency behind a new `loom` feature, so it no longer
  appears in dependent lockfiles. Loom models need both the feature and
  `RUSTFLAGS="--cfg loom"`. `concurrent-queue/loom` is enabled only by the
  feature.

## [0.3.14] - 2026-12-12

### Changed

- MSRV is Rust 1.92.

## [0.3.13] - 2026-12-10

### Added

- MPSC `try_send_deferred` and `flush` also work with `Coordinated` teardown.
  One cleanup handshake and one ready mark cover the whole batch instead of
  one per send.

### Changed

- Any other MPSC send, `poll_ready`, and a blocking or async wait for
  capacity publish a pending deferred batch and mark its lane ready first.
  Before, `send` after deferred sends filled the lane waited forever on a
  receiver that could not see them, and a failed `try_send` left the batch
  unpublished.

## [0.3.12] - 2026-11-22

### Changed

- Sender rings above 1024 slots start at 1024 and grow to their capacity as
  a backlog builds, instead of allocating the full capacity up front. Idle
  senders with large capacities hold far less memory.

## [0.3.11] - 2026-11-14

### Fixed

- MPSC receives no longer underflow the readiness-poll budget when lane
  control (`try_recv_from`, `pause`, `close_lane`) empties the rotation
  right as a poll is due. Debug builds panicked in the receiver. Release
  builds stopped polling for newly ready lanes while another lane stayed
  busy, which starved them until `try_recv_fair` ran.
- A blocked MPMC `recv` no longer misses the final disconnect. A receiver
  that scanned while another receiver's lane claim or steal was in flight
  parked, and nothing woke it when that ended with the channel drained.
  `recv` then hung, and `recv_timeout` reported the disconnect only at
  its deadline.
- Values left in a receiver's queue by a steal wake one parked receiver.
  Before, they waited for the thief's next receive.
- `try_channel` and `try_channel_with_policy` return `CapacityTooLarge`
  for a capacity whose ring of `T` exceeds `isize::MAX` bytes, such as
  `try_channel::<u64>(1 << 61)`. Before, the allocation panicked with
  `capacity overflow`. The panicking constructors report the same limit.
- With `Coordinated` teardown, a payload destructor that panics while a
  receiver is dropped no longer leaves senders parked. Every lane is still
  closed and its sender woken, and the first panic resumes afterwards.
  Before, the lanes after the panicking one stayed open, and a second
  panicking payload aborted the process.

## [0.3.10] - 2026-11-04

### Changed

- Require yring 0.3.21.
- MPMC receives return values already staged by the receiver before any lane
  maintenance, skipping per-value effect bookkeeping and payload copies.
- MPSC `try_recv`, and `try_recv_fair` with one active lane, serve a lane's
  prefetched values from a fast window that skips lane lookup and per-value
  release, rotation, and burst checks. The window ends where the next
  release, rotation, or readiness poll is due, so scheduling and slot release
  are unchanged.
- Waking a parked thread moves out of line, so send paths that inline the
  wake check stay small enough to inline into the caller's loop.
- MPSC `try_recv` runs a due readiness poll itself and opens the next fast
  window in the same call, instead of taking the full receive path.
- MPSC readiness polls load each ready group before swapping it and advance
  the group cursor without a division.
- `WaitStrategy::Park` spins for about ten microseconds before untimed
  operations park, instead of 128 retries. The retry window varied with
  payload size and code generation, from about 1.5 to 14 microseconds.

### Fixed

- MPSC `Receiver::pause` publishes slots already consumed from the lane, so
  its sender can fill the whole ring while the lane stays paused.
- Blocking sends and receives recheck the queue without holding the wait
  mutex. Notifiers and receiver teardown no longer wait for a racing recheck,
  including payload destructors that a coordinated close runs inside it.
- Sender registration allocates its ring before taking the registry lock.
- MPMC blocking and timed receives keep retiring dead sender lanes instead of
  parking. After many senders dropped, `recv` could hang and `recv_timeout`
  could report `Timeout` instead of `Disconnected`.

## [0.3.9] - 2026-10-06

### Added

- MPSC `Receiver::poll_all_lanes` discovers unsignaled publications for scalar
  and tagged receives while preserving paused lanes and receive rotation.
- MPSC `Sender::try_register_with_capacity` registers a lane with independent
  ring capacity. Ordinary registrations retain the channel's original capacity.
- MPSC `Sender::lane` returns an opaque, Copy, generation-safe `LaneId`.
  Channel identities never wrap; exhausted lane generations are not reused.
- MPSC `Receiver::with_lane_ids` borrows a receive view returning `(LaneId, T)`
  from ordinary, fair, blocking, timed, and asynchronous single-value receives.
  Plain receives share the drain implementation without constructing lane IDs.
- MPSC receivers can pause/resume ordinary drainage, receive from one lane,
  and close a lane independently. Paused lanes retain FIFO and backpressure;
  targeted receives remain available and stale IDs cannot select reused slots.

### Changed

- Require yring 0.3.20.
- Move usage guidance to `GETTING_STARTED.md` and consolidate teardown policy
  contracts in `DESIGN.md`.

### Fixed

- Closing a deferred MPSC lane rejects subsequent sends even when the producer
  still has cached space. Signaled, unsignaled, and deferred sends check the
  lane's own disconnect state.

## [0.3.8] - 2026-10-04

### Changed

- Require yring 0.3.19 with caller-controlled consumer batch release hints
  and asynchronous producer capacity polling.

## [0.3.7] - 2026-09-26

### Added

- Add endpoint-local `WaitStrategy::SpinFor` for bounded active spinning before
  synchronous send and receive operations park.
- MPSC `Receiver::try_recv_batch_into` appends a bounded batch without
  blocking, releases consumed slots before returning, and reports `Empty` or
  `Disconnected` when nothing was appended.
- MPSC `Sender::is_full` reports whether the sender's lane can take another
  value, so lossy producers can skip building a value they would drop.
- MPSC `Receiver::try_recv_batch_into_while` takes an admission predicate that
  sees each value in place and stops the batch at the first rejected value,
  which stays queued. Accepted windows still move in bulk. The predicate may
  see a value again on a later call. Requires yring 0.3.18.
- MPSC `Sender::try_send_unsignaled` publishes a value without marking its
  lane ready or waking the receiver, which skips the per-send atomic
  read-modify-write under `Deferred` teardown. The caller provides the wakeup
  and the fences it needs. Signaled and unsignaled sends may share a lane.
- MPSC `Receiver::try_recv_scan_into_while` visits every registered lane
  instead of relying on readiness, so it finds unsignaled values. Each lane
  stays queued at most once. When it returns fewer values than requested
  without a rejection, every lane registered when the call started was
  observed empty during the call.

### Changed

- MPSC single-value receive credits scale to half-ring batches, independent of
  the 64-item fairness burst. Rings above 128 slots resume full producers at
  the half-full low watermark; smaller rings retain their existing batch size.
  Empty-lane handling and explicit, bulk, and async receive flushes still
  release partial credits; capacity-one channels and teardown still wake
  immediately when progress is possible.
- MPSC `recv_batch_into` and `recv_batch_into_async` move whole prefetched
  windows out of sender rings with `yring::Consumer::pop_into` instead of
  popping one value at a time. Lane rotation, readiness polling, slot release,
  and per-sender FIFO order match repeated `try_recv` calls. Requires yring
  0.3.18.

### Fixed

- MPMC receivers return consumed ring slots once they take a lane's whole
  prefetched window, not only after `min(64, capacity)` values. A lane whose
  sender keeps few values outstanding no longer reports `Full` below its
  capacity.

## [0.3.6] - 2026-09-19

### Added

- `Receiver::try_recv_fair` rotates after each received value so ready sender
  lanes take turns, while preserving FIFO order within each sender.
- `Sender<Deferred>::try_send_deferred` and `flush` queue multiple values
  before one publication and receiver wakeup.

### Fixed

- Advance ready-group traversal after scanning sender readiness.

## [0.3.5] - 2026-09-15

### Added

- Optional runtime-independent `async` MPSC send, receive, and bounded batch
  receive, with per-producer capacity wakeups and cancellation-safe waits.
- `try_register_bounded`, `registered_lanes`, and `TryRegisterBoundedError`
  bound live and retired producer rings without changing `TryRegisterError`.

## [0.3.4] - 2026-09-10

### Added

- MPSC `Receiver::release_consumed` publishes consumed slots across sender
  lanes and notifies blocked senders, including after partial receive batches.
- MPSC `Receiver::recv_batch_into` appends a bounded batch to a caller-owned
  vector, waits only for the first value, and releases consumed slots before
  returning.

## [0.3.3] - 2026-09-08

### Added

- Per-channel `Deferred` and `Coordinated` teardown policies, selected with
  `channel_with_policy` or `try_channel_with_policy`. `Deferred` is the default
  and preserves the send path without cleanup coordination.
- `Coordinated` teardown destroys unread payloads while sender handles remain
  alive. Overlapping sends reclaim late publications when they resume, without
  making receiver teardown wait for a paused producer.

## [0.3.2] - 2026-09-08

### Changed

- Require yring 0.3.16 with corrected data/space wakeup handshakes.
- Keep MPSC lane polling inlined when underlying ring operations grow, avoiding
  extra receive calls and intermediate payload moves.

## [0.3.1] - 2026-09-05

### Changed

- Reduce MPSC receive bookkeeping and intermediate payload moves between lane
  maintenance boundaries.
- Require yring 0.3.15 to eliminate intermediate ring-pop payload copies.

## [0.3.0] - 2026-09-03

### Breaking

- Remove the `charts` Cargo feature and published `fanring-chart` binary. The
  repository tool remains available through `cargo run --example fanring-chart`;
  the channel API is unchanged.

### Changed

- Exclude chart-generator sources from the published package, reducing its
  compressed size from 53 KiB to 37 KiB.

## [0.2.2] - 2026-09-03

### Changed

- Limit published packages to crate sources and user-facing documentation.

## [0.2.1] - 2026-09-02

### Changed

- Replaced the MPMC receiver's crossbeam work-stealing deque with internal
  bounded work queues, batched transfers, and private sole-receiver staging.
- Kept benchmark charts on complete nonblocking runs and refreshed comparison
  data with explicit hardware topology metadata.

### Validation

- Expanded Loom coverage for receiver clone, drop, publication, topology, and
  work-stealing races.
- Rechecked MPMC ownership and concurrency with Miri, Tree Borrows, ThreadSanitizer,
  randomized stress tests, and deeper bounded Loom exploration.

## [0.2.0] - 2026-09-01

### Breaking

- Move the original channel API under `fanring::mpsc`.
- Replace `channel(max_senders, capacity_per_sender)` with
  `mpsc::channel(capacity_per_sender)`. Sender registration is now dynamic and
  no longer has a configured limit.
- Split nonblocking errors into `TrySendError` and `TryRecvError`; `SendError`
  and `RecvError` now describe blocking disconnection.

### Added

- Add `fanring::mpmc`, with cloneable competing receivers and stealable
  receive-side batches.
- Add blocking, deadline, and timeout send/receive operations with lost-wakeup
  protection and short adaptive spins before parking.
- Reuse drained sender slots and expose endpoint counts, channel identity,
  capacity, disconnection state, and receiver iterators.
- Add reproducible MPSC, MPMC, throughput, and wake-latency benchmarks with
  machine-readable results and tracked charts.

### Changed

- Replace the fixed 64-sender readiness mask with dynamically growing
  hierarchical bitmaps and bounded per-page queues.
- Keep steady-state readiness indexing allocation-free while the sender and
  receiver topology is unchanged.
- Document per-sender high-water marks, MPMC staging, transient empty receives,
  lock boundaries, allocation boundaries, and fairness behavior.

### Fixed

- Prevent dynamic MPSC registration from losing readiness when it races a
  receiver claiming a ready group or page.
- Prevent MPMC receivers from reporting disconnection while prefetched or
  concurrently published work remains reachable.
- Harden sender/receiver parking, disconnect wakeups, receiver handoff, lane
  reuse, and ready-page requeue behavior.

### Validation

- Add bounded Loom models for readiness, publication, registration, parking,
  disconnect, topology growth, lane reuse, and MPMC handoff races.
- Add Miri ownership/layout coverage and randomized native stress models for
  dynamic endpoints, timeout races, topology boundaries, starvation, and exact
  delivery.

## [0.1.0] - 2026-07-29

- Initial bounded, nonblocking MPSC implementation with a fixed sender limit.

[Unreleased]: https://github.com/paddor/fanring.rs/compare/fanring-v0.3.6...HEAD
[0.3.6]: https://github.com/paddor/fanring.rs/compare/fanring-v0.3.5...fanring-v0.3.6
[0.3.5]: https://github.com/paddor/fanring.rs/compare/v0.3.4...fanring-v0.3.5
[0.3.4]: https://github.com/paddor/fanring.rs/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/paddor/fanring.rs/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/paddor/fanring.rs/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/paddor/fanring.rs/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/paddor/fanring.rs/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/paddor/fanring.rs/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/paddor/fanring.rs/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/paddor/fanring.rs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/paddor/fanring.rs/tree/v0.1.0
