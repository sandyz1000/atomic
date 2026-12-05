# atomic-simtest

Simulation harness for testing the Atomic engine under faults. It is **dev-only**: the
crate is `publish = false`, is never part of a shipped binary, and belongs in
`[dev-dependencies]` only. It changes no production code; faults are injected from outside
over the real wire protocol.

## What is in it

| Module | Purpose |
| --- | --- |
| `fake_worker` | `FakeWorker`: a loopback worker with scripted behavior (succeed, fail, hang, slow, wrong fingerprint, close mid-response). A script applies by arrival order, or per partition with `partition_script`. It records every task envelope it receives. |
| `shuffle_stub` | `StubShuffleServer`: a loopback shuffle HTTP server that answers each `(shuffle, map, reduce)` request with `(map, tag)` and records which map outputs were read. |
| `chaos_proxy` | `ChaosProxy`: a TCP proxy that delays, drops, truncates, duplicates or corrupts whole transport frames, driven by a `FaultScript`. |
| `fault_script` | `FaultScript` and `SimSeed`: a seeded, replayable map from "event index and kind" to a fault. |
| `oracle` | `Oracle`: evaluates a `Pipeline` sequentially with plain iterators to produce the expected result. It also tracks which row order the engine promises, so unordered results compare as multisets. |
| `pipeline_gen` | `proptest` strategies that generate random pipelines (sources, narrow and wide ops, actions), and a runner that checks an engine against the oracle. |
| `cluster` | `LocalCluster`: real worker processes from the `integration` binary, with kill, `SIGSTOP`/`SIGCONT` and restart on the same port. Unix only. |
| `driver` | `DriverProcess`: a long-lived driver process that answers one pipeline case per line, and tells a typed failure from a dead or silent driver. Unix only. |
| `soak` | The long-running chaos run behind the `soak` binary: job loop, seeded chaos driver, resource sampler, growth analysis. Unix only. |

## Reproducing a failure

Every random choice derives from one seed. Tests that use randomness read it with
`SimSeed::from_env()` and hold the guard from `SimSeed::report_on_failure()`, so a failing
run prints a line such as:

```
ATOMIC_SIM_SEED=1234567890
```

Replay the exact fault schedule with:

```bash
ATOMIC_SIM_SEED=1234567890 cargo test -p atomic-simtest
```

## Real-process tests

`LocalCluster` needs the `integration` binary from the root package. Build it, then run the
ignored tests:

```bash
cargo build -p atomic-engine --bin integration
cargo test -p atomic-simtest -- --ignored
```

`integration_binary()` checks `ATOMIC_INTEGRATION_BIN` first, then `target/{debug,release}`.
Tests in the root package can pass `env!("CARGO_BIN_EXE_integration")` to
`LocalCluster::start` directly.

## Differential tests (`pipeline_gen`)

`pipeline_gen::case()` generates a `Case`: a source (empty, one partition, more partitions than
rows, skewed keys), up to six ops, and an action. The same case is evaluated three ways and
compared (invariant I1): by the oracle, in local mode, and in distributed mode on a
`LocalCluster` of 1 to 3 workers.

Every narrow op is generated directly after every `_task` op (`map_task`, `filter_task`,
`flat_map_task`, `map_partitions_task`), the bug class behind C1. `coverage_cases()` lists those
combinations explicitly, and a share of the random cases is built the same way.

The interpreter and its `#[task]` set live in `integration/scenarios/pipeline_diff.rs`. The
`integration` binary runs it as the driver (one JSON `Case` per stdin line, one reply per
line), and `tests/test_pipeline_diff.rs` includes the same file to run local mode. That binary
therefore depends on this crate, which is why the root package lists it as a normal
dependency; the binary is test infrastructure and is not shipped.

```bash
# Local mode, 256 cases (override with ATOMIC_SIM_CASES)
cargo test -p atomic-engine --test test_pipeline_diff

# Distributed mode
cargo build --release -p atomic-engine --bin integration
cargo test --release -p atomic-engine --test test_pipeline_diff -- --ignored --test-threads=1
```

A failure prints the shrunk case and `ATOMIC_SIM_SEED=<n>`; set that variable to replay the run.

Sources have up to 16 partitions and reduce sides one per core, so shuffle stages usually hold
more tasks than a worker has slots and the scheduler has to queue. A share of the cases chain two
shuffles (`chained()` in `pipeline_gen/strategy.rs`). Another share (`shuffle_chain()`) chains
two to four shuffles that mix every reduce the workers run (merge, group, sort, join and
cogroup, `partition_by_named`, `distinct`, `subtract`, `intersection`, `subtract_by_key`),
with `_task` steps between them, so a reduce task continues into the next shuffle's map side.
`reduce_task` and `coalesce` after a
shuffle are generated like any other op. The one op pair the generator still keeps off a
shuffle output is `zip` and `random_split`, which pair two reads of the same RDD by position: a
shuffle output has no stable row order between two reads.

## Soak run (`soak`)

`soak` runs random pipelines on a real cluster for a fixed time while a seeded chaos driver
kills, restarts and freezes workers. It is the release gate for exit criterion E10.

```bash
cargo build --release -p atomic-engine --bin integration
cargo run --release -p atomic-simtest --bin soak -- --duration 30m --workers 4
```

The binary finds the `integration` binary through `--integration-bin`, then
`ATOMIC_INTEGRATION_BIN`, then `target/{debug,release}`.

### What it does

1. Starts `--workers` worker processes (default 4) and one driver process
   (`integration pipeline_diff --driver`).
2. For `--duration`, sends the driver a rotating mix of `pipeline_gen` cases: every fourth
   job is one of the fixed `_task`-then-narrow cases, the rest are random. Each result is
   compared with the oracle (invariant I1). Job `i` of a seed is always the same case.
3. At a random offset of `--fault-gap-min` to `--fault-gap-max` (default 30 to 120 s) it
   applies the next fault of a schedule derived from the seed:

   | Fault | Effect |
   | --- | --- |
   | `kill_restart` | `SIGKILL` one worker, keep it down 0.5 to 4 s, start it again on its port |
   | `freeze` | `SIGSTOP` one worker for 2 to 12 s, then `SIGCONT` |
   | `kill_mid_job` | wait for a job to be running, then kill and restart a random worker |
   | `kill_two` | kill two workers at once (three or more workers), restart both |

   `soak --print-plan --seed N` prints the schedule without running it.
4. A job takes at least `--job-interval` (default 250 ms). `--job-interval 0` runs jobs back
   to back. The engine reuses connections to workers and shuffle servers, so an unpaced run
   keeps its own `TIME_WAIT` sockets under 50. Before that, one connection per task and per
   shuffle fetch left tens of thousands of them, the machine ran out of local ports, and
   the driver dropped healthy workers over local `EADDRNOTAVAIL`.
5. After each fault ends it starts a fresh driver, because a driver does not take a
   restarted worker back into its pool. `--keep-driver` turns that off, and the pool then
   shrinks over the run.
6. Every `--sample-interval` (default 10 s) it samples resident memory, open file
   descriptors and threads of the driver and every worker, from `/proc` on Linux and
   `proc_pidinfo` on macOS, and checks that no worker died on its own.

The seed is printed first (`ATOMIC_SIM_SEED=<n>`) and again in the summary. Set
`ATOMIC_SIM_SEED` or pass `--seed` to repeat the pipelines and the fault schedule; fault
timing is wall-clock, so how a given job meets a given fault is not exactly repeatable.

### Failure conditions

The exit code is 0 when none of these held, 1 when one did, 2 for a setup error.

| Failure | Meaning |
| --- | --- |
| `wrong_result` | A job returned a result that differs from the oracle (I1). Never allowed. |
| `hang` | A job gave no answer within `--job-timeout` (default 120 s) (I2), or no job finished for three job timeouts (at least five minutes), which means the run is stuck outside a job, for example with no live worker to start a driver on. The message names how many workers run. |
| `unexplained_error` | A job failed with a typed error while no fault was in effect, or the driver's reply was unreadable. An error during a fault, or within `--fault-grace` (default 15 s) after it, is allowed. |
| `worker_dead` | A worker did not start again after three restart attempts, or is not running at the end. |
| `worker_crashed` | A worker exited that the chaos driver had not killed. |
| `resource_growth` | RSS, open descriptors or threads grew steadily after warm-up. |

A failing job writes `replay-<failure>-job<i>-seed<s>.json` to `--out-dir` with the
pipeline, the data, the oracle's answer, the engine's answer and the faults around it, at
most `--max-replay-files` of them. The files are not shrunk: a failure that depends on a
fault cannot be shrunk by rerunning it.

### Growth check

Each process lifetime (a new pid starts a new one) is judged separately, for each of RSS,
descriptors and threads:

1. Samples in the first `--warmup` of the lifetime are dropped (default a tenth of the run,
   between 10 s and 15 min).
2. A least-squares line is fitted to the rest. A lifetime with fewer than 12 samples is
   reported `too_few_samples` and does not fail.
3. The baseline is the median of the first tenth of the samples (at least three).
4. The series fails when the fitted growth over its span (`slope * span`) exceeds both
   `--max-growth` times the baseline (default 0.5) and an absolute floor (50 MiB of RSS,
   16 descriptors, 8 threads), and the line explains the data (`r2 >= 0.5`). A sawtooth or a
   noisy plateau is not growth.

Workers are killed every few minutes, so a worker lifetime is often too short to judge. The
driver is replaced after each fault, so its lifetimes are short too. For the longest
lifetimes, run with a larger `--fault-gap-min`, or with `--keep-driver` to judge the driver
over the whole run.

### Outputs

All in `--out-dir` (default `target/soak`):

- `soak-samples.csv`: one row per sample with `t_secs`, `jobs_done`, `faults_applied`, then
  `pid`, `rss_kb`, `fds`, `threads` for the driver and each worker (empty while a process
  is down).
- `soak-summary.json`: pass or fail, seed, job counts (total, ok, typed errors in fault
  windows, engine panics, unexplained errors, wrong results, hangs), latency percentiles of
  the ok jobs, every fault with its start and end, the growth report per process lifetime
  and metric, and the failures.
- `replay-*.json`: see above.

### Replay

```bash
cargo run --release -p atomic-simtest --bin soak -- --replay target/soak/replay-wrongresult-job42-seed7.json --repeat 20
```

reruns the pipeline on a fresh cluster, without faults, and exits 1 if any run differs from
the oracle or fails.

### Runs

| Where | Command | Time |
| --- | --- | --- |
| CI and tests | `soak --smoke` (one minute, two workers, faults every 8 to 15 s) | 1 min |
| Laptop, before a tag | `soak --duration 30m --workers 4` | 30 min |
| Nightly (`.github/workflows/nightly.yml`) | `soak --duration 60m --workers 4` | 1 h |
| Release gate (`.github/workflows/release-gate.yml`) | `soak --duration 340m --workers 4` | 5 h 40 min |

The smoke run is also an ignored test:

```bash
cargo build -p atomic-engine --bin integration
cargo test -p atomic-simtest --test soak_smoke -- --ignored
```

### What the soak does not cover

Frame-level faults (delay, drop, truncate, duplicate, corrupt) come from `ChaosProxy`, whose
script is fixed when the proxy is built; the T3 tests cover them. The soak cannot see which
worker holds which map output, so `kill_mid_job` picks its victim at random. Shuffle cache
size and tracker entries are not sampled, because they are inside the processes.

## Loom models

`loom` checks every interleaving of a small concurrent structure. The models live next to the
code they check and call the production functions; only the lock or atomic underneath is
replaced by its `loom` twin.

```bash
RUSTFLAGS="--cfg atomic_loom" cargo test --release -p atomic-data -p atomic-scheduler --lib loom_
```

The cfg is `atomic_loom`, not `loom`: `--cfg loom` also reconfigures tokio, which then drops
`tokio::net` and breaks the build.

| Model | Production code | What it checks |
| --- | --- | --- |
| `shuffle/map_output_slots.rs` | `MapOutputTracker` slot updates and the `fetching` marks | A stale unregister never erases a newer registration; concurrent registrations keep each other's slots; a host sweep counts exactly what it cleared; a snapshot is never torn; a waiter for a fetch sees the result, and a failed fetch still releases its waiters |
| `distributed/inflight.rs` | in-flight slot accounting in `DistributedScheduler::try_place` | With claims serialised by the placement lock and releases lock-free, in-flight never exceeds `max_tasks` and returns to zero. A control model without the lock does overshoot, so the models can fail |
| `completed_set.rs` | the completed-partition flags in `NativeScheduler::on_event_success` | However results are delivered, each output partition counts once |

What the models do not show: that `DashMap` keeps its per-entry exclusion (it is a
dependency, the models use a mutex for it), that `try_place` really holds the placement lock
around the claim (the `_placement` argument documents it), and anything about the network.
The three-thread models explore every interleaving with at most three preemptions.
