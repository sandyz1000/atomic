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
shuffles (`chained()` in `pipeline_gen/strategy.rs`), and `reduce_task` and `coalesce` after a
shuffle are generated like any other op. The one op pair the generator still keeps off a
shuffle output is `zip` and `random_split`, which pair two reads of the same RDD by position: a
shuffle output has no stable row order between two reads.
