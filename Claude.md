# CLAUDE.md

Guidance for Claude Code when working in this repository.

For prose conventions (docs, READMEs, commits), the `atomic-prose` skill is authoritative.
For Rust style and structure, the `atomic-rust-standards` skill is authoritative.

## Development Pattern

Act as a senior Rust engineer. Keep code idiomatic: rustfmt, clippy clean, clear error
handling, minimal `unwrap`/`expect` outside tests. Group code by responsibility (domain,
adapters, config); avoid generic `utils`. Names reflect responsibility
(`circuit_breaker.rs`, not `helpers.rs`). When refactoring, keep behavior the same and focus
on structure, naming, and readability.

- `clippy::unwrap_used`, `expect_used` and `panic` (plus `todo`, `unimplemented`, `dbg_macro`)
  are workspace lints at `warn`, enforced by `-D warnings`. Return a typed error on any path
  reachable from the network, files, plans, payloads, bindings or config. Tests opt out with
  `#![cfg_attr(test, allow(...))]`; a true internal invariant keeps `expect` behind
  `#[expect(clippy::expect_used, reason = "...")]`.

## Critical Rules

- `README.md` in the root may be edited only when explicitly asked.
- For serialization on Rust-native paths, use **rkyv** before considering alternatives.
- `atomic-py` is a `cdylib` — build with `maturin`, never `cargo build` alone. `cargo test`
  for it also requires `maturin develop`.
- `atomic-worker` is **excluded** from `cargo test --workspace` and `cargo clippy --workspace`
  runs. Its tests run with `cargo test -p atomic-worker` on their own.
- Do not reference Spark, PySpark, or GraphX in code comments, docstrings, or docs. Atomic is
  its own project; it took inspiration, it does not reimplement them.

## Development Commands

```bash
# Build. mTLS and S3 are always compiled in; there are no `tls` or `s3` features.
# The release version lives in `[workspace.package]`; `scripts/check_versions.sh` checks that every
# manifest, package, chart and doc agrees with it.
# Optional features: `kafka` (atomic-streaming, atomic-structured, atomic-compute), `k8s`
# (atomic-compute, atomic-cli), `avro` (atomic-sql, atomic-py, atomic-js), and
# `python`/`js`/`embedded-runtime` (atomic-compute; atomic-worker enables both).
cargo build
cargo build --release

# Test (excludes atomic-py and atomic-worker by design)
cargo test --workspace --exclude atomic-py --exclude atomic-worker
cargo test -p atomic-engine -- test_reduce_key_sum    # one test by name (root package)
cargo test -p atomic-simtest                             # simulation harness self-tests

# Distributed tests requiring a pre-built binary
cargo build --release -p atomic-engine
cargo test -p atomic-engine -- --test-threads=1 --ignored

# Examples (each is its own package)
cargo run -p task_wordcount
cargo run -p pi

# Fuzz targets (nightly, not a workspace member)
cd fuzz && cargo fuzz run parse_transport_header

# Python bindings (requires maturin)
cd crates/atomic-py && pip install maturin && maturin develop --release && pytest tests/

# Worker binary
cargo build --release -p atomic-worker
RUST_LOG=info ./target/release/atomic-worker --worker --port 10001

# Cross-compile and ship to workers
cargo install --path crates/atomic-cli
atomic build --target x86_64-unknown-linux-musl
atomic ship --workers user@host1,user@host2

# CI locally (mirrors GitHub Actions)
cargo test --workspace --exclude atomic-py --exclude atomic-worker -- --test-threads=4
cargo fmt --all -- --check
cargo clippy --workspace --exclude atomic-py --exclude atomic-worker --all-targets -- -D warnings
scripts/check_no_forbidden_terms.sh
scripts/check_docs_drift.sh
scripts/check_versions.sh
```

## Project Goal

Atomic is a distributed compute engine for stable Rust. It keeps a high-level RDD execution
model (lazy transform DAG, shuffle) but removes any dependence on unstable Rust features and
closure serialization. Distributed work is registered at compile time and dispatched by string
ID instead of shipping serialized closures. Distributed wire payloads use rkyv.

## Repository Structure

- `atomic-data`: shared types — RDD traits, task envelopes, distributed structs, shuffle
  primitives, dependency DAG, partition cache.
- `atomic-compute`: execution runtime — context, executor, `NativeBackend`, task dispatch, RDD
  implementations, persist/cache. Backend runtimes in `runtimes/`: `native.rs`, `py.rs`, `js.rs`.
- `atomic-scheduler`: DAG building, stage planning, `LocalScheduler`, `DistributedScheduler`.
- `atomic-sql`: SQL and DataFrame layer on DataFusion.
- `atomic-streaming`: micro-batch streaming on `atomic-compute`; `DistributedSource` + Kafka source.
- `atomic-structured`: continuous SQL/DataFrame queries — windows, stream-stream joins,
  watermarks, mergeable-aggregate state store, sinks. Built on `atomic-sql`.
- `atomic-graph`: graph processing — `Graph<VD,ED>`, Pregel engine, built-in algorithms.
- `atomic-py` / `atomic-js`: Python (PyO3/maturin) and Node.js (NAPI) bindings; mirror `TypedRdd`.
- `atomic-worker`: standalone worker binary with the Python (subprocess) and JavaScript (V8) runtimes.
- `atomic-cli`: cross-compilation, secure binary distribution to workers, and ad-hoc
  Kubernetes job submission (`atomic submit-k8s`); the latter behind the `k8s` feature.
- `atomic-k8s`: Kubernetes per-job worker allocator (`KubeWorkerAllocator`) and the
  driver `Job` spec builder for `atomic submit-k8s`; behind the `k8s` feature.
- `atomic-bootstrap`: tiny fetch-and-exec binary, published as a generic container
  image, that lets `atomic submit-k8s --binary` stage a driver binary to S3 and run it
  with no per-job image build.
- `atomic-runtime-macros`: the `#[task]` and `task_fn!` proc-macros and the `register_*!` macros.
- `atomic-utils`: shared sampling and random-number helpers.
- `atomic-simtest`: dev-only simulation harness (scripted fake workers, a fault-injecting TCP
  proxy, a sequential oracle, `proptest` pipeline generation). Dev-dependencies only; never
  linked into a shipped binary.
- Root package `atomic-engine`: the `integration` binary (`integration/`) and the test suites in
  `tests/`.
- `fuzz/`: `cargo-fuzz` targets for the transport frame and envelope decoders. Not a workspace
  member (nightly).
- `packages/pi-atomic`: MCP server that exposes SQL and registered tasks as tools.

## RDD API Convention

### The `_task` family — canonical API for local and distributed execution

All narrow transforms and reductions have a `_task` variant. Always use these:

| Method | Trait required | TaskAction |
| --- | --- | --- |
| `rdd.map_task(F)` | `UnaryTask<T, U>` | `Map` |
| `rdd.filter_task(F)` | `UnaryTask<T, bool>` | `Filter` |
| `rdd.flat_map_task(F)` | `UnaryTask<T, Vec<U>>` | `FlatMap` |
| `rdd.fold_task(zero, F)` | `BinaryTask<T>` | `Fold` |
| `rdd.reduce_task(F)` | `BinaryTask<T>` | `Reduce` |

Local mode runs them in-process; distributed mode accumulates them into a `StagedPipeline` and
dispatches the whole chain as one `TaskEnvelope` per partition when an action fires. The
closure variants (`map`, `filter`, …) run only on the driver and cannot dispatch to workers.

- **Chained shuffles run on workers.** The reduce side of `reduce_by_key_task`, `group_by_key`,
  `partition_by_named`, `sort_by_key`/`sort_by_task`, the joins and `cogroup`, `distinct`,
  `subtract` and `intersection` runs as `ShuffleReduce` tasks, and a reduce task continues into
  the next `_task` steps and the next shuffle's `ShuffleMap` on the same worker, so a chain of
  registered tasks never routes intermediate rows through the driver. Closure reducers
  (`reduce_by_key`, `combine_by_key`, an unnamed `partition_by`) stay on the driver by design.
  Joins need `register_join!(K, V, W)` and sorts `register_sort_shuffle_map!(K, V)`.

### Registering a task

```rust
#[task]
fn double(x: i32) -> i32 { x * 2 }
rdd.map_task(Double);                                 // #[task] generates a PascalCase struct

rdd.map_task(task_fn!(|x: i32| -> i32 { x * 2 }));    // inline; content-hash op_id
```

Both submit a `TaskEntry` via `inventory::submit!` and emit a `body_hash`. `REGISTRY_FINGERPRINT`
folds all `(op_id, body_hash)` pairs into one `u64`; workers advertise it on the TCP handshake and
the driver rejects mismatched workers.

### Entry point

Build a `Config` and pass it to `Context::new_with_config()`. For driver+worker programs use
`AtomicApp::build()`, which reads `--worker` / `--workers` / `--local-ip`. Workers run the same
binary: `./my_app --worker --port 10001`.

## Architecture Rules

- **Serialization** — rkyv for distributed wire payloads. No generic closure serialization, no
  Cap'n Proto.
- **Execution model** — local mode runs on threads via `LocalScheduler`; distributed mode
  dispatches task envelopes via `DistributedScheduler` + `NativeBackend`. Driver and workers run
  the same binary; the dispatch table is linked at compile time. Tasks are registered with
  `#[task]` and dispatched by string ID.
- **One backend** — `NativeBackend` only. It holds a `HashMap<TaskRuntime, Box<dyn Dispatcher>>`:
  `Native` (`runtimes/native.rs`), `Python` (`runtimes/py.rs`), `JavaScript` (`runtimes/js.rs`).
  Adding a runtime = one `impl Dispatcher` + one `HashMap::insert`. No Docker or WASM backends.
- **Shuffle** — `reduce_by_key` / `group_by_key` are lazy (`ShuffleDependency` + `ShuffledRdd`).
  The scheduler splits the DAG at shuffle boundaries. Map output lives in `DashMapShuffleCache`,
  served over HTTP by `ShuffleManager`; `ShuffleFetcher` pulls on the reduce side.
- **SQL plan fragments** — a SQL stage plan is `datafusion-proto` protobuf (`plan_bytes` in
  `SqlStagePayload`) carried as opaque bytes inside the rkyv `TaskEnvelope`. This is the only
  non-rkyv wire payload besides the Python/JS JSON payloads. Everything around the bytes (stage
  id, input locations, limits, shuffle id) is rkyv.

## Distributed Contract

Distributed tasks use `atomic_data::distributed`:

- `TaskEnvelope` — rkyv metadata + `Vec<Step>` + input partition bytes.
- `TaskResultEnvelope` — rkyv result or failure, with `partition_id` for ordering.
- `WorkerCapabilities` — advertised limits (`max_tasks`, `registry_fingerprint`) and a
  `PlatformInfo`; the scheduler skips workers at capacity and logs a clear error on fingerprint
  mismatch. Platform rules: targets are 64-bit little-endian (aarch64, x86_64; Linux, macOS).
  A driver and its workers may differ in `target_arch` and `target_os`, because SQL buckets use
  the fixed hash in `atomic-sql` `stages/stable_hash.rs` and the wire format is pinned; endian,
  pointer width, wire schema, `atomic`, DataFusion and Arrow versions must match or
  `register_worker` rejects the worker, naming the field. Never use DataFusion's hashing to assign
  stage buckets.
- `EngineAction::SqlStage` — one task of a distributed SQL stage. The step `payload` is a
  `SqlStagePayload`; its `inputs[..].locations` are bound by the scheduler at dispatch. A
  non-final stage stores its buckets in the worker's shuffle cache under `(shuffle_id, task,
  bucket)` and answers with the shuffle-server URI; the final stage answers with Arrow IPC rows.
  The handler is a registered task (`SQL_STAGE_KEY`, registered by `atomic-sql`), so a binary
  that does not link `atomic-sql` has a different fingerprint and is refused. Lost upstream
  outputs come back as `FetchFailed`; typed task failures carry a `SqlFailure` line.

The op_id format is `crate::module::fn::body_hash_short`. Changing a function body changes the
op_id, so a stale worker fails loudly at dispatch instead of running old code.

## Guardrails for Future Changes

- Stable Rust only — no nightly features, no `fn`-pointer serialization. (This is unrelated to
  the Python/JS closure-shipping path, which is a supported execution model.)
- No Docker or WASM backends.
- `#[task]` / `task_fn!` is the only way to register distributed work.
- Prefer explicit backend routing and compile-time dispatch over runtime guessing.
- Keep the Rust, Python, and JS RDD APIs in parity — they are co-equal surfaces over one engine.
- No new raw-closure driver ops. `Context::run_job`/`run_job_with_partitions`/
  `run_job_with_context` (backed by `atomic-scheduler::LocalScheduler`, which is what
  `Context::driver_scheduler` always is, even in distributed mode) accept a bare Rust closure
  instead of a `#[task]`/`task_fn!`-wrapped value. The typed RDD actions (`collect`, `count`,
  `take`, `reduce`, `max`/`min`, `top`, `for_each`, `_task` actions) do not use it: they
  go through `Context::dispatch_pipeline`, and a closure passed to `reduce` or `for_each` runs
  on the driver over partitions fetched from the workers. `atomic-sql` (`RddScanExec` for `sql()`
  and driver-only RDD tables) and `atomic-streaming` (`update_state_by_key`, windowed and Kafka
  DStreams) call `run_job*` on the driver scheduler. It works only because `LocalScheduler` never
  ships the closure off the driver process (`supports_closure_tasks() == true` for
  `LocalScheduler`; `DistributedScheduler`'s is `false` and refuses this path). Do not add new
  call sites through this path; wrap new driver-facing ops in `#[task]`/`task_fn!` even when
  they only ever run in-process.

## Two Execution Models

Both are production paths, neither is second-class:

- **Compiled task dispatch (Rust).** `#[task]` functions compiled into the binary, dispatched by
  string ID. Native speed plus the compile-time registry/fingerprint guarantee. Changing a Rust
  task requires `cargo build` + `atomic ship`.
- **Dynamic closure shipping (Python / JS).** The function travels with the job — Python via
  `cloudpickle`, JS via captured source — and runs on the worker in a sandbox: a hardened Python
  subprocess or a fresh V8 isolate, under time, memory and output limits. A worker accepts these
  steps only with `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token. No rebuild, no redeploy.

All three languages share one job API, so a job can be prototyped dynamically and have a hot path
rewritten as a Rust `#[task]` without changing the driver script.

## Where to Find More

- **Architecture** — `docs/src/content/docs/architecture/` (overview, execution model, execution
  matrix, shuffle) and `docs/src/content/docs/release-notes.md` (what the release contains and
  its known limits).
- **Per-feature guides** — `docs/src/content/docs/guides/` (SQL, streaming, structured streaming,
  graph, configuration, deployment, Kubernetes, `pi-atomic`, troubleshooting) and
  `concepts/rdd-api.md`.
- **What runs where** — `docs/src/content/docs/architecture/execution-matrix.md`.
- **Implementation history and per-change detail** — `CHANGELOG.md`.
- **SQL** — `atomic-sql` wraps DataFusion (`AtomicSqlContext`, `RddTableProvider`); Arrow
  `RecordBatch` is the row format. No custom optimizer rules are added; distributed execution adds
  only the two exchange nodes `StageWriterExec` and `StageReaderExec`. `sql_distributed` runs a
  query as stages on workers: scans and partial aggregates read files on the workers, and only
  the final stage's rows return to the driver. `register_rdd` and cached tables are scanned on
  the workers that hold their partitions. `sql()` and `register_rdd_on_driver` tables run on the
  driver.
- **Graph** — built-in algorithms: PageRank, ShortestPath (Pregel), StronglyConnectedComponent
  (color propagation), LabelPropagation, TriangleCount, ConnectedComponent.
- **Docs site** — `cd docs && npm install && npm run dev` (Node.js 22.23.4 or newer). JS API reference is generated by
  TypeDoc from `crates/atomic-js/index.d.ts`.
