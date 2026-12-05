# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased] — Beta Hardening

### Added

- Aggregate and window UDFs by name: `register_aggregate_udf!` and `register_window_udf!` sit
  next to `register_scalar_udf!`, resolve through the same registry and join the registry
  fingerprint (`sql_udaf::<name>`, `sql_udwf::<name>`), and the plan codec encodes them by
  name. An aggregate's partial state columns cross the shuffle as Arrow and the final stage
  merges them; a three-field-state aggregate is tested through the splitter, the codec, the
  in-process runner and a two-worker cluster against plain DataFusion. `UdfError` now carries
  the kind of function that failed to resolve.
- Script UDFs: `AtomicSqlContext::register_script_udf(ScriptUdfSpec { name, language, source,
  arg_types, return_type, volatility })` defines a scalar function in Python or JavaScript. The
  plan carries the source and signature (a one-byte-tagged UDF reference, distinct from by-name
  references) and a worker rebuilds the function and runs it once per Arrow batch in the
  sandbox under the sandbox limits and audit log. A worker runs it only when code shipping is
  enabled and an auth token is set, and otherwise fails the plan with the typed
  `code_shipping_disabled` / `code_shipping_no_token` error (`AtomicSqlError::CodeShippingDisabled`).
  Script UDFs are not part of the registry fingerprint. Type mapping, function contracts and
  limits are in the SQL guide. `atomic-sql` has a new `js` feature (V8); `atomic-js` and the
  integration binary enable it.
- `SqlContext.registerScriptUdf` and `dryRunScriptUdf` in `@atomic-compute/js`, and
  `register_script_udf` and `dry_run_script_udf` in `atomic-compute` (Python), with the typed
  `script_udf` and `code_shipping_disabled` error kinds (`SqlScriptUdfError`,
  `SqlCodeShippingError` in Python).
- `atomic_define_udf` in `pi-atomic`: validates in the sandbox, dry-runs optional sample calls,
  registers the function so `atomic_sql` can call it, behind the `ATOMIC_MCP_AGENT_CODE` switch,
  with `ATOMIC_MCP_MAX_UDFS` (default 32) and a 64 KiB source limit.
- `SandboxOp::Apply`, a batch entry point that calls a function with each row's elements as
  positional arguments; it is not accepted from user input. `LocalCluster::start_with_env`
  starts test workers with extra environment variables.

### Security

- Workers read no more than a 4 KiB `Auth` frame from a peer before the token is checked,
  and drop a connection whose first frame is anything else. The shutdown signal port,
  the shuffle server and the worker-registration endpoint require the same token. Token
  comparison is constant time.
- Every transport frame length is checked against a cap before allocation: 64 MiB by
  default, `ATOMIC_MAX_FRAME_LEN` to change it. A frame header must arrive within 30
  seconds. A malformed frame is answered with an `Error` frame and ends only that
  connection.
- The registry fingerprint check now refuses a mismatched worker at registration, and a
  worker with fingerprint 0 unless `allow_unversioned_workers` / `ATOMIC_ALLOW_UNVERSIONED_WORKERS`
  is set. Hand-registered and built-in tasks contribute a version-derived hash, and two
  different functions registered under one task name panic at startup.
- The map-output server limits request size and header time, and answers `504` instead of
  holding a connection when a registered shuffle never receives locations
  (`ATOMIC_MAP_OUTPUT_WAIT_SECS`).
- `atomic ship --sha256` pins the binary hash; `atomic submit` without `--workers` refuses
  a rebuilt binary whose hash differs from `.atomic/cluster.toml`. `atomic-bootstrap`
  requires `ATOMIC_FETCH_SHA256` and installs nothing on a mismatch.
- `atomic stop` sends the auth token with the shutdown signal.
- `atomic-k8s` reads the auth token from a Secret (`ATOMIC_K8S_AUTH_SECRET`) and mounts an
  optional TLS Secret into driver and worker pods. The Helm chart creates the token
  Secret, runs pods as non-root with a read-only root filesystem and no capabilities, and
  adds a `NetworkPolicy` and a `PodDisruptionBudget`. The default image is a distroless
  non-root image.
- `SECURITY.md` has a threat model and the beta version policy.
- Mutual TLS now covers every connection in a cluster, not only shuffle: the driver dials
  workers over TLS for task dispatch, the capability handshake and the heartbeat probe; the
  worker signal port (`Context::stop()` and `atomic stop`), the map-output tracker and the
  worker-registration endpoint require TLS too. Servers require a client certificate signed
  by the cluster CA; clients verify the server certificate against the CA and the address
  they dial, or the shared name in the new `ATOMIC_TLS_SERVER_NAME`. Once TLS is configured
  nothing falls back to plaintext: a plaintext peer, an `http://` shuffle URI, or a peer that
  requires TLS when this process has none fails with a typed `TlsError`, and no task or
  token is sent before the handshake.
- Fixed the worker's task port being served with the CA certificate as its own certificate
  when `ATOMIC_TLS_*` was set. The shuffle server's startup status check now uses TLS and the
  cluster token like any other client.
- `Config::local()`, `Config::distributed_driver()`, `Config::worker()` and
  `Config::from_env()` all read `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT`, `ATOMIC_TLS_KEY` and
  `ATOMIC_TLS_SERVER_NAME`, so `AtomicApp::build()` honours them (it ignored them before, so
  the Helm chart's `tls.enabled` had no effect on the Rust app image). `Config::validate()`
  rejects a partial set, an unreadable or mismatched certificate, and a server name without
  the paths; `start_worker` now validates. `atomic stop` takes `--tls-ca-cert`, `--tls-cert`,
  `--tls-key` and `--tls-server-name`.
- The Helm chart sets the TLS environment for the driver and every worker, adds
  `tls.serverName`, passes it to per-job pods, and uses a task-port startup probe when the
  token or TLS is on. The chart's `ATOMIC_SHUFFLE_PORT` is now `ATOMIC_SHUFFLE_SERVICE_PORT`,
  which `Config` reads.
- `scripts/gen_test_certs.sh` creates a CA and per-node certificates for a test cluster.

### Correctness

- Wire schema 2: ids and counts on the wire are fixed 64-bit integers (`WireUsize`);
  schema 1 truncated values above `u32::MAX`. A decoder rejects an envelope with another
  schema version.
- A `_task` pipeline is an RDD node (`StagedRdd`), so any transform composes after
  `map_task`, `filter_task`, `flat_map_task` and `map_partitions_task`. A transform that
  cannot run on workers reads the plan's result on the driver.
- A failure raised while a transform builds its RDD (for example `sort_by_key` sampling)
  surfaces from the first action as a `DataError` (`FailedRdd`).
- Partitioners report a wrong key type or undecodable range bounds as an error that fails
  the task, instead of misrouting rows.
- Accumulator `add` calls in one task each contribute their delta. `Broadcast::try_value`
  and `try_add` return errors where `value` and `add` panic.
- `TaskAction::Collect` applies the task function like `Map`.
- A windowed DStream that reaches back past the first batch no longer repeats batch 0.
- Graph algorithms return `GraphResult`; a failed job stops the algorithm with `GraphError`
  instead of reading as "no messages, converged". Python and Node.js raise it as an
  exception.
- `DirectKafkaBatchRdd` implements `get_rdd` and `get_rdd_base` instead of
  `unimplemented!()`.

### Reliability

- A task that panics fails that task only; the worker keeps its shuffle outputs and cache.
- `Config.max_task_failures` (`ATOMIC_MAX_TASK_FAILURES`, default 4) is one failure budget
  per `(stage, partition)`, shared by task retries and stage resubmits. A partition that
  spends it fails the job with `MaxTaskFailures`.
- `Config.job_timeout` (`ATOMIC_JOB_TIMEOUT_SECS`) bounds one job and fails it with
  `JobTimeout`. `Context::cancel_job` ends a job with `Cancelled` and drops its queued
  and in-flight dispatches.
- Task dispatch and scheduler timers run on a dedicated runtime, so a round trip does not
  need the caller's runtime to be driven.
- Lost map outputs are tracked per map id, so a lost output is recomputed on a live worker;
  a loss that cannot be recovered fails the job with `JobAborted`.
- A stale `unregister_map_output` no longer erases a newer registration of the same map id
  (the comparison and the clear are one step), and `register_shuffle` no longer resets
  outputs registered between its check and its insert. A `loom` model found the first.
- A second result for an output partition is counted once, whichever thread delivers it.
- The environment lock in `atomic-data` no longer poisons.
- `atomic-utils` samplers have fallible constructors (`try_new`) and reject NaN and
  out-of-range fractions at construction.
- The driver keeps connections to each worker's task port and reuses them for later
  tasks (up to 64 idle per worker, 30 seconds), and shuffle fetches and map-output lookups
  reuse HTTP keep-alive connections. A worker serves any number of requests on one
  connection, holds no execution slot while it is idle, closes it after 60 seconds idle,
  and survives an `accept` error. An unpaced loop of tiny jobs used to leave tens of
  thousands of sockets in `TIME_WAIT`, ran out of ephemeral ports, and removed healthy
  workers from the pool (27,800 `TIME_WAIT` sockets and 16 failed jobs in a 3-minute unpaced
  soak); with the change the same run keeps the soak's own `TIME_WAIT` sockets under 50.
- Running out of local ports, descriptors or socket buffers is told apart from a peer
  failure: it never counts toward removing a worker, a dial backs off and retries, and a
  shortage that persists surfaces as `SchedulerError::LocalResourceExhausted` (or
  `ShuffleError::LocalResourceExhausted` on a fetch). `Context::registered_workers`
  lists the workers a driver still dispatches to.
- Local jobs no longer stall once a long-lived caller has run a few hundred of them. The
  scheduler's event loop runs under `futures::executor::block_on`, inside the caller's
  Tokio `block_on`, so Tokio's per-poll budget was never refreshed and every timer in the
  loop answered `Pending` and woke itself at once. The loop now runs unconstrained.

### Streaming

- `atomic-structured` commits each batch through one protocol: stage state, write the sink
  under the batch id, then write `commit.bin` (batch id, source offsets, state) by
  temporary file, sync and rename. A damaged record is `StructuredError::Checkpoint`.
- `MemorySink` and `FileSink` replace output by batch id, so a replayed batch is written
  once. `KafkaSink` is at-least-once; `KafkaSink::transactional` with `KafkaSource`
  commits offsets and output in one transaction.
- Stateless, windowed and distributed windowed queries support checkpoints. The session,
  join, deduplication and map-groups queries return `StructuredError::CheckpointUnsupported`
  when a checkpoint directory is set.
- The distributed windowed engine's shards apply a batch id at most once and persist their
  state to `shard-<id>.bin`.
- Sources report and restore their position: `QueueSource`, `RateSource` and
  `FileStreamSource`.
- `StreamingContext` checkpoints record batch timing only; the type documentation says so.

### Chained shuffles on workers

- A shuffle whose input is the reduce side of an earlier shuffle no longer encodes that input
  on the driver. `ShuffleDependency` takes a `ShuffleInput`: the parent RDD, rows the driver
  encoded, or a `DeferredInput` that the scheduler resolves when the stage dispatches. The map
  tasks of stage `k + 1` are `ShuffleReduce(k)`, the `_task` steps in between and `ShuffleMap(k + 1)`,
  one task per reduce partition of `k`, so every stage of a chain of registered tasks runs on
  workers and only the final action's result returns to the driver.
- Reduce kinds that run on workers, in addition to merge and group: passthrough
  (`partition_by_named`), sort (`sort_by_key`, `sort_by_task`, `repartition_and_sort`, with
  `register_sort_shuffle_map!`), the two-input join (`join`, `left_outer_join`,
  `right_outer_join`, `full_outer_join`, `cogroup`, `subtract_by_key`, with the new
  `register_join!(K, V, W)`), and the keyed set operations (`distinct`, `subtract`,
  `intersection`, with `register_shuffle_map!(T, ())`). `count_by_value` counts each partition
  on its worker. Closure reducers (`reduce_by_key`, `combine_by_key`, an unnamed
  `partition_by`, the closure `sort_by`) stay on the driver.
- Wire schema 6. `ShuffleReducePayload` carries the extra inputs of a join (`others`);
  `ReduceKind` gains `Passthrough`, `Sort`, `Keys` and `Join(JoinKind)`. The golden bytes in
  `crates/atomic-data/tests/wire_golden.rs` were regenerated for the new layout.
- A sort samples its keys on the workers when a `_task` pipeline or an earlier shuffle feeds
  it; only the sampled keys reach the driver.
- A map task that reads a lost output of an earlier shuffle no longer fails its stage. The
  scheduler reruns the lost map tasks from the recipe it recorded for that shuffle, which
  repeats down the chain when those tasks read lost outputs too, then runs the reader again.
  A lost output reruns once however many readers failed on it.
  `Context::map_stage_stats()` and `lost_map_servers()` report tasks, dispatches and reruns.
- `atomic_data::shuffle::traffic` counts the bytes of shuffle data a process decodes and
  encodes. A job whose shuffles all run on workers leaves both counters at zero on the driver.
- `partition_by` and `partition_by_named` keep every row; they merged rows with equal keys
  before.
- `subtract_by_key` requires `V: WireSerde`.

### Distributed SQL

- `AtomicSqlContext::sql_distributed` runs a query as stages of tasks on the workers of a
  distributed `Context`. The driver splits the physical plan with `StageSplitter` and
  serializes each stage with `AtomicPhysicalCodec` (`datafusion-proto` bytes, the one non-rkyv
  payload, carried inside the rkyv envelope). `EngineAction::SqlStage` and `SqlStagePayload` are
  new; wire schema 4. Scans read their own files on the workers, one task per file group;
  partial aggregates, joins, sorts and windows run there; only the final stage's rows return to
  the driver. A context without workers runs the staged plan on the driver.
- Stage output is stored in the producing worker's shuffle cache under `(shuffle id, task,
  bucket)` as Arrow IPC frames and served by the existing `ShuffleManager`. The new
  `ShuffleFetcher::fetch_buckets_at` reads raw buckets with late-bound locations. Every task
  stores every bucket, so a missing key is a lost output, never an empty bucket.
- `DistributedScheduler::run_sql_job` schedules the stage graph through the existing dispatch
  path: capacity, transport retries, capability checks, `job_timeout`, `cancel_job`. A task that
  cannot read an upstream output fails with `FetchFailed`; the scheduler reruns only the lost
  upstream tasks (every output of that stage on the dead server, once) and then the reader.
  `SqlStageStats` reports tasks, dispatches, reruns, workers and bytes returned to the driver
  per stage; `set_sql_observer` reports stage start and finish.
- Per-task limits from `QueryLimits`: memory pool with spill, wall-clock timeout, result row
  cap. Failures are typed (`SqlFailure`, `SchedulerError::SqlTask`, `AtomicSqlError`) and never
  take a worker down. A worker stops a running stage task when the driver closes its
  connection (job cancelled, timed out or driver died).
- A query over a driver-only RDD table (`register_rdd_on_driver`) fails `sql_distributed` with
  `AtomicSqlError::DriverOnly`; `sql()` still runs it on the driver. Workers refuse write nodes.
- `atomic-sql` registers the `SqlStage` handler as a task, so a binary without `atomic-sql` has
  a different registry fingerprint and receives no SQL stage.
- Tests: scheduler tests over scripted workers, worker-handler tests over an in-memory store,
  and real-process cluster tests that run the 62-query TPC-H-shaped corpus over Parquet files
  with 1, 2 and 3 workers and compare every result with plain DataFusion, plus fault tests
  (worker killed after the map stage, mid-reduce and during a fetch; all workers killed; worker
  restarted empty; memory bomb; row cap; cancellation; timeout; driver killed).

- `SqlContext.sqlDistributed(sql, { memoryBytes, maxRows, timeoutMs })` and `explainStages` in
  `@atomic-compute/js`, and `SqlContext.sql_distributed(...)` and `explain_stages` in `atomic-py`,
  run distributed SQL from Node and Python over the `Context` passed to `SqlContext(context)`.
  They always apply the read-only options (`atomic_sql::read_only_options`, now shared with
  `queryReadOnly`), enforce the limits per call, and fail with a typed kind (`memory_limit`,
  `row_limit`, `timeout`, `driver_only`, `unsupported`, `not_allowed`, ...): `error.kind` and
  `error.code` in JavaScript, `SqlError` subclasses in Python. `AtomicSqlContext` gains
  `sql_distributed_with`, `explain_stages_with` and `AtomicSqlError::kind()`.
- `register_scalar_udf!` registers a scalar UDF at compile time so a distributed plan can name
  it; each worker builds it from its own binary. The registration is a `sql_udf::<name>` task
  entry, so it is part of `REGISTRY_FINGERPRINT` and a worker without it is refused at
  registration. `atomic_compute::registry::fingerprint_of` exposes the fold. Aggregate, window,
  Python and JavaScript UDFs are not shipped.
- Without workers, `sql_distributed` now enforces the timeout and memory limit on the
  in-process run too.
- RDD tables run on the workers. `TableScanExec` is a serializable scan leaf (table id, schema,
  partition count, projection, source kind) that reads partition `i` through a `TableSource`
  installed in the task's session, as `StageReaderExec` reads through a `StageInput`.
  `register_rdd` on a distributed context stores each partition in a worker's partition cache
  with the engine's `Cache` step; `sql_distributed` scans it with one task per partition,
  pinned to the holder. A partition a worker lost fails the scan with a typed `TableMiss`;
  the scheduler recomputes it from the RDD lineage and retries the scan.
  `register_rdd_on_driver` keeps the driver-only table, which `sql_distributed` still refuses
  with `DriverOnly`. Without workers the same plan runs in process.
- `register_cached_table(name, sql)` and `register_cached_dataframe` run a query as stages whose
  final stage stores each task's output on the worker that ran it (`SqlJobStage::persist`) and
  returns nothing to the driver. Later queries scan the table pinned to its holders. A lost
  partition is rebuilt by rerunning its producing task from the stored plan
  (`SqlJob::final_tasks`). `drop_cached_table`, `deregister_table` and dropping the context free
  the worker storage through a `table_op` task to each holder. Tables are not tied to a job and
  nothing cleans them up when a context dies without dropping; a worker restart loses them.
  `table_locations(name)` reports the holder of each partition.
- `register_object_store("s3://bucket", ObjectStoreSpec)` registers an S3-compatible store on
  the driver and in every stage plan. The plan bytes are now a prost `StageBlob` (stores,
  declared tables, plan); the rkyv wire types are unchanged. Workers build the store from the
  spec and their own environment (`AmazonS3Builder::from_env()`), so no credential is in a spec,
  a plan or an error. `ObjectStoreSpec::Local` runs the same path without S3 and is accepted
  only with `ATOMIC_ALLOW_LOCAL_STORE_SPEC=1`. Unknown schemes fail with a typed error.
- Atomic TLS configurations now name their crypto provider (`atomic_data::tls::crypto_provider`,
  aws-lc-rs) instead of relying on rustls feature selection, because the S3 client enables a
  second provider.
- Tests: scheduler tests over scripted workers for pinning, miss recovery and persisted
  stages; in-process tests of RDD and cached tables against plain DataFusion; real-process
  cluster tests (`tests/test_sql_tables.rs`) for RDD tables on 1, 2 and 3 workers with placement
  checks, a killed and a restarted worker, cached tables, dropping, and the `Local` store spec.
  An S3 test against MinIO runs when `ATOMIC_TEST_S3_*` is set.

### Mixed-architecture clusters

- SQL stage writers assign hash buckets with a fixed hash (`atomic-sql`,
  `stages/stable_hash.rs`) instead of DataFusion's `BatchPartitioner`. DataFusion's hash is not a
  cross-build contract: its algorithm changes between releases, and earlier releases used a
  hasher that picks its algorithm from CPU features. With the DataFusion 54.2 in `Cargo.lock`
  the fixed-seed hashes of sample values were identical on aarch64 and x86_64
  (`dump_datafusion_hashes` in `tests/stable_hash_bench.rs`), so no wrong result was reproduced;
  the change makes the property a tested contract. The new hash covers integers, floats (NaN and
  `-0.0` canonical), booleans, strings, binary, dates, timestamps, durations, intervals,
  decimals, dictionaries, structs, lists and maps; a union or run-end encoded key is refused by
  the splitter. On 1M rows the hash costs about 1.8x to 2.5x DataFusion's and the whole routing
  step (hash plus gathering each bucket's rows) 1.9x to 2.5x: 2.9 ns per row for one integer
  key, 13.9 ns for an integer and a string key (`tests/stable_hash_bench.rs`). The splitter checks that the inputs of a partitioned join,
  sort-merge join and interleave have equal bucket counts.
- Tests: golden vectors for the hash, the RDD partition ids and the wire bytes, plus an
  independent scalar reference compared with the vectorized hash over random arrays of every
  type. The vectors also pass on x86_64 (run under Rosetta on an arm64 Mac). The SQL cluster
  corpus ran with an arm64 driver and x86_64 workers, and the reverse, on one Mac
  (`test_mixed_workers`, `test_mixed_driver`). No cluster of separate aarch64 and x86_64
  machines has been run.
- RDD hash partition ids are unchanged: `FxHasher` over `Hash` is already identical on every
  64-bit little-endian target. `hash_partition` is now the one function behind driver and
  worker bucketing.
- rkyv features are pinned (`little_endian`, `pointer_width_32`, `aligned`) with golden bytes
  for sample envelopes. `atomic-data` refuses to compile on big-endian or non-64-bit targets.
- Wire schema 5: `WorkerCapabilities` carries a `PlatformInfo` (`target_arch`, `target_os`,
  `endian`, `pointer_width`, `atomic_version`, `datafusion_version`, `arrow_version`,
  `wire_schema_version`). `register_worker`, and so `POST /register`, refuses a worker whose
  endianness, pointer width, wire schema, `atomic`, DataFusion or Arrow version differs
  (`SchedulerError::IncompatiblePlatform`, naming the field), and a worker that reports no
  platform unless `allow_unversioned_workers` is set. A different architecture or operating
  system is accepted and logged at info level. The `/register` conflict response now includes
  the reason.
- Docs: the statement that the driver and workers must share an architecture is replaced by
  these rules in the deployment, Kubernetes, troubleshooting and CLI pages.

### Deploy

- `deploy/Dockerfile` builds with Rust 1.90 and runs as a non-root user; the new
  `deploy/Dockerfile.worker` builds the generic worker image with Python and V8. Both
  have `.dockerignore` files.
- The Helm chart gains an auth-token Secret, `networkPolicy`, `podDisruptionBudget`,
  TLS Secret mounting, `podSecurityContext` and `securityContext`, readiness checks on
  allocated pods, and `driver.args` defaults for `worker.enabled=false`.
- `atomic submit-k8s` takes `--auth-secret`, `--auth-secret-key` and `--tls-secret`, and
  pins the default bootstrap image to the CLI version.
- `atomic stop` shuts workers down through their signal port.
- `atomic submit --bin` selects the binary when the output directory holds several.

### MCP

- `pi-atomic` configuration is validated at startup (`config.ts`): data roots, HTTP host,
  token, allowed hosts and origins, limits.
- SQL is read-only: a statement check in the server plus `sqlReadOnly` and `queryReadOnly`
  in `@atomic-compute/js`, which enforce DataFusion read-only options, a row cap and a
  timeout.
- File access is confined to data roots (`realpath`, symlinks, URLs and globs refused).
- The HTTP transport binds to loopback by default, checks Host and Origin, supports a
  bearer token, limits sessions, and refuses a non-loopback bind without a token and a
  Host allow-list.
- Tasks run in a child process with a timeout; handles have a TTL and a byte budget.
- `ATOMIC_MCP_CLUSTER` configures distributed execution.
- `ATOMIC_MCP_SQL_DISTRIBUTED=1` (off by default, beta) runs `atomic_sql` as stages on the
  cluster, and the result states which `path` ran with the stage headers and per-stage task
  counts. `ATOMIC_MCP_SQL_TASK_MEMORY_BYTES` sets each stage task's memory pool. `atomic_explain`
  gains a `stages` plan and no longer declares a schema default for `stage`; its default is
  `stages` with distributed SQL on and `optimized` otherwise.
- Relational tasks `atomic_reduce_by_key` and `atomic_join`.

### Testing

- New crate `atomic-simtest` (dev-only): scripted fake workers, a fault-injecting TCP
  proxy, a shuffle stub, a sequential oracle, `proptest` pipeline generation,
  `LocalCluster` with kill, freeze and restart, and `ATOMIC_SIM_SEED` replay.
- New root tests for frame limits and auth, scheduler faults, shuffle fetch faults and
  recovery, task panics, wire mutation, registry integrity and duplicates, staged
  composition and errors, failed jobs, and differential pipelines against the oracle.
- `fuzz/` holds `cargo-fuzz` targets for the transport header, frame reader, and the
  task, result and capability envelopes.
- `atomic-runtime-macros` has expansion tests and `trybuild` compile-fail tests.
- `atomic-structured` has crash-recovery tests with injected crash points.
- `pi-atomic` has vitest suites for config, data roots, handles, HTTP, security, wire
  tasks, tool contracts, and the native engine.
- CI runs on push and pull request, with separate format, clippy, Python, Node.js,
  `pi-atomic`, distributed and forbidden-term jobs.
- New `soak` binary in `atomic-simtest`: random pipelines against a real worker cluster
  while a seeded chaos driver kills, restarts and freezes workers, with an oracle check on
  every result, a hang limit, and RSS, descriptor and thread growth analysis. It writes a
  CSV, a JSON summary and replay files, and `soak --replay` reruns a failing pipeline.
  `soak --smoke` is a one-minute run for CI.
- `loom` models of the map output tracker slots and fetch marks, the in-flight slot
  accounting and the completed-partition set (`RUSTFLAGS="--cfg atomic_loom" cargo test
  --release -p atomic-data -p atomic-scheduler --lib loom_`).
- `.github/workflows/nightly.yml` runs the differential pipelines at 50,000 local and 1,000
  distributed cases, fault simulation over 1,000 seeds, every ignored real-process test,
  the fuzz targets for 10 minutes each, the loom models, a one-hour soak, the Kafka feature
  tests, and the Python and JavaScript suites. `.github/workflows/release-gate.yml` runs
  the nightly set and a six-hour soak on version tags.

### Removed

- Workspace dependencies that nothing used (`tracing`, `rmp-serde`, `rayon`, `petgraph`,
  `bit-set`, `anyhow`, `regex`, `parquet`, and others) and the `atomic-streaming` `rdd`
  module.
- Documentation of speculative execution, `Config::builder()`, and the `tls` and `s3`
  build features, none of which the code provides.
- References to other engines in READMEs, manifests, examples and this changelog.

### Documentation

- New pages: Execution Matrix, Structured Streaming, Kubernetes, `pi-atomic`,
  Troubleshooting. The configuration reference lists every environment variable and
  `Config` field. SQL, graph and streaming pages state what runs on the driver.

---

## [Unreleased] — Dead-Code Audit Cleanup, Distributed `mapWithState`

### Removed: `atomic-nlq` crate

Deleted the whole `atomic-nlq` crate — the coordinator-level agentic loop
(`LlmPlanner`/`AgentLoop`/`WorkflowExecutor`/`ToolRegistry`) and the LLM-native
DataFusion operators (`llm_filter`/`llm_map`/`embed`/`vector_search`). Atomic's
core product does not own an agentic layer; that job moves to an external MCP
plugin that lets Pi/Claude Code drive Atomic directly.

- **Breaking change**: `PyNlqContext` (`atomic-py`) and `JsNlqContext` /
  `NlqContextOptions` (`atomic-js`) are gone, along with their exports.
- Removed `examples/nlq`, `examples/nlq_demo`, `examples/agent_workflow_dag`,
  and the `docs/.../guides/nlq.md` guide.

### Added: `packages/pi-atomic` MCP server

New Node/TS package exposing Atomic's distributed compute as MCP tools, so an external
agent (Pi/Claude Code) drives the engine directly and supplies the planning loop Atomic
no longer ships.

- Fixed tools: `atomic_register_source`, `atomic_sql` (returns a handle plus a row
  preview), `atomic_collect_handle` (paged read-back).
- `registerTask()` turns a user-authored TypeScript task function into its own MCP tool,
  named and described by its spec. The function runs its own map-reduce through the
  `@atomic-compute/js` RDD API; the plugin only exposes it.
- A task can declare `handleArgs` to consume a handle produced by an earlier tool —
  `atomic_sql` or another task — so chained results stay server-side and only the handle
  crosses the model's context.
- Query-inspection tools so an agent can read a query's analyzed,
  optimized, and physical plans, its result schema, and its source tables without running
  it: `atomic_explain`, `atomic_plan_tables`, `atomic_estimate_size`, `atomic_query_schema`,
  `atomic_list_tables`, `atomic_table_schema`, `atomic_read_head`, `atomic_version`.
  `atomic_sql` now also returns the result schema.
- Size estimates come from `physical_plan_with_stats`, which reports row counts for Parquet
  and nothing for CSV/JSON, and DataFusion's `ANALYZE TABLE` is parsed but unimplemented —
  so `atomic_estimate_size` returns `rows`/`bytes` as `number | null`, `null` meaning
  unavailable rather than zero.
- ​Catalog and database introspection do not map: Atomic's SQL context is a flat table
  namespace, and DataFusion's `information_schema` is disabled in its `SessionConfig`, so
  `SHOW TABLES` fails too.
- stdio by default; `ATOMIC_TRANSPORT=http` serves Streamable HTTP on `ATOMIC_HTTP_PORT`.
- Distributed execution comes from `Context::from_env()` (`ATOMIC_DEPLOYMENT_MODE`,
  `~/hosts.conf`), so it needs no plugin-side configuration.

### New feature: distributed `mapWithState`

`PairDStreamFunctions::map_with_state` now shards per-key state across the cluster via
the same `EngineAction::MergeState` / `WORKER_STATE_STORE` mechanism `atomic-structured`
uses for windowed/session state, instead of the old fully driver-local implementation.

- **`MapWithStateTask<K, V, S, M>`** (new trait, `atomic-streaming::dstream::map_with_state`)
  replaces the old `Fn(&K, &[V], Option<S>) -> (Option<M>, Option<S>)` closure parameter —
  Atomic never ships raw closures to workers, so the per-key mapping logic is now a
  compile-time registered task (`register_map_with_state!`), the same convention as
  `#[task]`.
- **`StateSpec::initial_state(rdd)`** and **`.num_partitions(n)`** are wired up: initial
  state seeds each shard on the first batch that runs; `num_partitions` sets the shard
  count (default 1). Both were previously accepted and silently discarded.
- Per-shard state persists worker-side in `WORKER_STATE_STORE`, transparently local or
  distributed via `Context::dispatch_pipeline` — the same call path atomic-structured's
  `DistributedStateEngine` uses, so no `is_distributed()` branch is needed here either.
- **Breaking change**: `map_with_state`'s signature changed from a closure parameter to
  a `T: MapWithStateTask<K, V, S, M>` instance. The only in-tree caller (a test) was
  updated.

### Repo-wide dead-code audit and cleanup (ponytail)

Four-phase removal of confirmed-dead code and duplicated logic found by a full-workspace
audit, plus the `atomic-py::socket_text_stream` stub fix:

- Removed: unused `ConfigBuilder`/`ConfigKey`, the superseded `io/local_file` reader
  subsystem, the never-wired `AgentStep` engine action and its per-partition agent
  runner (superseded by the coordinator-level `WorkflowExecutor` DSL), the unused
  `atomic-streaming` Receiver/BlockGenerator/WriteAheadLog/`ReceiverTracker` framework
  (superseded by `DistributedSource`'s driver-authoritative re-plan recovery),
  `EventLoop`/`RecurringTimer`/`RateEstimator` stubs, and the unused `LiveListenerBus`
  job-event bus in `atomic-scheduler`.
- Replaced the hand-rolled `AtomicTableProvider`/`AtomicScanExec` (atomic-sql) with
  DataFusion's own `MemTable`. `variance()`/`stdev()` (atomic-compute) now delegate to
  `stats()`'s single-pass accumulator instead of running a separate distributed pass.
- Deduplicated repeated sort/comparator logic in `atomic-py`/`atomic-js`'s RDD bindings,
  the `is_bool_type`/`is_vec_type`/body-hash boilerplate in `atomic-runtime-macros`, and
  the LLM-client retry-backoff logic in `atomic-nlq`. `atomic-js`'s PageRank now
  delegates to `atomic-graph` instead of a duplicate hand-rolled implementation.
- **`atomic-py::socket_text_stream`** — was a stub that discarded `host`/`port` and
  always returned an empty batch. Now spawns a background `TcpStream` reader (mirroring
  `atomic_streaming::dstream::input::SocketInputDStream`'s pattern) and buffers lines
  into each batch.
- Also removed 8 unused Cargo dependencies and ~15 dead internal items (unused traits,
  test-only dead code, duplicate free functions) across `atomic-data`, `atomic-utils`,
  `atomic-scheduler`, `atomic-sql`, `atomic-structured`, and `atomic-nlq`.

---

## [Unreleased] — K8s, Structured Streaming, Kafka, Distributed Cache, Distributed Correctness, Distributed Streaming Sources, Task Safety

### New feature: per-job Kubernetes worker allocation

Different jobs can now request different resources. `Context::with_workers(profile, |sc| …)`
provisions workers dedicated to one job, runs it pinned to exactly those workers, and releases
them on completion.

- **`ResourceProfile`** (`atomic-scheduler`) — per-job worker shape: count, CPU/memory
  requests+limits, extended resources (e.g. `nvidia.com/gpu`), `nodeSelector`, affinity,
  tolerations, env, labels.
- **`WorkerAllocator`** trait + **`StaticAllocator`** (default, scopes over the existing pool;
  behavior unchanged) + **`KubeWorkerAllocator`** (new crate **`atomic-k8s`**, behind the
  `atomic-compute` `k8s` feature) which creates/awaits/deletes pods via `kube-rs`.
- **Dedicated isolation** via `DistributedScheduler::scoped_to(endpoints)` — a scheduler view
  with a private placement queue; all existing placement/shuffle/cache code restricts to the
  job's workers with no changes.
- **Config**: `allocator` (`ATOMIC_ALLOCATOR` = `static` | `kube`) + `KubeAllocatorConfig`
  (`ATOMIC_K8S_*`). **Helm**: `allocator: kube` adds a driver pod-management `Role`/`RoleBinding`,
  downward-API `POD_NAME`/`POD_UID` for `OwnerReference` GC, and `worker.enabled: false` to drop
  the standing StatefulSet/HPA.

### New crate: `atomic-structured`

Continuous SQL/DataFrame queries on the micro-batch
loop. Three delivery phases:

- **4a (stateless)** — per-batch SQL transform over an `input` table. Zero state
  carryover between batches. `OutputMode::Append`.
- **4b (windowed)** — tumbling event-time windows with watermark + late-data drop.
  Mergeable aggregates (`count`, `sum`, `min`, `max`, `avg`). `OutputMode::Append`
  for finalized windows and `OutputMode::Update` for partial updates.
- **4c (complete + Kafka + recovery)** — `OutputMode::Complete` emits the full state
  table every batch. Kafka source/sink (`kafka` feature). Checkpoint + recovery: the
  state store is serialized with bincode and written atomically after each batch;
  `StreamingQuery::restore(dir)` replays it on restart.

**Sinks:** `MemorySink` (test), `ConsoleSink` (stdout), `FileSink` (Parquet per
batch), `KafkaSink` (`kafka` feature).

**Sources:** `QueueSource` (test), `KafkaSource` (`kafka` feature).

**State store** — bincode-serialized `BTreeMap<group_key, aggregate_cells>` written
to `{checkpoint_dir}/state.bin` on each batch; loaded on recovery.

**Windows beyond tumbling:**

- **Sliding windows** — `WindowedBuilder::slide(step)` (`WindowedSpec.slide_ms`). A row
  at `t` fans out to every covering window via an Arrow `take` expansion before the
  `GROUP BY window_start`; `None` slide means tumbling (`slide == size`).
- **Session windows** — `StreamingDataFrame::session_window(col, gap)` →
  `SessionBuilder`. `SessionEngine` keeps per-group sessions with dynamic bounds: an
  event within `gap` extends a session, a bridging event merges two sessions, and a
  session finalizes (and evicts) when `session_end + gap <= watermark`. `Append` emits
  on finalize, `Update` re-emits on every change; `Complete` is rejected (unbounded key
  space).
- **Stream-stream joins** — `StreamingDataFrame::join_stream(right, left_key, right_key,
  JoinType, time_bound)`. `StreamJoinEngine` buffers each side in a watermark-bounded
  store, probes the opposite buffer per batch, and (for outer joins) emits unmatched
  rows once the watermark passes their wait bound. Equi-join without a time bound is
  rejected at plan time to keep state bounded.

### New feature: distributed streaming sources

`atomic-streaming` generalizes the Kafka Direct model into a `DistributedSource` trait
(`dstream/distributed_source.rs`): `plan_batch(batch_time_ms)` returns per-partition
read tasks (offset range / file split) that dispatch to workers as ordinary
`TaskEnvelope`s.

- **`DistributedFileSource`** — a watched directory becomes file-split tasks
  (`TaskAction::ReadFileSplit` + `FileSplitPayload`); `StreamingContext::distributed_file_stream`
  collects the worker blocks into one RDD per batch. The Kafka Direct source is the
  second `DistributedSource` impl.
- **`ReceiverTracker`** now tracks per-batch partition placement and gains a
  `distributed: bool` (it no longer logs "local mode" unconditionally). A partition on a
  dead worker is re-planned next batch — offsets/splits are driver-authoritative, so
  recovery is at-least-once re-dispatch.
- Push/receiver-model sources (custom `Receiver`, socket fan-in) stay driver-local by
  design; only the Direct/pull model distributes.

### New feature: polyglot task serialization safety

Driver-side preflight for the dynamic (Python/JS/TS) task path, turning silent or late
worker failures into typed driver-side errors:

- **`atomic-js`** rejects native/bound functions (`f.toString()` containing
  `[native code]`) at stage time with a clear message, and exposes explicit context
  capture through `*WithContext` ops (`mapWithContext`, `filterWithContext`, …) so
  captured free variables cross the wire instead of becoming `undefined` on the worker.
- **`atomic-py`** round-trips every dispatched task through `cloudpickle.loads` on the
  driver before the job leaves, so a value that pickles but fails to load (open files,
  locks, C-extension handles) fails fast with a typed error instead of an opaque worker
  `PyErr`.

### Change: `atomic-js` is a TypeScript project

The hand-maintained native-binding loader moved to `index.ts`, compiled to
`dist/index.js` (the package `main`). `napi build --no-js` no longer emits a root
`index.js`; the loader supports only the published targets (macOS arm64, Linux
x64/arm64 — glibc and musl).

### New feature: distributed structured-streaming state

The structured-streaming window/join engines previously kept all keyed state in a
single driver-local store. State can now be **sharded across the cluster**:

- **New compute-layer primitive** (reusable, content-agnostic): `TaskAction::MergeState`
  + `StateMergePayload` (`atomic-data`), a worker-resident `WORKER_STATE_STORE`
  (`atomic-data::state_store`), and a `register_state_merge!` / `STATE_MERGE_REGISTRY`
  (`atomic-compute`) that dispatches a named, byte-level state-merge function. The
  data/compute layers carry no streaming types.
- **Sharded engines**: `DistributedStateEngine` (windowed — tumbling + sliding),
  `DistributedSessionEngine`, and `DistributedJoinEngine`. Each batch's partials/events/
  rows route by a stable key hash to a `MergeState` task that merges into the shard's
  persistent state and returns only the cells to emit; the driver assembles the output.
  Append / Update / Complete modes and the watermark are carried per shard.
- **Opt-in API**: `.distributed(num_shards)` on the windowed and session builders, and
  `join_stream(...).distributed(num_shards)` for stream-stream joins.
- **Per-shard checkpoint + recovery**: the `MergeState` handler persists each shard's
  post-merge state under the query's checkpoint dir and reloads a cold shard after a
  restart (verified by a recover-across-restart test).
- The same `dispatch_pipeline` path runs the merge in-process in local mode (shards
  share the process store) and on workers in distributed mode. Each shard is pinned to
  a stable worker (`DistributedScheduler::pin_state_shard`, reusing the cache-locality
  preferred-worker path) so its state stays local across batches; under worker
  add/remove the pin reshuffles and moved shards reload from shared (`s3://`) checkpoint
  storage. Local mode is fully correct and tested.

### New feature: transactional Kafka sink (exactly-once output)

`KafkaSink::transactional(brokers, topic, transactional_id)` configures an
idempotent producer with a stable `transactional.id` and commits each batch as one
Kafka transaction (begin → produce → commit, with abort on a produce error). A
batch's rows become visible to read-committed consumers atomically, and a batch
retried after a crash fences the previous producer instead of double-writing.
`KafkaSink::new` remains the at-least-once mode. The structured-streaming file sink
is already idempotent (deterministic `part-{epoch}.parquet`), verified by the
`recovery_no_double_emit` test. Broker-gated test:
`transactional_sink_commits_atomically` (`--features kafka -- --ignored`).

### New feature: report-back state-shard affinity (autoscaling-robust)

Structured-streaming state shards (`TaskAction::MergeState`) now use the same
report-back pattern as distributed RDD caching: the worker embeds its held
`state_id`s in `TaskResultEnvelope.held_state_ids`; the driver registers them in
`DistributedScheduler::state_locs` (`DashMap<u64, SocketAddrV4>`).
`pin_state_shard` prefers the registered worker over the modulo fallback, so a
shard already in memory on a worker is routed back to that worker every subsequent
batch — no state reload needed on a stable cluster. On worker death,
`remove_worker` calls `invalidate_state_for_worker` to clear stale registrations,
and the modulo fallback then picks a live worker that cold-loads from the per-shard
checkpoint. Three unit tests: `register_state_locs_and_pin_prefers_registered`,
`invalidate_state_for_worker_clears_its_shards`,
`pin_state_shard_falls_back_when_worker_gone`.

### New feature: end-to-end exactly-once Kafka→Kafka delivery

`KafkaSource` now runs with `enable.auto.commit=false` and tracks the consumed
`TopicPartitionList` atomically alongside the row buffer (via `SourceShared` under
one `Mutex`). `pending_offsets()` returns an `OffsetCommit` (TPL +
`ConsumerGroupMetadata`) after each batch. When `QueryRunner::run_batch` detects a
transactional sink and a non-empty `pending_offsets`, it calls
`KafkaSink::add_batch_with_offsets` which runs: begin-transaction → produce rows →
`send_offsets_to_transaction` → commit. Source offsets and output records become
durable in a single broker transaction; a crash between them is impossible.
At-least-once mode (`KafkaSink::new` + `post_batch_commit`) is unchanged.
Broker-gated test: `exactly_once_kafka_to_kafka` (`--features kafka -- --ignored`).

### Performance: bounded reduce-side memory for wide sort-shuffles

The sort-shuffle reduce already merged its output lazily, but it first decoded
**every** fetched run into a `Vec` — O(total reduce-partition bytes) resident.
`ShuffleFetcher::fetch_runs_spilled` now streams each fetched run to an anonymous
temp file, and `SpilledRunIter` decodes it one `(K, V)` at a time into the same
lazy k-way merge. `ShuffledRdd::compute` uses this path once a reduce partition
draws from more than `ATOMIC_REDUCE_SPILL_THRESHOLD_RUNS` map outputs (default 64);
narrow shuffles keep the in-memory path. Peak input memory drops to one run plus
the O(#runs) merge working set. Output is byte-identical (verified by running the
`joins` example through both paths).

### New feature: Kubernetes deployment

- **`deploy/Dockerfile`** — single multi-stage image; one binary handles both driver
  and worker roles (`--worker`/driver mode read at launch).
- **Helm chart** (`deploy/helm/atomic/`) — worker `StatefulSet` + headless `Service`,
  optional driver `Job` or `Deployment`, `ConfigMap` for env vars, optional
  `HorizontalPodAutoscaler`, optional mTLS `Secret`, `/health` + `/metrics` probes.
- **`--workers dns:<svc>:<port>`** — DNS worker discovery. `start_worker_discovery`
  resolves the headless service every 10 s and calls `dynamically_add_worker` so the
  scheduler tracks new pods added by HPA autoscaling.

### New feature: Kafka streaming source/sink

`atomic-streaming` crate gains `KafkaInputDStream` (`kafka` feature, vendored
librdkafka). `StreamingContext::kafka_stream(brokers, group_id, topics)` returns a
`DStream<String>` over Kafka topics at-least-once; the structured crate's `KafkaSource`
and `KafkaSink` add Arrow-typed integration for Structured Streaming.

### New feature: distributed RDD caching + locality scheduling

A distributed `.cache()` / `.persist()` now actually pins partition bytes on workers:

- **`TaskAction::Cache { rdd_id }`** — terminal pipeline op; the worker stores the
  output bytes in `WORKER_PARTITION_CACHE` (process-global LRU `DashMap`) and reports
  `(rdd_id, partition)` in `TaskResultEnvelope.cached_partitions`.
- **`plan_cache_dispatch`** — pure decision function on the driver; when all partitions
  of a source `CachedRdd` are in `Mutators.cache_locs`, it builds per-partition
  `cache_source` envelopes.
- **Locality pinning** — `pick_preferred_worker` routes each cache-source task to the
  worker holding that partition; falls back to round-robin on no match.
- **Fault handling** — `remove_worker` invalidates that host's `cache_locs` entries;
  the next job recomputes from lineage on a surviving worker. `unpersist()` clears
  `cache_locs[rdd_id]` on the driver.
- **Local mode unchanged** — `PartitionStore` + `CachedRdd` path is untouched.

### New feature: distributed correctness improvements

- **Named custom-partitioner registry** (`register_partitioner!` macro +
  `partition_by_named(name, n)`) — ship a named partitioner to workers by string ID;
  workers look it up in the static registry. Enables custom partitioners in fully
  distributed pipelines.
- **`TypedPartitioner<K>`** — blanket impl over any `CustomPartitioner` that avoids
  `&dyn Any` downcasts; `PartitionerSpec::from_named` resolves to a `TypedPartitioner`
  on workers.
- **`sort_by_task`** — distributed non-pair sort keyed by a registered `#[task]`
  function. Avoids the closure serialization limitation of `sort_by`.
- **Lazy k-way sort-merge reduce** — `ShuffledRdd::compute` merges pre-sorted runs
  on demand via `itertools::kmerge_by` + `coalesce`; the merged output is never fully
  materialised in memory. Verified globally-ordered by `sort_shuffle_globally_ordered`.

### New feature: `atomic-js` SQL parity

`atomic-js` reaches full SQL parity with `atomic-py`:

- `SqlContext.registerRdd(name, rdd)` — register a live `JsRdd` as a SQL table
  (`RddTableProvider`).
- `DataFrame.toArrow()` — returns collected results as Arrow IPC bytes.
- `SqlContext` and `DataFrame` fully exported from `index.js`.

### Bug fixes

- **`checkpoint()` rdd_id mismatch** — partitions were written under the source RDD's
  id but read back under the new `CheckpointRdd`'s id (always a file-not-found miss).
  Fixed by allocating `checkpoint_id = ctx.new_rdd_id()` before the write loop and
  keying written files by `checkpoint_id`.

---

## [Unreleased] — Binary Version Safety + Code Quality

### New features

- **`TaskEntry.body_hash: u64`** — every `#[task]` and `task_fn!` entry now carries an FNV-1a hash
  of the function body tokens, computed at compile time by the proc-macro.
- **Op_id body-hash suffix** — `#[task]` op_ids are now `"crate::module::fn::body_hash_short"`
  (e.g. `"myapp::transform::normalize::a1b2c3d4"`). Changing the function body changes the op_id,
  so stale workers fail at dispatch with a clear "task not registered" error rather than silently
  executing old code.
- **`REGISTRY_FINGERPRINT: Lazy<u64>`** (`atomic_compute::task_registry`) — FNV-1a fold of all
  sorted `(op_id, body_hash)` pairs; represents the entire compiled-in task set as a single value.
  Two independently compiled binaries with identical task implementations produce the same fingerprint.
- **`WorkerCapabilities.registry_fingerprint: u64`** — workers advertise their fingerprint during
  the TCP handshake (default `0` for old workers that have not been redeployed).
- **`DistributedScheduler::with_driver_fingerprint(u64)`** builder — stores the driver fingerprint
  without introducing a dependency from `atomic-scheduler` onto `atomic-compute`.
  `Context::new_with_config` chains `.with_driver_fingerprint(*REGISTRY_FINGERPRINT)` automatically.
- **`DistributedScheduler::register_worker` mismatch detection** — compares driver vs worker
  fingerprints on registration. Logs `warn!` for old workers (fingerprint = 0) and `error!` for
  active mismatches. Check fires before any task is dispatched.

### Internal improvements

- `Job::run_id` and `Job::job_id` are now `pub` fields; getter methods `run_id()` / `job_id()` removed.
- `TypedRdd::get_context()` removed; internal callers use `self.context.clone()` directly.
- 57 test functions with 4–7-word names shortened to 2–3 words across 10 test files.

---

## [Unreleased] — QOL Refactor

### Changed

- **Backend file renames**: `native.rs` → `native_executor.rs`, `python_pool.rs` → `python_executor.rs`, `js_runtime.rs` → `js_executor.rs`. Names now reflect responsibility (executor), not implementation detail (pool/runtime).
- **`NativeBackend` refactored** (`backend/native_executor.rs`): now holds `HashMap<TaskRuntime, Box<dyn OpDispatcher>>` for O(1) per-op routing. `OpDispatcher` trait (`backend/mod.rs`) allows adding a new runtime via one new `impl` + one `HashMap::insert` — `execute()` never changes.
- **`RddCore<T>` applied to `map_partitions.rs`**: `MapPartitionsRdd` and `MapPartitionsPairRdd` now use the shared `RddCore<T>` composition struct, eliminating ~30 lines of duplicated boilerplate. Pattern already applied to `mapper.rs` and `flatmapper.rs`.
- **`TypedRdd::map_rdd` helper**: private method replaces the 3-line `new_rdd_id` / `clone context` / `Arc::new(SomeRdd::new(id, rdd, ...))` construction idiom at 18+ call sites.
- **`group_by_key` delegates to `group_by_key_n`**: removed ~40-line duplicate body; `group_by_key_n` is now the single source of truth.
- **`TaskRuntime` derives `Hash`** in `atomic-data`: enables `HashMap<TaskRuntime, _>` keying without a wrapper type.

### Fixed

- `_market_u` typo in `rdd/cartesian.rs` corrected to `_marker_u`.
- Removed no-op `ConfigBuilder::app_name` method that ignored its parameter and did a pointless self-clone.
- Removed misleading `log::debug!` calls with trailing commas in `pair.rs` and `map_partitions.rs`.
- Removed stale commented-out `impl PairRdd` block from `pair.rs`.
- Removed stale `// #[derive(Serialize, Deserialize)]` comment from `partitionwise_sampled.rs`.

---

## [Unreleased] — RDD Behavioral Fixes

### RDD API

Five unintentional divergences from the documented RDD semantics have been closed. The core
transformation/action API (~85-90% of real-world usage) was already semantically correct; these
fixes address the remaining behavioral gaps.

- **Shuffle-based joins/cogroup** — `join`, `left_outer_join`, `right_outer_join`,
  `full_outer_join`, and `cogroup` now route through two shuffle stages instead of collecting both
  RDDs to the driver. O(partition_size) memory per worker; no single-machine bottleneck at scale.
  - Driver-side (small-data) variants retained as `join_local`, `left_outer_join_local`,
    `right_outer_join_local`, `full_outer_join_local`, `cogroup_local`.
  - `cogroup_shuffle(other, num_partitions)` exposed as a public low-level building block.

- **Distributed `sort_by_key`** — replaced driver-side collect-and-sort with a three-step
  distributed approach: sample ~20 keys per partition → build `RangePartitioner` from sample
  boundaries → shuffle into range-ordered buckets → sort within each partition. No full-dataset
  driver collect.

- **`repartition_shuffle(n)`** — true element-level redistribution across `n` partitions using a
  stride-based bucket assignment and a modulo custom partitioner. `repartition(n)` / `coalesce(n,
  true)` continue to use whole-partition reassignment (no type-bound requirements); use
  `repartition_shuffle` when element uniformity matters.

- **`flat_map_values(f)`** — like `flat_map` but keys are preserved and emitted once per output
  value. Wraps the existing (but previously unexposed) `FlatMappedValuesRdd`.

- **`map_partitions_to_pair(f)`** — pair-aware `map_partitions` where the output correctly
  participates in `reduce_by_key`, `join`, and `cogroup`. The critical difference from plain
  `map_partitions`: `cogroup_iterator_any` boxes key and value separately, satisfying the cogroup
  protocol. Backed by the now-complete `MapPartitionsPairRdd`.

---

## [1.0.0] — Unreleased

### Added

#### Core Execution
- `#[task]` proc-macro and `TASK_REGISTRY` for compile-time task dispatch — no closure serialization
- `task_fn!` macro for inline task lambdas (content-hash stable `op_id`)
- `NativeBackend` — single execution backend; dispatches by `op_id` string
- `LocalScheduler` — full DAG/stage/shuffle support, thread-pool execution
- `DistributedScheduler` — TCP dispatch, capacity-aware placement, speculative execution
- Unified `_task` API: `map_task`, `filter_task`, `flat_map_task`, `fold_task`, `reduce_task`

#### RDD API
- Full `TypedRdd<T>` API: `map`, `filter`, `flat_map`, `reduce_by_key`, `group_by_key`, `combine_by_key`
- Pair RDD operations: `join`, `left_outer_join`, `right_outer_join`, `full_outer_join`, `cogroup` (shuffle-based), `*_local` driver-side variants, `cogroup_shuffle`, `keys`, `values`, `map_values`, `flat_map_values`
- Partition operations: `map_partitions`, `map_partitions_with_index`, `map_partitions_to_pair`, `glom`, `coalesce`, `repartition`, `repartition_shuffle`
- Set operations: `union`, `cartesian`, `zip`, `distinct`, `subtract`, `intersection`
- Sort operations: `sort_by`, `sort_by_key` (distributed, range-partition), `sort_by_key_range`
- Actions: `collect`, `count`, `take`, `first`, `reduce`, `fold`, `aggregate`, `for_each`, `for_each_partition`, `count_by_value`, `is_empty`, `top`, `take_ordered`, `max`, `min`
- Pair actions: `count_by_key`, `lookup`, `collect_partitions`
- `AtomicApp::build()` — unified driver/worker entry point

#### Caching & Persistence
- `cache()` / `persist(StorageLevel)` — in-process `PartitionStore` with LRU eviction (1024 partitions)
- `persist_with_disk()` — `MemoryAndDisk` and `DiskOnly` storage levels (bincode-encoded)
- `unpersist()` / `is_cached()` / `collect_partitions()`

#### Shuffle
- Lazy shuffle pipeline: `ShuffleDependency` + `ShuffledRdd` + `Aggregator`
- `DashMapShuffleCache` + `ShuffleManager` HTTP server
- `ShuffleFetcher` + `MapOutputTracker`
- Adaptive shuffle coalescing: `Config::coalesce_shuffle_threshold_bytes`
- Partition result ordering via `partition_id` in `TaskResultEnvelope`

#### I/O
- `Context::text_file(uri)` — `s3://`, `file://`, local path, directory (one partition per file)
- `TypedRdd::save_as_text_file(uri)` — local and `s3://` (requires `s3` feature)
- RDD checkpointing: `TypedRdd::checkpoint(dir)` — lineage truncation, local or S3

#### Streaming (`atomic-streaming`)
- Micro-batch `StreamingContext` with `DStreamGraph` and batch loop
- `QueueInputDStream`, `SocketInputDStream`, `FileInputDStream`
- `MappedDStream`, `FlatMappedDStream`, `FilteredDStream`, `WindowedDStream`
- `ReducedWindowedDStream`, `JoinDStream`, `UpdateStateByKeyDStream`
- Bincode checkpoint serialization

#### SQL (`atomic-sql`)
- `AtomicSqlContext` — wraps DataFusion 53 `SessionContext`
- `DataFrame` lazy result type with full SQL operator set
- `register_csv`, `register_parquet`, `register_json`, `register_rdd`, `register_batches`
- `DataFrame::write_parquet`, `DataFrame::write_csv`

#### Graph (`atomic-graph`)
- `Graph<VD, ED>` — vertex RDD + edge RDD
- Pregel bulk-synchronous message-passing engine
- Built-in algorithms: PageRank, ShortestPath (Dijkstra), SCC (Kosaraju), LabelPropagation, TriangleCount, ConnectedComponents

#### Language Bindings (v1.0)

- `atomic-py` (PyPI: `atomic-compute`): full RDD and SQL API via PyO3/maturin; Python `.pyi` type stubs
- `atomic-js` (npm: `@atomic-compute/js`): full RDD and SQL API via napi-rs

#### Language Bindings — Phase 4 additions

**`atomic-py` and `atomic-js` now expose:**

- **RDD API gaps**: `join`, `left_outer_join`, `sort_by`, `sort_by_key`, `glom`, `cache`, `persist`, `unpersist`, `checkpoint`
- **Broadcast variables**: `ctx.broadcast(value)` → `BroadcastVar` — pickled/JSON-serialized, `.value()` for read-back
- **Accumulators**: `ctx.accumulator(zero)` → `Accumulator` — supports int/float add, list append, string concat; `.add(delta)`, `.value()`, `.reset()`
- **Graph bindings** (`Graph` class): construct from vertex/edge lists; `pageRank`, `connectedComponents`, `stronglyConnectedComponents`, `labelPropagation`, `triangleCount`, `shortestPath`
- **Streaming bindings** (`StreamingContext`, `DStream`): full pair-stream API — `map`, `filter`, `flatMap`, `reduceByKey`, `groupByKey`, `join`, `leftOuterJoin`, `updateStateByKey`, `mapValues`; deterministic `runOneBatch()` for tests

#### Infrastructure
- `atomic-cli`: cross-compilation via `cargo-zigbuild`; SSH/SFTP binary distribution; host-key verification; SHA-256 integrity check
- `atomic-worker`: standalone worker binary with embedded PyO3 and V8 runtimes
- TLS (mTLS) for worker TCP communication (`tls` feature, rustls)
- S3 object store support (`s3` feature, `aws-sdk-s3`)
- Prometheus metrics endpoint: `Config::metrics_port`, `GET /metrics`
- Speculative execution: `Config::speculation_multiplier`
- Dynamic resource allocation: heartbeat-based dead-worker removal
- CI pipeline (GitHub Actions): local tests, distributed tests, lint, `cargo deny` audit
- PyPI release pipeline (`release-py.yml`): maturin wheels for 4 targets
- npm release pipeline (`release-js.yml`): napi-rs bindings for 4 targets

#### Natural Language Query
- `atomic-nlq`: `NlqContext`, `LlmPlanner`, `IrParser`, `LlmBatchingRule` — fully wired end-to-end
- `LlmFilterExec`, `LlmMapExec`, `EmbedExec`, `VectorSearchExec` — physical executors complete
- `InMemoryVectorIndex` (cosine similarity, for testing)
- 31 unit tests; `test_full_nlq_pipeline` auto-skips without `ANTHROPIC_API_KEY`
- `examples/nlq/` — runnable demo (NLQ path with API key; SQL fallback without)

#### Language Bindings — Phase 5 additions

- **S3 I/O for `atomic-py` / `atomic-js`**: `Context.text_file(uri)` and `Rdd.save_as_text_file(uri)` now dispatch through `atomic-compute`'s `TextFileRdd`, supporting `s3://bucket/prefix` when built with `--features s3`. Local paths unchanged.
- **Custom Pregel programs for `atomic-py` / `atomic-js`**: `PyGraph.run_pregel(initial_msg, max_iterations, vprog, send_msg, merge_msg)` and `JsGraph.runPregelF64(...)` expose the full generic Pregel API with user-defined vertex programs. Message type is `f64`; `send_msg` returns `[(target_vertex_id, message)]` pairs.
- **pyo3 0.28 compatibility**: Updated `atomic-py` bindings (`sql.rs`, `shared.rs`, `context.rs`, `graph.rs`) for pyo3 0.28 API changes — `PyObject` → `Py<PyAny>`, `Python::with_gil` → `Python::attach`, `bool::into_pyobject` `Borrowed` handling.
- **Streaming scheduler timer fix**: Batch loop no longer recomputes `batch_time_ms` from wall clock after sleep — uses the pre-computed boundary to prevent duplicate batch execution under load.

---

## [0.1.0] — 2025-01-01

Initial private development release.

[1.0.0]: https://github.com/sandip-dey/atomic/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/sandip-dey/atomic/releases/tag/v0.1.0
