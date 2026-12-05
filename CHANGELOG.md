# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## Unreleased

---

## 0.1.0-beta.1 — 2026-12-05

First beta. Wire schema 6; builds of earlier revisions do not interoperate.

### Added

- RDD API: `_task` variants of the narrow transforms and reductions (`map_task`, `filter_task`,
  `flat_map_task`, `map_partitions_task`, `fold_task`, `reduce_task`, `for_each_task`), `#[task]`
  and `task_fn!` registration by string ID, and `AtomicApp::build()` as the driver and worker
  entry point. `sort_by_task`, `partition_by_named` with `register_partitioner!`, and
  `repartition_shuffle`.
- A `_task` pipeline is an RDD node (`StagedRdd`), so any transform composes after it. A
  transform that cannot run on workers reads the plan's result on the driver.
- Shuffle reduce on workers: merge, group, passthrough (`partition_by_named`), sort
  (`sort_by_key`, `sort_by_task`, `repartition_and_sort`, with `register_sort_shuffle_map!`),
  two-input join (`join`, the outer joins, `cogroup`, `subtract_by_key`, with `register_join!`)
  and keyed set operations (`distinct`, `subtract`, `intersection`). `count_by_value` counts each
  partition on its worker. Closure reducers (`reduce_by_key`, `combine_by_key`, an unnamed
  `partition_by`, the closure `sort_by`) reduce on the driver.
- Chained shuffles on workers: a shuffle whose input is the reduce side of an earlier shuffle takes a
  `DeferredInput` that the scheduler resolves at dispatch, so a chain of registered tasks routes no
  intermediate rows through the driver. A sort samples its keys on the workers when a pipeline
  feeds it. `atomic_data::shuffle::traffic` counts the shuffle bytes a process decodes and encodes.
- Lazy k-way merge of sorted runs on the reduce side, and disk-spilled runs once a reduce partition
  draws from more than `ATOMIC_REDUCE_SPILL_THRESHOLD_RUNS` map outputs (default 64).
- Distributed RDD caching with locality pinning: `cache()` and `persist()` store partitions on
  workers, and tasks that read them run on the holder.
- `Context::cancel_job`, `Config.job_timeout` (`ATOMIC_JOB_TIMEOUT_SECS`) and
  `Config.max_task_failures` (`ATOMIC_MAX_TASK_FAILURES`, default 4), with the typed errors
  `Cancelled`, `JobTimeout`, `MaxTaskFailures` and `JobAborted`.
- Distributed SQL: `AtomicSqlContext::sql_distributed` runs a query as stages on the workers of a
  distributed `Context`. The driver splits the physical plan with `StageSplitter` and serializes
  each stage with `AtomicPhysicalCodec` (`datafusion-proto` bytes inside the rkyv envelope).
  Scans read their own files on the workers, one task per file group, and only the final stage's
  rows return to the driver. Stage output is stored in the producing worker's shuffle cache and
  fetched by the next stage. `QueryLimits` apply a memory pool with spill, a timeout and a row cap.
  A lost upstream output reruns only the lost tasks. `SqlStageStats` reports each stage.
- SQL RDD tables: `register_rdd` stores each partition in a worker's partition cache and scans it
  there (`TableScanExec`). `register_rdd_on_driver` keeps the driver-only table, which
  `sql_distributed` refuses with `AtomicSqlError::DriverOnly`.
- SQL cached tables: `register_cached_table` and `register_cached_dataframe` store a query result on
  the workers that produced it. A lost partition is rebuilt from the stored plan.
  `drop_cached_table`, `deregister_table` and dropping the context free the storage, and
  `table_locations` reports the holders.
- SQL object stores: `register_object_store` registers an S3-compatible store on the driver and in
  every stage plan. Workers build the store from the spec and their own environment, so no
  credential is in a spec or a plan.
- SQL UDFs: `register_scalar_udf!`, `register_aggregate_udf!` and `register_window_udf!` register a
  function by name in the compile-time registry, and the registration is part of the registry
  fingerprint. `register_script_udf` defines a scalar function in Python or JavaScript source that
  travels in the plan and runs in the sandbox on the worker, under the code-shipping gate
  (`AtomicSqlError::CodeShippingDisabled`). `atomic-sql` has a `js` feature for JavaScript UDFs.
- Python and Node.js SQL: `sql_distributed` / `sqlDistributed` and `explain_stages` /
  `explainStages` with memory, row and timeout limits and typed error kinds;
  `register_script_udf` / `registerScriptUdf` and `dry_run_script_udf` / `dryRunScriptUdf`.
- Code-execution sandbox for Python and JavaScript: a fresh V8 isolate per job, and a hardened
  Python subprocess per job (cleared environment, resource limits, a deadline, and on Linux
  `no_new_privs` and a seccomp filter). Limits are 60 s, 256 MiB, 64 MiB output and 64 KiB source by
  default (`ATOMIC_CODE_*`). `ATOMIC_AUDIT_LOG` records each execution without row data.
- Code-shipping gate: a worker runs shipped Python or JavaScript only with
  `ATOMIC_ALLOW_CODE_SHIPPING=1` (or `Config::allow_code_shipping`) and a non-empty auth token.
- Mixed-architecture clusters: `WorkerCapabilities` carries a `PlatformInfo`, and registration
  refuses a worker whose endianness, pointer width, wire schema, `atomic`, DataFusion or Arrow
  version differs, naming the field. SQL stage buckets use a fixed hash
  (`atomic-sql` `stages/stable_hash.rs`). Golden vectors pin the hash, the RDD partition ids and
  the wire bytes.
- Structured streaming: stateless, tumbling and sliding windows, session windows, stream-stream
  joins, watermarks, mergeable aggregates, and `.distributed(n)` to shard window, session and join
  state across workers. `MemorySink`, `ConsoleSink`, `FileSink` and `KafkaSink`;
  `KafkaSink::transactional` commits source offsets and output in one broker transaction.
- Structured streaming recovery: each batch commits through one protocol (state, sink write under
  the batch id, then `commit.bin` with the batch id, source offsets and state). Stateless,
  windowed and distributed windowed queries support checkpoints; the session, join,
  deduplication and map-groups queries return `StructuredError::CheckpointUnsupported`.
- Distributed streaming sources: the `DistributedSource` trait with `DistributedFileSource` and
  `direct_kafka_stream`, and `map_with_state` with per-key state sharded across workers through a
  registered `MapWithStateTask`.
- Kubernetes: per-job worker pods (`Context::with_workers`, `ResourceProfile`,
  `KubeWorkerAllocator` in `atomic-k8s`, `ATOMIC_ALLOCATOR=kube`), DNS worker discovery
  (`--workers dns:<service>:<port>`), `atomic submit-k8s` with `--image` or `--binary`, and the
  `atomic-bootstrap` fetch-and-exec binary.
- Helm chart: worker `StatefulSet`, headless `Service`, driver `Job` or `Deployment`,
  auth-token `Secret`, `NetworkPolicy`, `PodDisruptionBudget`, optional autoscaler, TLS Secret
  mounting and security contexts. `deploy/Dockerfile` and `deploy/Dockerfile.worker` build
  non-root images.
- `packages/pi-atomic`: an MCP server with tools for registering sources, read-only SQL, handles,
  query inspection (`atomic_explain`, `atomic_plan_tables`, `atomic_estimate_size`,
  `atomic_query_schema`, `atomic_list_tables`, `atomic_table_schema`, `atomic_read_head`,
  `atomic_version`) and registered tasks. `atomic_transform` and `atomic_define_udf` run
  agent-written JavaScript or Python in the sandbox (`ATOMIC_MCP_AGENT_CODE`).
  `ATOMIC_MCP_CLUSTER` configures a cluster, and `ATOMIC_MCP_SQL_DISTRIBUTED=1` runs
  `atomic_sql` as stages on it.
- `atomic-simtest`: scripted fake workers, a fault-injecting TCP proxy, a sequential oracle,
  generated pipelines, `LocalCluster`, seed replay through `ATOMIC_SIM_SEED`, and a `soak` binary.
  `fuzz/` holds `cargo-fuzz` targets for the frame and envelope decoders, and `loom` models cover
  the map-output tracker and completed-partition set.
- CI on push and pull request (format, clippy, tests, MSRV, `cargo deny`, Python, Node.js,
  `pi-atomic`, docs drift, forbidden terms, versions), a nightly workflow (differential pipelines,
  fault simulation, fuzzing, loom, soak, Kafka tests) and a release gate with a six-hour soak.
  `scripts/check_versions.sh` checks that every version string agrees.
- Documentation: execution matrix, structured streaming, Kubernetes, `pi-atomic`, troubleshooting
  and release notes pages, and a docs site build on Starlight.

### Changed

- Wire schema is 6. Ids and counts on the wire are fixed 64-bit integers (`WireUsize`), a decoder
  rejects an envelope with another schema version, and the rkyv features are pinned
  (`little_endian`, `pointer_width_32`, `aligned`). `atomic-data` refuses to compile on
  big-endian or non-64-bit targets.
- The registry fingerprint check refuses a mismatched worker at registration, and a worker with
  fingerprint 0 unless `allow_unversioned_workers` (`ATOMIC_ALLOW_UNVERSIONED_WORKERS`) is set.
  Hand-registered and built-in tasks contribute a version-derived hash, and two different
  functions registered under one task name panic at startup.
- Actions go through `Context::dispatch_pipeline`: `collect`, `count`, `take`, `first`, `top`,
  `reduce`, `for_each`, `max` and `min`. A closure passed to `reduce` or `for_each` runs on the
  driver.
- Graph algorithms return `GraphResult`; a failed job stops the algorithm with `GraphError`.
  Python and Node.js raise it as an exception.
- The driver keeps connections to each worker's task port (up to 64 idle per worker, 30 seconds)
  and shuffle fetches reuse HTTP keep-alive connections. Running out of local ports or descriptors
  is not counted as a worker failure and surfaces as `LocalResourceExhausted`.
- `Config::local()`, `distributed_driver()`, `worker()` and `from_env()` read the `ATOMIC_TLS_*`
  variables, so `AtomicApp::build()` honours them. `Config::validate()` rejects a partial TLS set.
- `map_with_state` takes a `MapWithStateTask` instead of a closure.
- `atomic-js` is a TypeScript project: the native-binding loader is `index.ts`, compiled to
  `dist/index.js`.
- The Helm chart reads `ATOMIC_SHUFFLE_SERVICE_PORT`, which `Config` reads.
- The release version is `0.1.0-beta.1` for crates, `0.1.0b1` for the Python package, and
  `0.1.0-beta.1` for the npm packages and the Helm chart.
- Library code no longer panics on runtime paths: network input, plan bytes, task payloads, files,
  SQL, configuration and Python or JavaScript values return typed errors. The workspace sets the
  `unwrap_used`, `expect_used`, `panic`, `todo`, `unimplemented` and `dbg_macro` lints to warn,
  and CI lints `atomic-py`, `atomic-js` and `atomic-worker` as well. Two `expect`s remain, each
  with a stated reason: a duplicate task registration at startup and the dispatch runtime builder.
- Removed the panicking forms `BroadcastVar::value`, `Accumulator::add`, `Partitioner::range`,
  `Partitioner::get_partition`, `encode_transport_frame`, `PoissonSampler::new` and
  `BernoulliSampler::new`; use the `try_` forms. `Context::broadcast`, `accumulator` and
  `accumulator_value` return `ComputeResult`, and `*Task::encode_params` returns `DataResult`.
- `CustomPartitioner` implementers provide `try_partition_for_key`, and a key of the wrong type is
  an error. This breaks external implementers of the trait.

### Fixed

- A task that panics fails that task only; the worker keeps its shuffle outputs and cache.
- Lost map outputs are tracked per map id, so a lost output is recomputed on a live worker and a
  loss that cannot be recovered fails the job with `JobAborted`.
- A stale `unregister_map_output` no longer erases a newer registration of the same map id.
- A failure raised while a transform builds its RDD (for example `sort_by_key` sampling) surfaces
  from the first action as a `DataError`.
- Partitioners report a wrong key type or undecodable range bounds as an error instead of
  misrouting rows.
- `partition_by` and `partition_by_named` keep every row.
- `checkpoint()` reads back under the id it wrote with.
- `Accumulator` `add` calls in one task each contribute their delta, and `Broadcast::try_value` and
  `try_add` return errors where `value` and `add` panic.
- `DirectKafkaBatchRdd` implements `get_rdd` and `get_rdd_base`.
- Local jobs no longer stall after a long-lived caller has run a few hundred of them.
- `atomic stop` sends the auth token and shuts workers down through their signal port.

### Security

- Workers read at most a 4 KiB `Auth` frame before the token is checked, and drop a connection
  whose first frame is anything else. Every transport frame length is checked against a cap before
  allocation (64 MiB, `ATOMIC_MAX_FRAME_LEN`), a frame header must arrive within 30 seconds, and a
  malformed frame ends only its connection. Token comparison is constant time.
- The shutdown signal port, the shuffle server, the map-output server and the
  worker-registration endpoint require the token. The map-output server limits request size and
  answers `504` when a registered shuffle never receives locations
  (`ATOMIC_MAP_OUTPUT_WAIT_SECS`).
- Mutual TLS covers every connection between Atomic processes: task dispatch, the capability
  handshake, the heartbeat, the signal port, shuffle fetch, the map-output tracker and worker
  registration. Servers require a client certificate signed by the cluster CA; clients verify the
  server certificate against the CA and the address dialled, or `ATOMIC_TLS_SERVER_NAME`. Nothing
  falls back to plaintext once TLS is configured.
- `atomic ship --sha256` pins the binary hash, `atomic submit` refuses a rebuilt binary whose hash
  differs from `.atomic/cluster.toml`, and `atomic-bootstrap` requires `ATOMIC_FETCH_SHA256` and
  installs nothing on a mismatch.
- `atomic-k8s` reads the auth token from a Secret (`ATOMIC_K8S_AUTH_SECRET`) and mounts an optional
  TLS Secret. The chart runs pods as non-root with a read-only root filesystem and no
  capabilities.
- `pi-atomic` SQL is read-only, file access is confined to data roots, the HTTP transport binds to
  loopback by default and checks Host and Origin, and agent code runs only in the sandbox.
- `SECURITY.md` has a threat model.

### Removed

- The `atomic-nlq` crate, its Python and Node.js exports, and its examples and guide.
- Unused workspace dependencies and dead code: `ConfigBuilder`, the `io/local_file` reader, the
  `AgentStep` engine action, the `atomic-streaming` receiver framework, and the scheduler's
  `LiveListenerBus`.
- The documentation of speculative execution and of the `tls` and `s3` build features, which the
  code does not provide.

---

## [0.1.0] — 2025-01-01

Initial private development release.

[0.1.0]: https://github.com/sandyz1000/atomic/releases/tag/v0.1.0
