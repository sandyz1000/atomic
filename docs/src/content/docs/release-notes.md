---
title: Release Notes
description: What Atomic 0.1.0-beta.1 contains, its security model, supported platforms, compatibility rules and known limits.
---

## 0.1.0-beta.1

`0.1.0-beta.1` is the first beta of Atomic, a distributed compute engine for stable Rust with
Python and TypeScript bindings. It is installed from a checkout of the repository; it is not
published to crates.io, PyPI or npm (see [Getting Started](/guides/getting-started/#install)).
The per-change list is in
[`CHANGELOG.md`](https://github.com/sandyz1000/atomic/blob/main/CHANGELOG.md).

The beta is for engineers who run data jobs on a handful of machines or a Kubernetes cluster
and for agent builders who want an MCP server that queries data and runs agent-written
functions. It is a beta, so the APIs are not stable. The [known limits](#known-limits) below describe
what the beta does not do or has not been tested against.

## What the release contains

- **RDD API with `_task` dispatch.** `map_task`, `filter_task`, `flat_map_task`,
  `map_partitions_task`, `fold_task` and `reduce_task` run in-process in local mode and as one
  `TaskEnvelope` per partition on workers. Functions are registered with `#[task]` or `task_fn!`
  and dispatched by string ID; there is no closure serialization on the Rust path.
- **Shuffle on workers.** Registered reduces (merge, group, partition, sort, join, set
  operations) run on workers as `ShuffleReduce` tasks and continue into the next steps and the
  next shuffle, so a chain of registered tasks routes no rows through the driver. A lost map
  output is rerun on a live worker, and a task panic fails that task only. See the
  [Execution Matrix](/architecture/execution-matrix/) and [Shuffle](/architecture/shuffle/).
- **SQL stages on workers.** `sql_distributed` plans a DataFusion query on the driver and runs
  each stage as tasks on workers, with shuffle between stages. It covers file scans, RDD tables
  (`register_rdd`), cached tables (`register_cached_table`), S3-compatible object stores, and
  UDFs of every kind: scalar, aggregate and window UDFs by name, and Python or JavaScript
  scalar UDFs shipped as source. See [SQL and DataFrames](/guides/sql/).
- **Streaming.** Micro-batch DStreams with distributed sources and sharded `map_with_state`.
  Structured streaming runs continuous SQL with windows, stream-stream joins and watermarks, shards
  state with `.distributed(n)`, and recovers from a checkpoint for the stateless, windowed and
  distributed windowed queries. See [Structured Streaming](/guides/structured-streaming/).
- **Graph.** `Graph<VD, ED>` with a Pregel engine and PageRank, shortest path, connected
  components, strongly connected components, label propagation and triangle count.
- **Python and JavaScript bindings.** `atomic-compute` (PyO3) and `@atomic-compute/js` (napi-rs)
  expose the RDD, SQL, graph and streaming APIs. Shipped functions run on workers in a sandbox.
- **MCP server.** `packages/pi-atomic` exposes read-only SQL, source registration, query
  inspection and registered tasks as MCP tools. With agent code enabled, `atomic_transform` and
  `atomic_define_udf` run JavaScript or Python written by the agent. See
  [pi-atomic](/guides/pi-atomic/).
- **CLI and Kubernetes.** `atomic build`, `ship`, `submit` and `stop` cross-compile and distribute
  a static binary over SSH. `atomic submit-k8s`, a Helm chart and per-job worker pods deploy to
  Kubernetes. See [Deployment](/guides/deployment/) and [Kubernetes](/guides/kubernetes/).

## Security model

A cluster is secured by settings on every process. [`SECURITY.md`](https://github.com/sandyz1000/atomic/blob/main/SECURITY.md)
has the full threat model.

- **Auth token.** `ATOMIC_AUTH_TOKEN` is a shared secret. A worker with a token requires an `Auth`
  frame of at most 4 KiB first on every connection, and the shuffle, map-output, registration and
  shutdown endpoints require it. Without a token, any peer that reaches a worker can run
  registered tasks.
- **Mutual TLS everywhere.** Setting `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY` makes
  every connection between Atomic processes mutual TLS, and nothing falls back to plaintext.
- **Frame limits.** Every transport frame length is checked against 64 MiB (`ATOMIC_MAX_FRAME_LEN`)
  before allocation, and a malformed frame ends only its connection.
- **Code-shipping gate and sandbox.** A worker runs shipped Python or JavaScript only with
  `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token. JavaScript runs in a fresh V8 isolate with no
  filesystem, network or process access. Python runs in a hardened subprocess with resource limits
  and, on Linux, a seccomp filter; it is not contained against a determined attacker, and on
  macOS it has no network or file-system deny. Each job has time, memory and output limits.
- **Read-only SQL and data roots.** The MCP server and the `sqlDistributed` and `sql_distributed`
  bindings reject DDL, DML, `COPY` and session statements. The MCP server confines file access to
  `ATOMIC_MCP_DATA_ROOTS` and binds HTTP to loopback unless a token and a Host allow-list are set.

## Supported platforms

- 64-bit little-endian `aarch64` and `x86_64`, on Linux and macOS. Other targets fail to compile.
- A driver and its workers may differ in CPU architecture and operating system. They must run
  the same `atomic` build and the same DataFusion and Arrow versions, and the Rust toolchain
  version, cargo features and `Cargo.lock` should match: the checks do not read the compiler
  version. See [Mixed architectures](/guides/deployment/#mixed-architectures).
- Rust 1.94.1 or newer, Python 3.11 or newer, and Node.js 18 or newer for the bindings (Node.js
  22.23.4 or newer to build the documentation site).

## Compatibility

- The wire schema is 6. A build from an earlier revision does not interoperate: a decoder rejects
  an envelope with another schema version.
- At registration the scheduler refuses a worker whose registry fingerprint, endianness, pointer
  width, wire schema, `atomic` version, DataFusion version or Arrow version differs from the
  driver's, and the error names the field. A worker that advertises no fingerprint or platform is
  refused unless `allow_unversioned_workers` is set. See
  [Troubleshooting](/guides/troubleshooting/).
- Changing a `#[task]` body, signature or name changes the registry fingerprint, so a worker
  built from different code fails at registration, not mid-job.

## Known limits

- The S3 object-store path ran against a local RustFS 1.0.7 server (plain HTTP, path-style
  addressing, static keys), not against AWS S3, a TLS endpoint, virtual-hosted-style
  addressing or instance-role credentials, and not in CI. The test (`test_s3_rustfs`) runs only
  when `ATOMIC_TEST_S3_*` is set, and no workflow sets it.
- The Python seccomp test needs `cloudpickle` and skips without it. No CI job installs it, so the
  Linux seccomp filter is not exercised in CI.
- A SQL stage task scans at most one table partition, so a plan whose task would read partitions
  from two tables is refused with `AtomicSqlError::Unsupported`.
- Table scans (RDD tables and cached tables) push no filters or limits down.
- A cached table lives in worker memory. A worker restart loses its partitions, and the next scan
  rebuilds them by rerunning the producing task.
- The Python wheel is built without V8, so it cannot run JavaScript script UDFs. The Node.js
  addon runs both languages.
- Window UDFs registered with `register_window_udf!` are tested through the codec and
  `sql_distributed` without workers, not on a cluster.
- Closure reducers (`reduce_by_key`, `combine_by_key`, an unnamed `partition_by`) and closure
  transforms run on the driver by design, because a closure cannot be shipped.
- `register_rdd` computes the RDD on the driver, one partition at a time, to store it, and the RDD
  must compute without a shuffle stage.
- Stage output and table storage stay in the workers' memory until the worker restarts. No cleanup
  runs per job or per query.
- A distributed `atomic_sql` call in the MCP server fails a result over `ATOMIC_MCP_SQL_MAX_ROWS`
  instead of truncating it, and the final stage returns its rows in one frame capped by
  `ATOMIC_MAX_FRAME_LEN`.
- The Prometheus `/metrics` endpoint is plaintext and unauthenticated.
- `KafkaSink::new` is at-least-once. `KafkaSink::transactional` is exactly-once only with
  `KafkaSource`, and the Kafka tests run in the nightly workflow against one broker.
- A `StreamingContext` checkpoint records batch timing only; `update_state_by_key` state and window
  history restart empty. Structured-streaming session, join, deduplication and map-groups queries
  return `StructuredError::CheckpointUnsupported` when a checkpoint directory is set.
- Graph algorithms keep the vertex set on the driver between supersteps. The Python and
  JavaScript `Graph` classes run in the calling process, and no cluster test covers graphs.
- The Python and JavaScript bindings do not expose `register_cached_table` or
  `register_object_store`, and their test suites run without workers.
- CI runs on Linux only. A cluster of separate `aarch64` and `x86_64` machines has not been run;
  the mixed-architecture tests ran on one Mac over loopback.
- The Kubernetes allocation test needs a cluster and CI only compiles it. `atomic submit-k8s` and
  the Helm chart are not deployed to a cluster in CI.

## Reporting issues

Report bugs and questions at <https://github.com/sandyz1000/atomic/issues>. Include the `atomic` version, the platform of the driver
and workers, and the `RUST_LOG=info` lines around the
failure; replay a simulated failure with the `ATOMIC_SIM_SEED` it prints. Report security issues
as [`SECURITY.md`](https://github.com/sandyz1000/atomic/blob/main/SECURITY.md) describes, not
through public issues.
