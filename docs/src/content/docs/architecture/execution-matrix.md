---
title: Execution Matrix
description: Which parts of each API run on workers and which run on the driver.
---

A distributed job does not run entirely on workers. This page states, for each API,
what runs where in distributed mode. In local mode every row runs in the driver
process: `LocalScheduler` executes tasks on a thread pool.

"Driver" means the process that owns the `Context`. "Workers" means the processes
started with `--worker` (or the `atomic-worker` binary) that receive `TaskEnvelope`s.

## Summary

| API | Runs on workers | Runs on the driver |
|---|---|---|
| RDD `_task` transforms (`map_task`, `filter_task`, `flat_map_task`, `map_partitions_task`) | The registered task steps, one `TaskEnvelope` per partition | Producing and encoding the source partitions; decoding results |
| Closure transforms (`map`, `filter`, `map_partitions`, ...) | Nothing | The closure, inside RDD `compute` |
| Shuffle ops (`reduce_by_key`, `group_by_key`, `aggregate_by_key_task`, `join`, `cogroup`, `sort_by_key`) | Map side: the preceding steps, then partitioning and writing buckets to the worker's shuffle cache | Reduce side: fetching buckets over HTTP and merging them with the aggregator |
| Actions with a task (`reduce_task`, `fold_task`, `for_each_task`, builtin `max`/`min`) | The per-partition reduction | Combining per-partition results |
| Actions without a task (`collect`, `count`, `take`, `first`, `top`, closure `reduce`, `for_each`) | The preceding `_task` steps | Receiving every partition's bytes; counting, taking and closure bodies |
| SQL, `sql_distributed` (`atomic-sql`) | Stage tasks: file scans, filters, partial aggregates, joins, sorts, windows; the final stage | Parsing, planning, stage splitting and plan serialization; receiving the final rows |
| SQL, `sqlDistributed` / `sql_distributed` (`atomic-js`, `atomic-py`) | The same stage tasks as the Rust `sql_distributed`, on the workers of the `Context` the SQL context was built with | Everything the Rust row says, plus converting the final rows to JSON or Python objects. Tables registered from an RDD are copied into driver memory and embedded in the stage plans |
| SQL scalar, aggregate and window UDFs by name (`register_scalar_udf!`, `register_aggregate_udf!`, `register_window_udf!`) | The UDF, built from the worker binary's own registry; an aggregate's partial phase runs on the workers and its final merge in the last stage | The same UDF, for planning and for the in-process fallback |
| SQL script UDFs (`register_script_udf`: Python or JavaScript source in the plan) | The function, in the worker's sandbox, once per Arrow batch, only when code shipping is enabled and a token is set | The same sandbox, with no gate, for `sql()`, for the in-process fallback and for constant folding at planning time |
| SQL, `sql_distributed` over RDD tables (`register_rdd`) | The scan of each partition, on the worker that holds it, and every stage above it | Planning, stage splitting, registering the table (computing the RDD and sending each partition to a worker), recomputing a partition a worker lost |
| SQL, cached tables (`register_cached_table`) | The producing query's stages, whose final stage stores its output on the workers; every later scan of the table | Planning, splitting, and the stored plan used to rebuild a lost partition |
| SQL object stores (`register_object_store`) | Building the store from the worker's own environment and reading through it | Building the store from the driver's environment, for planning and file listing |
| SQL, `sql()` and driver-only RDD tables | Nothing | Planning, every DataFusion operator, file reads, `RddScanExec` |
| DStream (`atomic-streaming`) | `DistributedSource` reads (file splits, Kafka offsets); `map_with_state` shard merges | The batch loop, closure transforms, windows, `update_state_by_key`, output operations |
| Structured streaming (`atomic-structured`) | State merges when `.distributed(n)` is set; `KafkaDirectSource` reads when given a distributed context | Source reads, per-batch SQL, window and join engines (without `.distributed`), sinks, checkpoints |
| Graph (`atomic-graph`) | Per-edge `send` tasks and vertex programs | Message collection each superstep, reduce side of the message shuffle, triangle count and component bookkeeping |
| Python and JavaScript | The shipped function, on the embedded runtime, per partition | Source data, pair-op merges, SQL, graph loop |

The sections below give the detail and the code each row rests on.

## RDD `_task` transforms

In distributed mode `map_task`, `filter_task`, `flat_map_task` and
`map_partitions_task` append a step to a staged plan. An action sends the whole chain
to workers as one `TaskEnvelope` per partition (`Context::dispatch_pipeline`).

The source of a plan is produced on the driver. `parallelize_typed` data, `text_file`
and S3 reads, and the output of any transform that is not a `_task` are computed in
the driver process and encoded to bytes before dispatch. Workers never read the input
files of a batch job.

## Closure transforms

A closure cannot be shipped, so `map`, `filter` and the other closure variants run
inside `compute` on the driver. A `_task` transform applied after one starts a new
plan whose source is computed on the driver, which ends the pipeline that ran on
workers.

## Shuffle operations

The driver runs each pending shuffle-map stage first: it dispatches the steps that
precede the shuffle plus a `ShuffleMap` step to workers. Each worker partitions its
output by key and keeps the buckets in its shuffle cache. The driver's
`MapOutputTracker` records which worker holds which bucket.

The reduce side is `ShuffledRdd::compute`. It runs in the process that computes the
reduce partition, which is the driver: `ShuffleFetcher` pulls the buckets from each
worker over HTTP and merges them with the aggregator, including a registered merge
task's `call` for `reduce_by_key_task`. A `_task` transform after the shuffle then
runs on workers over the partitions the driver encoded from that merged output.

`sort_by_key` samples keys with a job, builds a range partitioner, shuffles, and sorts
each partition after the merge. See [Shuffle](/architecture/shuffle/).

## Actions

- `collect`, `collect_partitions`, `take`, `first`, `top`, `take_ordered` and `count`
  dispatch the staged steps and then bring partition results to the driver. `count`
  receives each partition and sums lengths on the driver; it does not count on workers.
- `reduce_task` and `fold_task` reduce each partition on workers; the driver combines
  one value per partition.
- `max` and `min` use a built-in worker task for primitive element types and reduce
  one value per partition. Other element types reduce on the driver.
- `reduce` and `for_each` take closures. Each partition is fetched to the driver and the
  closure runs there. `for_each_task` runs the registered task on workers.
- `run_approximate_job` works on the local scheduler only.

## SQL

`AtomicSqlContext` wraps a DataFusion `SessionContext` and has two execution paths.

**`sql()` runs on the driver.** DataFusion plans the query and runs every operator (scan,
filter, aggregate, join, sort) in the driver process. An RDD-backed table is read one
partition at a time by `RddScanExec`, which calls `Context::run_job_with_partitions` on the
driver scheduler. `RddTableProvider::scan` ignores filters and limits. Parquet, CSV and JSON
files are read by DataFusion's file sources on the driver. Python SQL UDFs registered with `register_udf` are driver-local.
SQL speed and size on this path are bounded by one machine regardless of worker count.

**`sql_distributed()` runs stages on workers.** The driver plans the query, splits the
physical plan into stages at the nodes that move rows between partitions (hash
repartition, coalesce, sort-preserving merge, broadcast join build sides), and serializes
each stage with `datafusion-proto`. The scheduler sends one `SqlStage` task per output
partition of a stage, through the same dispatch path as every other task:

- A scan stage opens its own files on the worker, one task per DataFusion file group. The
  driver never reads a scan partition. Paths and object-store URLs must resolve on every
  worker; credentials come from the worker's environment.
- A task stores its output as Arrow IPC buckets in the worker's shuffle cache, keyed
  `(shuffle id, task, bucket)`, and the worker's `ShuffleManager` serves them over HTTP.
- A downstream task fetches its bucket from every upstream task through its own
  `ShuffleFetcher`. The locations are bound when the task is dispatched. A lost upstream
  output fails the reader with `FetchFailed`; the scheduler reruns only the lost upstream
  tasks and then the reader.
- The final stage runs on a worker and returns its rows to the driver.
- `QueryLimits` apply per task (memory pool with spill, timeout, row cap) and to the whole
  job (timeout, row count). Cancelling the job stops the tasks on the workers.

Stays on the driver in distributed SQL: parsing, optimization, stage splitting, plan
serialization, the stage scheduler and collection of the final rows.

**RDD tables and cached tables run on the workers that hold them.** `register_rdd` stores each
partition of a `TypedRdd<RecordBatch>` in a worker's partition cache. `register_cached_table`
runs a query whose final stage stores each task's output in the worker's shuffle store and
returns nothing to the driver. A scan of either is a `TableScanExec` leaf: one task per
partition, pinned to the holder by the scheduler, reading the partition from the worker's own
storage. A worker that lost a partition (restart, cache eviction) answers with a typed
`TableMiss`; the scheduler has the partition rebuilt (RDD lineage recompute, or the producing
task rerun from the stored plan) and retries the scan. Tables are freed by `drop_cached_table`,
`deregister_table`, replacement or dropping the context, not at the end of a query. Limits: one
table partition per task, no filter or limit pushdown, `sql()` on a cached table that lives on
workers fails, and the RDD must compute on the driver without a shuffle stage. `register_rdd_on_driver`
keeps the driver-only table, which `sql_distributed` refuses with `AtomicSqlError::DriverOnly`.

**Object stores.** `register_object_store("s3://bucket", spec)` registers the store on the driver
and puts its spec (region, endpoint, `allow_http`, `virtual_hosted_style`) in every stage plan. A
worker builds the store from the spec and its own environment before it decodes the plan. The
spec and the plan carry no credential; give each worker the credentials it needs through its
environment (keys, web identity, instance profile).
Scalar, aggregate and window UDFs registered with `register_scalar_udf!`,
`register_aggregate_udf!` and `register_window_udf!` are available to workers by name: the
plan carries the name and each worker builds the function from its own binary. The
registration is part of `REGISTRY_FINGERPRINT`, so a worker without it is refused at
registration. Python and JavaScript scalar functions registered with `register_script_udf`
travel in the plan as source and run in the sandbox on the worker, under the code-shipping gate
(`ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token) and the sandbox limits; they are data, so they
are not part of the fingerprint, and a worker without the gate fails the plan with the typed
`code_shipping_disabled` error. Other UDFs are not shipped; a plan that names one fails on the
worker with a typed error. Driver and workers must run the same
`atomic` build. They may differ in CPU architecture and operating system: join and aggregate bucketing uses a
fixed hash of its own, not DataFusion's, so a key lands in the same bucket on an aarch64 driver and an x86_64
worker. See [Mixed architectures](/guides/deployment/#mixed-architectures).

`@atomic-compute/js` (`SqlContext.sqlDistributed`) and `atomic-compute`
(`SqlContext.sql_distributed`) call the same driver code. They always apply the read-only
statement options, take a memory limit, a row cap and a timeout per call, and report failures
with the Rust error kind. The binding test suites run without workers; the cluster path is
covered by `tests/test_sql_cluster.rs`.

## DStream

The batch loop runs on a driver thread. Each batch builds RDDs and runs the registered
output operations on the driver. Closure transforms, windowed operations,
`update_state_by_key` and the receiver-style inputs (`SocketInputDStream`,
`KafkaInputDStream`) run on the driver.

Two parts use workers: a `DistributedSource` (`DistributedFileSource`,
`direct_kafka_stream`) dispatches one read task per partition, and `map_with_state`
shards per-key state across workers with `MergeState` tasks. A `StreamingContext`
checkpoint records batch timing only; DStream operator state restarts empty.

## Structured streaming

Each micro-batch runs on the driver: the source is read, the SQL (DataFusion) runs, and
the sink is written. The engines for windows, sessions and stream-stream joins keep
their state on the driver by default. `.distributed(n)` shards windowed, session and
join state across `n` workers: the driver computes per-batch partials and routes them
by key hash, and a registered state-merge task applies them on the worker that holds
the shard. The driver still reads sources, plans the SQL and writes the sink.
`KafkaDirectSource` dispatches `KafkaConsume` tasks to workers when it is given a
distributed `Context`; every other source reads on the driver. See
[Structured streaming](/guides/structured-streaming/).

## Graph

The per-edge `send` function and the vertex program are registered tasks and run on
workers. Each superstep then collects the merged messages to the driver
(`collect`), re-parallelizes them, joins them with the vertices (a shuffle whose
reduce side runs on the driver), and collects the new vertex set to the driver. The
message merge is a `reduce_by_key_task`, so its reduce side runs on the driver.

`map_vertices`, `map_edges` and `triplets` are closure transforms on the driver.
Triangle count collects every vertex and edge to the driver and builds the neighbor
sets there before the per-edge task runs. Strongly connected components collects the
vertex and edge lists to the driver and drives its rounds from there. PageRank
computes out-degrees on the driver before the supersteps.

## Python and JavaScript

A shipped function (`cloudpickle` bytes or JavaScript source) runs on the worker's
embedded runtime, one task per partition. Source data is encoded on the driver as JSON.
Pair operations such as `group_by_key` run a partial per partition on workers and
merge the partial results on the driver. SQL and graph jobs follow the Rust rows
above, because the bindings call the same crates.
