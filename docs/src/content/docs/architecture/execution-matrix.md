---
title: Execution Matrix
description: Which parts of each API run on workers and which run on the driver.
---

A distributed job does not run entirely on workers. This page states, for each API surface,
what runs where in distributed mode. In local mode every row runs in the driver process:
`LocalScheduler` executes tasks on a thread pool.

"Driver" means the process that owns the `Context`. "Workers" means the processes started
with `--worker` (or the `atomic-worker` binary) that receive `TaskEnvelope`s. The last column
names the test or code that checks the row; test files live in `tests/` (the root
`atomic-engine` package) unless a crate is named.

| API surface | Runs on workers | Runs on the driver | Checked by |
|---|---|---|---|
| RDD sources (`parallelize_typed`, `text_file`, S3 reads, the output of a closure transform) | Nothing | Producing the source partitions and encoding them to bytes | `test_staged_compose` (`test_distributed_match`) |
| RDD narrow ops (`map_task`, `filter_task`, `flat_map_task`, `map_partitions_task`) | The registered steps, one `TaskEnvelope` per partition, the whole chain in one dispatch | Decoding the result | `test_staged_compose` (`test_distributed_match`), `test_pipeline_diff` |
| Closure ops (`map`, `filter`, `flat_map`, `map_partitions`, `reduce`, `fold`, `for_each`, closure `sort_by`) | Nothing | The closure, over partitions fetched from workers where an action needs them | `TypedRdd::reduce` and `for_each` in `crates/atomic-compute/src/rdd/typed/actions.rs` |
| Shuffle map side (every shuffle op) | The preceding steps, then partitioning by key and writing buckets to the worker's shuffle cache | Recording which worker holds which bucket (`MapOutputTracker`) | `test_reduce_cluster`, `test_chain_cluster` |
| Shuffle reduce, merge kind (`reduce_by_key_task`, `fold_by_key_task`, `aggregate_by_key_task`) | One `ShuffleReduce` task per reduce partition, which continues into the next steps and the next shuffle's map side | Control messages and the final result | `test_reduce_kinds` (`test_merge_stage`), `test_chain_cluster` (`test_chain_bypasses_driver`) |
| Shuffle reduce, group, passthrough and keys kinds (`group_by_key`, `partition_by_named`, `distinct`) | The same `ShuffleReduce` task | The same | `test_reduce_kinds` (`test_partition_keeps_rows`, `test_distinct_stage`) |
| Shuffle reduce, sort kind (`sort_by_key`, `sort_by_task`, `repartition_and_sort`, with `register_sort_shuffle_map!`) | The reduce, and key sampling when a `_task` pipeline or an earlier shuffle feeds the sort | Key sampling otherwise, and building the range partitioner | `test_reduce_kinds` (`test_sort_by_key`), `test_sort_by_task` (`sorts_by_key`) |
| Shuffle reduce, join kind (`join` and the outer joins, `cogroup`, `subtract_by_key`, with `register_join!`) and the set ops (`subtract`, `intersection`) | The two-input reduce | Control messages and the final result | `test_reduce_kinds` (`test_inner_join`, `test_full_join`, `test_subtract_elements`) |
| Shuffle reduce with a closure (`reduce_by_key`, `combine_by_key`, an unnamed `partition_by`) and shuffles without a registration (a join without `register_join!`, a sort without `register_sort_shuffle_map!`) | The map side | The reduce, in `ShuffledRdd::compute`: fetching buckets over HTTP and merging them | `test_reduce_kinds` (`test_closure_reducer`, `test_join_unregistered`, `test_sort_unregistered`) |
| Chained shuffles and fault recovery | Every `ShuffleReduce` and `ShuffleMap` between the first shuffle and the action; rerunning lost map outputs on live workers | Encoding the source rows once, the scheduler's recovery bookkeeping, and the final result | `test_chain_cluster` (`test_kill_each_boundary`), `test_chain_recovery`, `test_reduce_cluster` (`test_kill_mid_reduce`) |
| Actions with a task (`reduce_task`, `fold_task`, `for_each_task`, `max` and `min` on primitive types) | The per-partition reduction | Combining one value per partition | `test_actions` (`test_max_numeric`, `test_min_numeric`) |
| Actions without a task (`collect`, `count`, `take`, `first`, `top`, `take_ordered`, `aggregate`, `count_by_value` without `register_shuffle_map!(T, ())`) | The preceding `_task` steps | Receiving every partition's bytes, then counting, taking or combining | `test_actions`, `actions.rs` (`count` sums partition lengths on the driver) |
| `count_by_value` with `register_shuffle_map!(T, ())` | Counting each partition | Merging one row per distinct value of every partition | `actions.rs` (`count_by_value`) |
| SQL, `sql_distributed` over files (Parquet, CSV, JSON) | File scans (one task per DataFusion file group), filters, projections, partial aggregates, hash joins, per-partition sorts and windows, and the final stage | Parsing, optimizing, splitting the plan into stages, serializing it, scheduling, and receiving the final rows | `test_sql_cluster` (`test_corpus_workers`, `test_placement_workers`, `test_kill_mid_reduce`), `test_sql_scheduler` |
| SQL, `sql()` | Nothing | Planning and every DataFusion operator, file reads, and `RddScanExec` over RDD tables | `crates/atomic-sql/tests/test_rdd_integration.rs` |
| SQL, in-memory batch tables (`register_batches`, and tables registered from an RDD through the Python and JS bindings) | Stages that read the table, which receives the batches inside the stage plan | Holding the batches and embedding them in every stage plan that reads them | `crates/atomic-py/tests/test_sql_distributed.py`, `crates/atomic-js/test/sql_distributed.test.ts` |
| SQL RDD tables (`register_rdd`) | Storing each partition in a worker's partition cache, scanning it there, and every stage above the scan | Computing the RDD one partition at a time to store it, planning, and recomputing a partition a worker lost | `test_sql_tables` (`test_rdd_workers`, `test_rdd_kill`, `test_rdd_restart`) |
| SQL driver-only RDD tables (`register_rdd_on_driver`) | Nothing: `sql_distributed` refuses a query that scans one with `AtomicSqlError::DriverOnly` | Holding the RDD and scanning it in `sql()` | `crates/atomic-sql/src/distributed/driver.rs` (`DRIVER_SCAN_MESSAGE`) |
| SQL cached tables (`register_cached_table`) | The producing query's stages, storage of each task's output on the worker that ran it, and every later scan | Planning, and keeping the plan used to rebuild a lost partition | `test_sql_tables` (`test_cached_workers`, `test_cached_kill`, `test_cached_restart`, `test_cached_drop`) |
| SQL object stores (`register_object_store`) | Building the store from the worker's own environment and reading through it | Building the store from the driver's environment, for planning and file listing | `test_sql_tables` (`test_store_local`, `test_store_refused`); `test_s3_rustfs` runs only when `ATOMIC_TEST_S3_*` is set |
| SQL UDFs by name (scalar, aggregate, window: `register_scalar_udf!`, `register_aggregate_udf!`, `register_window_udf!`) | The function, built from the worker binary's own registry; an aggregate folds on workers and merges in the final stage | The same function, for planning and for the in-process fallback | `test_sql_cluster` (`test_udf_workers`, `test_udaf_workers`), `test_sql_udf`; window UDFs have no cluster test |
| SQL script UDFs (`register_script_udf`: Python or JavaScript source in the plan) | The function, in the worker's sandbox, once per Arrow batch, only when code shipping is enabled and a token is set | The same sandbox, without the gate, for `sql()`, the in-process fallback and constant folding at planning time | `test_sql_cluster` (`test_script_workers`, `test_script_gate_off`) |
| SQL Python UDFs registered with `register_udf` (`atomic-py`) | Nothing | The function, inside `sql()` | `register_udf` in `crates/atomic-py/src/sql.rs`, which registers on the driver session only |
| DStream (`atomic-streaming`) | `DistributedSource` reads (file splits, Kafka offsets) and `map_with_state` shard merges | The batch loop, closure transforms, windows, `update_state_by_key`, receiver-style inputs (socket, receiver Kafka), output operations | `crates/atomic-streaming/tests/test_distributed_source.rs`, `test_dstream_gaps.rs` |
| Structured streaming (`atomic-structured`) | State merges when `.distributed(n)` is set; `KafkaDirectSource` reads when it is given a distributed `Context` | Source reads (all other sources), per-batch SQL, the window and join engines without `.distributed`, sinks, checkpoints | `crates/atomic-structured/tests/test_distributed_state.rs`, `test_distributed_recovery.rs`, `test_crash_recovery.rs` |
| Graph (`atomic-graph`) | The per-edge `send` task, the vertex program and the message merge, as RDD `_task` jobs | Collecting merged messages and the vertex set each superstep, `map_vertices`, `map_edges`, `triplets`, PageRank out-degrees, and the neighbor sets and rounds of triangle count and strongly connected components | Unit tests in `crates/atomic-graph/src`; no cluster test |
| Python and JavaScript RDD (`atomic-py`, `atomic-js`) | The shipped function, per partition, in the worker's sandbox, only when code shipping is enabled and a token is set | Source data (encoded as JSON), pair-operation merges, the k-way merge of a Python sort, and Python `tree_reduce` | `crates/atomic-py/tests/test_transforms.py`, `crates/atomic-js/test/transforms.test.ts` (both run without workers) |
| Python and JavaScript SQL | The stages of `sql_distributed`, as in the Rust rows | Everything the Rust rows keep on the driver, plus converting rows to JSON or Python objects | `crates/atomic-py/tests/test_sql_distributed.py`, `crates/atomic-js/test/sql_distributed.test.ts` (both run without workers); the cluster path is `test_sql_cluster` |
| Python and JavaScript graph (`Graph`) | Nothing: the constructor builds its own local `Context` | Every algorithm and the custom Pregel loop (`run_pregel`, `runPregelF64`) | `crates/atomic-py/src/graph.rs` (`Context::local()`), `crates/atomic-py/tests/test_graph.py`, `crates/atomic-js/test/graph.test.ts` |
| Python and JavaScript DStream (`StreamingContext`) | Nothing: the binding runs its own batch loop in the process | The batch loop and every operator | `crates/atomic-py/tests/test_streaming.py`, `crates/atomic-js/test/streaming.test.ts` |
| Python and JavaScript structured streaming | As the Rust structured streaming row, because the context is built with `Context::from_env()` | As the Rust row | `crates/atomic-py/src/structured.rs` |

## Details

### RDD `_task` transforms

In distributed mode `map_task`, `filter_task`, `flat_map_task` and `map_partitions_task`
append a step to a staged plan. An action sends the whole chain to workers as one
`TaskEnvelope` per partition (`Context::dispatch_pipeline`). A staged plan is also an RDD
node: a transform that cannot run on workers, such as a closure `map`, reads the plan's
result on the driver, and the next `_task` transform starts a new plan.

### Shuffles

The driver runs each pending shuffle-map stage first. The reduce side runs on workers as one
`ShuffleReduce` task per reduce partition when the reduce is a registered task. The scheduler
binds the map output locations when it dispatches the task, and a lost output fails the task
with `FetchFailed`; the scheduler reruns only the lost map tasks and then the reader. The
[Shuffle](/architecture/shuffle/) page lists the reduce kinds and the registration each needs.
A closure transform between two shuffles puts that hop back on the driver.

### SQL

`sql()` plans the query and runs every operator in the driver process. Its speed and the
size of data it handles are bounded by one machine.

`sql_distributed()` splits the physical plan into stages at the nodes that move rows between
partitions (hash repartition, coalesce, sort-preserving merge) and serializes each stage with
`datafusion-proto`. The scheduler sends one `SqlStage` task per output partition through the
same dispatch path as every other task. A non-final stage stores its output as Arrow IPC
buckets in the worker's shuffle cache, and a downstream task fetches its bucket from every
upstream task through its own `ShuffleFetcher`. The final stage returns its rows to the
driver. A lost upstream output fails the reader with `FetchFailed`, and the scheduler reruns
only the lost upstream tasks. `QueryLimits` apply per task (memory pool with spill, timeout,
row cap) and to the whole job (timeout, row count). Cancelling the job stops the tasks on the
workers. See [SQL and DataFrames](/guides/sql/) for tables, object stores and UDFs.

Platform rules apply to every SQL row: driver and workers must run the same `atomic` build
with the same DataFusion and Arrow versions, and may differ in CPU architecture and operating
system ([Mixed architectures](/guides/deployment/#mixed-architectures)).

### DStream

The batch loop runs on a driver thread. Each batch builds RDDs and runs the registered output
operations on the driver. `DistributedSource` reads and `map_with_state` shard merges use
workers. A `StreamingContext` checkpoint records batch timing only: when it was taken, the
batch duration and the last completed batch. DStream operator state (`update_state_by_key`,
window history) restarts empty.

### Structured streaming

Each micro-batch reads the source, runs the SQL (DataFusion) and writes the sink on the driver.
The window, session and join engines keep their state on the driver unless `.distributed(n)`
shards it across workers, where a registered state-merge task applies the per-batch partials.
Checkpoints carry state, source offsets and the watermark for the stateless, windowed and
distributed windowed paths; the session, join, deduplication and map-groups queries return
`StructuredError::CheckpointUnsupported` when a checkpoint directory is set. See
[Structured streaming](/guides/structured-streaming/).

### Graph

Each superstep collects the merged messages and the new vertex set to the driver and
re-parallelizes them, so graph size is bounded by driver memory.
