# atomic-sql

SQL query layer for the Atomic distributed compute framework.

**DataFusion** handles SQL parsing and query optimization.  
**atomic-compute** handles parallel data materialization across partitions.

Two execution paths exist:

- `sql()` plans and runs every operator on the driver. The leaf scan of an RDD-backed table
  reads its partitions through atomic-compute's driver scheduler, and Parquet, CSV and JSON
  files are read by DataFusion on the driver.
- `sql_distributed()` splits the physical plan into stages and runs them as tasks on the
  workers of a distributed `Context`. Scans read their own files on the workers, partial
  aggregates and joins run there, stage outputs move between workers through their shuffle
  stores, and only the final stage's rows return to the driver. See [Distributed SQL](#distributed-sql).

See the execution matrix in the documentation for what runs where.

---

## Usage

### Standalone mode (no compute context)

Register pre-loaded Arrow `RecordBatch`es directly and query them:

```rust
use atomic_sql::context::AtomicSqlContext;

#[tokio::main]
async fn main() -> atomic_sql::errors::Result<()> {
    let ctx = AtomicSqlContext::new();

    // Register in-memory data
    ctx.register_batches("orders", batches)?;

    // Run SQL — DataFusion executes entirely in-process
    let df = ctx.sql("SELECT customer_id, SUM(amount) FROM orders GROUP BY 1").await?;
    df.show().await?;
    Ok(())
}
```

You can also register files directly:

```rust
ctx.register_parquet("events", "data/events.parquet", Default::default()).await?;
ctx.register_csv("users", "data/users.csv", Default::default()).await?;
```

### With atomic-compute (parallel RDD-backed execution)

Register a `TypedRdd<RecordBatch>` as a SQL table. Each RDD partition is
materialized in parallel via atomic's scheduler when the query runs.

```rust
use std::sync::Arc;
use atomic_compute::context::Context;
use atomic_compute::env::Config;
use atomic_sql::context::AtomicSqlContext;

#[tokio::main]
async fn main() -> atomic_sql::errors::Result<()> {
    // Build an atomic-compute context (local mode — can also be distributed)
    let config = Config::local();
    let sc = Arc::new(Context::new_with_config(config).unwrap());

    // Parallelize data into an RDD (4 partitions)
    let batches: Vec<RecordBatch> = /* ... */;
    let rdd = sc.parallelize_typed(batches, 4);

    // Create SQL context backed by the compute context
    let ctx = AtomicSqlContext::with_compute(Arc::clone(&sc));

    // Register the RDD as a table — schema is inferred automatically. With a distributed
    // context the partitions are stored on the workers (see "RDD tables and cached tables").
    ctx.register_rdd("events", rdd)?;

    // Run SQL — `sql()` reads the partitions through the driver; `sql_distributed()` scans
    // them on the workers that hold them
    let df = ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
    let results = df.collect().await?;
    Ok(())
}
```

---

## Data flow

```text
TypedRdd<RecordBatch>  ──register_rdd()──►  RegisteredTable (in catalog)
                                                    │
AtomicSqlContext.sql("SELECT ...")                  │
        │                                           │
        ▼                                           │
DataFusion: SQL → LogicalPlan → Optimizer           │
        │                                           │
        ▼                                           │
DataFusion: PhysicalPlan (leaf = RddScanExec) ◄────┘
        │
        ├─ RddScanExec.execute(0) → atomic-compute scheduler → thread/worker
        ├─ RddScanExec.execute(1) → atomic-compute scheduler → thread/worker
        └─ RddScanExec.execute(N) → atomic-compute scheduler → thread/worker
                │
                ▼
        DataFusion: Filter / Project / Aggregate / Join  (Arrow batches)
                │
                ▼
        DataFrame.collect() → Vec<RecordBatch>

AtomicSqlContext.sql_distributed("SELECT ...")      (staged planning)
        │
        ▼
DataFusion: PhysicalPlan (leaf = TableScanExec), split into stages
        │
        └─ scan task i, pinned to the worker that holds partition i
```

---

## Key types

| Type | Description |
| --- | --- |
| `AtomicSqlContext` | Primary entry point. Wraps DataFusion `SessionContext`. |
| `AtomicSqlContext::new()` | Standalone mode — no atomic-compute context. |
| `AtomicSqlContext::with_compute(sc)` | RDD-backed mode — uses atomic-compute for parallel scan. |
| `AtomicSqlContext::register_rdd(name, rdd)` | Register a `TypedRdd<RecordBatch>` as a SQL table; on a distributed context its partitions are stored on the workers. |
| `AtomicSqlContext::register_rdd_on_driver(name, rdd)` | The driver-only table: `sql_distributed` refuses it with `DriverOnly`. |
| `AtomicSqlContext::register_cached_table(name, sql)` | Run a query as stages and keep its result on the workers as a table. |
| `AtomicSqlContext::drop_cached_table(name)` | Remove a cached table and free its worker storage. |
| `AtomicSqlContext::table_locations(name)` | The worker that holds each partition of an RDD or cached table. |
| `AtomicSqlContext::register_object_store(url, spec)` | Make `s3://bucket/...` URLs resolve through a store on the driver and the workers. |
| `AtomicSqlContext::register_batches(name, batches)` | Register in-memory batches (standalone). |
| `DataFrame` | Lazy result of a SQL query. Call `.collect()` to execute. |
| `RddTableProvider` | DataFusion `TableProvider` backed by an atomic RDD. |
| `RddScanExec` | DataFusion `ExecutionPlan` leaf that runs one RDD partition via atomic, on the driver. |
| `TableScanExec` | Serializable leaf that scans partition `i` of an RDD or cached table through a `TableSource` in the task's session. |

---

## Query limits

`QueryLimits` caps a context's queries. Build a context with the builder:

```rust
use std::time::Duration;
use atomic_sql::{AtomicSqlContext, QueryLimits};

let ctx = AtomicSqlContext::builder()
    .limits(
        QueryLimits::default()
            .with_memory_bytes(512 * 1024 * 1024)
            .with_spill_dir("/var/tmp/atomic-spill")
            .with_max_rows(100_000)
            .with_timeout(Duration::from_secs(30)),
    )
    .build()?;
```

| Limit | Behavior when exceeded |
| --- | --- |
| `memory_bytes` | Operators share a `FairSpillPool` and spill to `spill_dir`. A query that cannot make progress fails with `AtomicSqlError::MemoryLimitExceeded`. |
| `max_rows` | `DataFrame::collect` fails with `AtomicSqlError::RowLimitExceeded`. The result is never truncated. |
| `timeout` | The action fails with `AtomicSqlError::Timeout` and its stream is dropped. Cancellation takes effect when an operator yields to the runtime. |

`AtomicSqlContext::builder()` accepts `.config(..)`, `.compute(..)` and `.limits(..)`. The
constructors `new`, `with_config` and `with_compute` still work.

---

## Distributed SQL

```rust
let sc = Context::new_with_config(Config::distributed_driver(local_ip, workers))?;
let ctx = AtomicSqlContext::builder()
    .compute(sc)
    .limits(QueryLimits::default().with_max_rows(100_000).with_timeout(Duration::from_secs(60)))
    .build()?;
ctx.register_parquet("lineitem", "/shared/tpch/lineitem", Default::default()).await?;
let result = ctx.sql_distributed("SELECT l_returnflag, SUM(l_quantity) FROM lineitem GROUP BY 1").await?;
// result.batches, result.stages (per-stage tasks, reruns, workers), result.plan
```

What runs where:

| Step | Where |
| --- | --- |
| SQL parsing, optimization, physical planning, stage splitting, plan serialization | Driver |
| File scans (one task per DataFusion file group), filters, projections, partial aggregates, hash joins, per-partition sorts and windows | Workers |
| Scans of RDD tables and cached tables (one task per partition, on the worker that holds it) | Workers |
| Stage output | Arrow IPC buckets in the producing worker's shuffle store, served by its `ShuffleManager` over HTTP |
| Reading a stage's input | The consuming worker, through its `ShuffleFetcher`, from every upstream task |
| Final stage | A worker; its rows return to the driver in the task result |
| `sql()`, driver-only RDD tables, `register_batches` tables read through `sql()` | Driver |

How a stage task runs. The driver encodes each stage plan with `AtomicPhysicalCodec`
(`datafusion-proto` bytes, opaque to the transport) and the scheduler sends one `SqlStage`
task per output partition. The worker decodes the plan, builds a session with
`configure_session` and a `ShuffleStageInput`, executes partition `task_index`, and stores each
bucket of the stage writer under `(shuffle_id, task, bucket)` in the consolidated layout of the
shuffle cache. Every task stores every bucket, an empty bucket as a zero-length value, so a
missing key means a lost output, never an empty bucket. A reader that cannot fetch a bucket
fails with `FetchFailed` naming the upstream task. The scheduler then reruns every task of that
stage whose output was on the same server, and retries the reader. Only the lost tasks rerun.

Limits, enforced per task on the worker and for the whole job on the driver:

| `QueryLimits` | Effect in distributed mode |
| --- | --- |
| `memory_bytes` | Memory pool of each task (not of the query). Operators spill to `ATOMIC_SQL_SPILL_DIR` (default `<tmp>/atomic-sql-spill`); a task that cannot make progress fails with `MemoryLimitExceeded`. The worker keeps running. |
| `max_rows` | A result task over the cap fails with `RowLimitExceeded`; the driver also checks the total. |
| `timeout` | Budget of every task and of the whole job; the job fails with `Timeout`. |

`sql_distributed_with(query, &limits, options)` takes the limits and the statement rules per
call. `limits` replaces the context's own for that query. `options` is a DataFusion `SQLOptions`:
pass `atomic_sql::read_only_options()` for SQL from an untrusted caller, and DDL, DML, `COPY`
and session statements fail with `AtomicSqlError::NotAllowed` before anything runs.
`explain_stages_with` takes the same options. `AtomicSqlError::kind()` returns a `SqlErrorKind`
(`memory_limit`, `row_limit`, `timeout`, `driver_only`, `unsupported`, `not_allowed`,
`cancelled`, `stage`, `distributed`, `sql`, `other`), the names the Node and Python bindings
expose. With no workers, the timeout and the memory limit apply to the in-process run too.

Cancelling the job (`Context::cancel_job`) or losing the driver closes the connection to each
worker, and the worker stops the running stage task.

Limits and gaps:

- `sql_distributed` returns `AtomicSqlError::DriverOnly` for a plan that contains
  `RddScanExec`, which only `register_rdd_on_driver` or a hand-registered `RddTableProvider`
  produces. Tables from `register_rdd` and `register_cached_table` are scanned on the workers.
- Workers must open the same paths or object-store URLs the driver registered. Local and shared
  filesystem paths and the `Local` store spec are tested through worker processes. S3 stores
  come from `register_object_store`; their credentials come from each process's environment and
  never from the plan. The S3 path is not covered by a test that runs in CI (see
  [Object stores](#object-stores)).
- A table registered from in-memory batches is embedded in the serialized plan of every stage
  that reads it. Keep such tables small; a plan larger than the frame cap
  (`ATOMIC_MAX_FRAME_LEN`) fails with a typed error.
- Only scalar UDFs registered with `register_scalar_udf!` are available on workers; see
  [Scalar UDFs by name](#scalar-udfs-by-name). A plan that names any other UDF fails to decode
  on the worker with a typed error.
- Plan nodes outside the splitter's list are refused with `SplitError::Unsupported`. Workers
  also refuse write nodes (`DataSinkExec`).
- Driver and workers must run the same `atomic` build, and the same DataFusion and Arrow
  versions. They may run different CPU architectures and operating systems within the supported
  set (64-bit little-endian: aarch64 and x86_64, Linux and macOS): bucket assignment uses the
  fixed hash described under [Bucket hash](#bucket-hash), not DataFusion's, whose algorithm is an
  implementation detail that changes between releases. The worker handshake refuses a different
  endianness, pointer width, wire schema, `atomic`, DataFusion or Arrow version at registration,
  naming the field. The support is established by golden vectors and an independent reference
  implementation, run on aarch64 and on x86_64 (under Rosetta), and by the SQL cluster corpus run
  with an arm64 driver and x86_64 workers and the reverse (both on one Mac, over loopback; see
  `tests/test_sql_cluster.rs`, `test_mixed_workers` and `test_mixed_driver`). A cluster of
  separate aarch64 and x86_64 machines has not been run.
- A final-stage task returns its rows in one transport frame, capped by `ATOMIC_MAX_FRAME_LEN`
  (64 MiB by default). Set `max_rows` so a large result fails with a typed error instead.
- Without `QueryLimits::timeout`, the driver waits for each task at most the scheduler's task
  timeout (300 s by default). With `timeout` set, each task waits for that limit plus 10 s instead,
  so set it for queries that legitimately run longer.
- Shuffle output of a finished query stays in the workers' shuffle caches until the worker
  restarts. There is no per-job cleanup yet.
- Each reader fetches all upstream buckets before decoding; fetched bytes are not charged to
  the task's memory pool. There is no in-flight cap on fetches.
- A sorted `DataSourceExec` loses `sort_order_for_reorder` and `reverse_row_groups` across
  `datafusion-proto` 54.1. The differential corpus passes; the semantic effect is not otherwise
  verified.

### RDD tables and cached tables

`register_rdd` and `register_cached_table` make tables whose partitions live on the workers.
Both are scanned by `TableScanExec`, a plan leaf that serializes `(table_id, schema,
partition_count, projection, source)` and nothing else. At execution the worker installs a
`TableSource` in the task's `SessionConfig`, the way it installs a `StageInput`, so the same plan
bytes run on any worker, or in the driver process under `LocalStageRunner`.

| | RDD table | Cached table |
| --- | --- | --- |
| Source kind | `RddCache { rdd_id }` | `StageOutput { shuffle_id }` |
| Stored | Arrow IPC bytes of each partition in the worker's partition cache, by the engine's `Cache` step | The final stage's output, one map output per task, bucket 0, in the worker's shuffle store |
| Scan | One task per partition, pinned to the holder | The same |
| Lost partition | `TableMiss` reply; the driver recomputes the partition from the RDD lineage and stores it on a worker | `TableMiss` reply; the stored job reruns the producing task of that partition (its upstream stages rerun in full) |
| Freed by | `deregister_table`, replacement, dropping the context | `drop_cached_table`, `deregister_table`, replacement, dropping the context |

```rust
ctx.register_rdd("events", rdd)?;
let cached = ctx.register_cached_table("per_user", "SELECT user_id, COUNT(*) AS n FROM events GROUP BY 1").await?;
let result = ctx.sql_distributed("SELECT n, COUNT(*) FROM per_user GROUP BY n").await?;
println!("{:?}", ctx.table_locations("per_user")?);
ctx.drop_cached_table("per_user").await?;
```

Placement is checked, not assumed: a scan stage of an RDD table ran exactly where
`table_locations` says the partitions are, and the non-final stages returned no bytes to the
driver (`tests/test_sql_tables.rs`).

Lifetime and cleanup. A table is not tied to a query or a job, and no cleanup runs per job.
Worker storage is process memory, so a worker restart loses what it held; the next scan of a lost
partition rebuilds it. A table is released when it is dropped, replaced, deregistered, or when its
`AtomicSqlContext` is dropped (the drop waits at most ten seconds for the holders). Release is a
task sent to each holder (`atomic-sql::table_op`), over the same authenticated, optionally
mTLS connection as every other task; the shuffle server gains no route. A context that dies
without dropping leaves its tables on the workers until they restart.

Limits:

- One table partition per task. A task whose plan would read partitions of two tables (for
  example a hand-built cross join of two scans) is refused with `AtomicSqlError::Unsupported`.
  Joins hash-repartition both sides into separate stages, so SQL does not hit this. `UNION ALL`
  works: each task reads one side.
- `register_rdd` computes the RDD on the driver, one partition at a time, to store it. The RDD
  must compute without a shuffle stage.
- `sql()` (the driver path) cannot read a cached table that lives on workers; it fails and names
  `sql_distributed`.
- RDD partitions share the worker's partition cache, an LRU of 1024 partitions. A partition it
  evicts is recomputed on the next scan, so a table larger than the cache works but recomputes.
- Table scans do not push filters or limits down.
- The Python and JavaScript bindings do not expose these calls yet.

### Object stores

`register_object_store(scheme_url, ObjectStoreSpec)` registers `s3://bucket` on the driver's
session, and records its spec so every stage plan carries it. Plan bytes are a `StageBlob`
(`distributed/blob.rs`, prost, opaque to the rkyv layer):

```text
StageBlob { stores: [StoreSpec { url, kind, region?, endpoint?, allow_http, virtual_hosted_style, root? }],
            tables: [TableRef { table_id, source, source_id }],
            plan:   datafusion-proto bytes }
```

A worker decodes the blob first, builds each store in its own process, registers it with the
task's `RuntimeEnv`, and only then decodes the plan, so `s3://` URLs in `DataSourceExec` resolve.
It also refuses a plan that scans a table its blob does not declare. Bytes without the blob magic
decode as a bare plan.

The spec has no credential field. `AmazonS3Builder::from_env()` supplies `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, web identity and instance profile credentials in
every process that builds the store. A test plants a canary credential in the environment and
asserts it appears in no plan bytes, spec or debug output. Unknown schemes fail with
`ObjectStoreError::UnknownScheme`; a URL with a path fails with `InvalidUrl`.

`ObjectStoreSpec::Local { root }` (`local://name`) exists so the worker-side path runs without
S3. A process accepts it only when `ATOMIC_ALLOW_LOCAL_STORE_SPEC=1`; a worker without the
variable refuses a plan that carries one (`unsupported`).

Running the S3 test against MinIO:

```bash
docker run -d -p 9000:9000 -e MINIO_ROOT_USER=minio -e MINIO_ROOT_PASSWORD=minio12345 \
    minio/minio server /data
# create the bucket once, for example with the mc client
mc alias set local http://127.0.0.1:9000 minio minio12345 && mc mb local/atomic-test

cargo build --release -p atomic-engine --bin integration
ATOMIC_TEST_S3_ENDPOINT=http://127.0.0.1:9000 ATOMIC_TEST_S3_BUCKET=atomic-test \
ATOMIC_TEST_S3_ACCESS_KEY=minio ATOMIC_TEST_S3_SECRET_KEY=minio12345 \
ATOMIC_TEST_S3_REGION=us-east-1 \
    cargo test --release -p atomic-engine --test test_sql_tables -- --ignored test_s3_minio
```

The test writes TPC-H-shaped Parquet files under a unique prefix of the bucket, registers them
through `register_object_store`, and compares distributed queries with plain DataFusion. With
the variables unset it prints what to set and passes. The S3 path has not been run against a
live endpoint in this repository's development; the same worker code runs under the `Local`
kind.

### Scalar UDFs by name

A scalar UDF can appear in a distributed plan if the driver and every worker binary
register it at compile time. The plan carries only the UDF's name; each process builds the
function from its own registry.

```rust
use atomic_sql::register_scalar_udf;

fn double_it() -> ScalarUDF { /* create_udf("double_it", ...) or ScalarUDF::new_from_impl(..) */ }

register_scalar_udf!("double_it", || double_it());
```

- The name must equal the `name()` of the UDF the constructor builds, and must not collide
  with a built-in function. `AtomicSqlContext::new`, `with_config`, `with_compute` and the
  builder register every UDF of the binary on their session. A context made with
  `from_session` does not; call `atomic_sql::udf_registry::register_scalar_udfs` on it.
- Each registration also submits a task-registry entry named `sql_udf::<name>`, so it is part
  of the registry fingerprint. A worker built without the UDF, or with a different constructor
  expression, advertises another fingerprint and is refused at registration. The hash covers
  the tokens of the constructor expression, not the functions it calls: rename the UDF when
  only a callee changes.
- A plan that names a UDF the worker does not have (for example one registered only on the
  driver's session with `register_udf`) fails with a typed decode error that names it.
- Scalar UDFs only. Aggregate and window UDFs, Python UDFs and JavaScript UDFs are not
  shipped.

Node and Python expose the same call: `SqlContext.sqlDistributed(sql, { memoryBytes, maxRows,
timeoutMs })` in `@atomic-compute/js` and `SqlContext.sql_distributed(sql, memory_bytes=,
max_rows=, timeout_ms=)` in `atomic-compute`. Both always apply the read-only options.

## Distributed stages

The `stages` module cuts a DataFusion physical plan into stages that run as independent tasks.
It owns the plan machinery: splitting, the exchange nodes, the codec and an in-process runner.
Scheduling lives in `atomic-scheduler` (`DistributedScheduler::run_sql_job`) and the worker
handler in `distributed/`.

| Item | Role |
| --- | --- |
| `StageSplitter::split(plan)` | Returns a `StagedQuery` of `Stage`s in dependency order. Fails with `SplitError::Unsupported { node, .. }` instead of returning a plan it cannot show to be equivalent. |
| `StageWriterExec` | Stage root. Writes each task's rows as Arrow IPC blobs, one per output bucket (hash, passthrough, single). |
| `StageReaderExec` | Stage leaf. Reads one bucket of an upstream stage through a `StageInput` found in the task's `SessionConfig`, so a serialized plan runs anywhere. |
| `TableScanExec` | Stage leaf. Scans partition `i` of an RDD or cached table through a `TableSource` in the task's `SessionConfig`. |
| `AtomicPhysicalCodec` | `PhysicalExtensionCodec` for the stage nodes and `TableScanExec`. `encode_plan` and `decode_plan` produce opaque `datafusion-proto` bytes. |
| `LocalStageRunner` | Runs a `StagedQuery` in process. It encodes and decodes every stage plan before each task. |
| `configure_session` / `plan_for_stages` | Disable dynamic filter pushdown and file-stream work stealing, which share state between partitions. |

`AtomicSqlContext::explain_stages(sql)` returns the stage plan as text.

Stages end at `CoalescePartitionsExec`, `SortPreservingMergeExec` and hash `RepartitionExec`.
Broadcast (`CollectLeft`) and nested-loop join build sides read a single-bucket stage. Joins
that emit unmatched build rows gather their probe side into one partition. Plan nodes outside
a fixed list are rejected.

### Bucket hash

A hash stage output sends row `r` to bucket `(h(r) * buckets) >> 64`, where `h` is the function
in `stages/stable_hash.rs`. It is plain 64-bit integer arithmetic over canonical little-endian
bytes with fixed constants, so the same key lands in the same bucket on every target. Writers
on both sides of a join, and every map task of one stage, use it. Rules:

- Integers, dates, times, timestamps (unit and time zone ignored) and durations hash as their
  value sign-extended to 64 bits, so equal values of different widths agree.
- Floats widen to `f64`; every NaN hashes alike and `-0.0` hashes as `0.0`.
- Decimals hash as integers when the value fits 64 bits, otherwise as their bytes. The scale is
  not normalised; the planner gives both sides of a join one type.
- Strings and binary values hash their bytes. Dictionary arrays hash their decoded values.
- Structs, lists and maps hash their children recursively, lists and maps with their length.
- A null hashes as a fixed marker at any depth.
- Several key columns combine in order. Union and run-end encoded keys are refused by the
  splitter (`SplitError::Unsupported`) instead of being hashed some other way.

The splitter also checks that the inputs of a partitioned hash join, a sort-merge join and an
interleave have the same number of buckets and key columns.

`tests/stable_hash.rs` pins the 64-bit hash and the buckets for 7 and 64 of representative values
(a table of golden vectors) and compares the vectorized implementation with an independent scalar
reference over random arrays of every supported type. `tests/stable_hash_bench.rs` (ignored; run
with `--release`) times it against DataFusion's hashing.

The differential tests in `tests/stages_corpus.rs` and `tests/stages_random.rs` compare every
query against plain DataFusion. `ATOMIC_SIM_CASES` sets the generated case count (default 128)
and `ATOMIC_SQL_SF` the TPC-H scale factor (default 0.002).

### Attribution

The cut points and the writer/reader pairing follow the static planner of Apache DataFusion
Ballista (`ballista-scheduler`, `src/planner.rs`), licensed under Apache-2.0. The
`make_empty_exec_serde_safe` rewrite in `stages/splitter.rs` is ported from the same file.
Atomic depends on `datafusion-proto` only, not on Ballista.
