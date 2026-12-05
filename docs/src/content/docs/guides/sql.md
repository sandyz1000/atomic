---
title: SQL and DataFrames
description: Run SQL queries over Arrow data and RDD-backed tables with atomic-sql.
---

`atomic-sql` runs SQL and DataFrame queries on [Apache
DataFusion](https://github.com/apache/datafusion). DataFusion provides SQL
parsing, logical planning, an optimizer, and physical execution over Apache
Arrow `RecordBatch` columns. `atomic-sql` adds the context, table providers, and
the bridge to RDD-backed data.

## Standalone queries

Register a file as a table and query it:

```rust
use atomic_sql::AtomicSqlContext;

let ctx = AtomicSqlContext::new();
ctx.register_parquet("orders", "data/orders.parquet", Default::default()).await?;
let df = ctx.sql("SELECT customer_id, SUM(amount) FROM orders GROUP BY 1").await?;
df.show().await?;
```

Parquet, CSV, and JSON readers are built in. Avro needs the `avro` cargo feature.

## Where SQL runs

`ctx.sql(..)` plans the query and runs every operator on the driver: scan, filter,
projection, aggregation, join and sort. Worker count does not change its speed or the size
of data it can handle. Parquet, CSV and JSON files are read by DataFusion's file sources on
the driver, and Python SQL UDFs run on the driver.

`ctx.sql_distributed(..)` runs the query as stages on the workers of a distributed
`Context`. Scans read their own files on the workers (one task per file group), partial
aggregates and joins run there, stage outputs move between workers through their shuffle
stores, and only the final stage's rows return to the driver:

```rust
let sc = Context::new_with_config(Config::distributed_driver(local_ip, workers))?;
let ctx = AtomicSqlContext::builder()
    .compute(sc)
    .limits(QueryLimits::default().with_max_rows(100_000).with_timeout(Duration::from_secs(60)))
    .build()?;
ctx.register_parquet("events", "/shared/events", Default::default()).await?;

let result = ctx.sql_distributed("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
println!("{}", result.plan);      // the stages
for stage in &result.stages {     // tasks, reruns, which workers ran them
    println!("{stage:?}");
}
```

Requirements and limits:

- Every worker must open the same paths or URLs. A shared filesystem path works. For object
  stores, register the store with `register_object_store` (see
  [Object stores](#object-stores)); credentials come from each worker's environment.
- Tables registered with `register_rdd` and `register_cached_table` are scanned on the workers
  that hold their partitions (see [RDD tables and cached tables](#rdd-tables-and-cached-tables)).
  A table registered with `register_rdd_on_driver` holds the RDD in driver memory, and
  `sql_distributed` returns `AtomicSqlError::DriverOnly` for a query that scans it.
- A table registered from in-memory batches is embedded in every stage plan that reads it;
  keep it small.
- Scalar UDFs registered with `register_scalar_udf!` in the driver and worker binary can be
  used by name (see below). Any other UDF, and every Python or JavaScript UDF, is not
  shipped; a plan that names one fails on the worker with a typed error.
- Driver and workers must be the same build and architecture.
- Without workers (a local `Context` or none), `sql_distributed` runs the staged plan in
  the driver process.
- A worker lost mid-query costs only the tasks it held: the scheduler reruns them and
  retries the readers. Shuffle output of a finished query stays in the workers' shuffle
  caches until the worker restarts.

### Scalar UDFs by name

```rust
use atomic_sql::register_scalar_udf;

register_scalar_udf!("double_it", || double_it_udf());   // fn() -> ScalarUDF

let result = ctx.sql_distributed("SELECT k, SUM(double_it(v)) FROM t GROUP BY k").await?;
```

The plan carries the name; each worker builds the function from its own registry. The
registration is part of the registry fingerprint, so a worker built without it is refused
when it registers, and a changed constructor expression changes the fingerprint. The hash does
not cover functions the constructor calls, so rename the UDF when only a callee changes. Only
scalar UDFs are supported.

### From Node.js and Python

Both bindings expose the same call over a `Context`. Pass the `Context` to the SQL context so
it can reach the workers; without workers the staged plan runs in the process.

```typescript
const ctx = new Context();
const sql = new SqlContext(ctx);
sql.registerParquet("events", "/shared/events");
const result = await sql.sqlDistributed("SELECT user_id, COUNT(*) AS n FROM events GROUP BY user_id", {
  maxRows: 100_000, timeoutMs: 60_000, memoryBytes: 512 * 1024 * 1024,
});
result.rows; result.stages; result.plan; result.placement;   // "workers" or "driver"
```

```python
sql = SqlContext(Context())
sql.register_parquet("events", "/shared/events")
result = sql.sql_distributed("SELECT user_id, COUNT(*) AS n FROM events GROUP BY user_id",
                             max_rows=100_000, timeout_ms=60_000, memory_bytes=512 * 1024 * 1024)
result["rows"], result["stages"], result["plan"], result["placement"]
```

The statement check is the one `queryReadOnly` uses: DDL, DML, `COPY ... TO` and session
statements are rejected. A failure carries a `kind` (`memory_limit`, `row_limit`, `timeout`,
`driver_only`, `unsupported`, `not_allowed`, `cancelled`, `stage`, `distributed`): a `kind`
property and an `ATOMIC_SQL_<KIND>` `code` on the JavaScript error, a subclass of `SqlError`
with a `kind` attribute in Python. `explainStages(sql)` / `explain_stages(sql)` return the stage
plan without running it. The row cap fails the query; it never truncates.

Tables registered from an RDD in these bindings are copied into driver memory as batches and
embedded in the plan of every stage that reads them, so keep them small. The bindings do not
expose `register_cached_table` or `register_object_store` yet. The binding tests run
without workers; the worker path is tested through the Rust cluster tests, because workers must
be built from the same binary as the addon.

Limits from `QueryLimits` apply per task on the workers: `memory_bytes` is each task's
memory pool (operators spill to disk under it), `timeout` stops tasks and the job, and
`max_rows` fails a result that is too large. Each failure is a typed `AtomicSqlError`, and
the workers keep running. See the [Execution Matrix](/architecture/execution-matrix/).

## RDD tables and cached tables

### RDD tables

`register_rdd` makes a `TypedRdd<RecordBatch>` a table. With a distributed `Context` it stores
every partition in a worker's partition cache, using the engine's own `Cache` step, and the
scheduler remembers which worker holds which partition. In `sql_distributed` the table scan is
a `TableScanExec` leaf that names the table, never its bytes; the stage has one task per
partition, and task `i` is pinned to the worker that holds partition `i`.

```rust
let sc = Context::new_with_config(Config::distributed_driver(local_ip, workers))?;
let rdd = sc.parallelize_typed(batches, num_partitions);

let ctx = AtomicSqlContext::with_compute(Arc::clone(&sc));
ctx.register_rdd("events", rdd)?;          // partitions are now stored on the workers
let result = ctx.sql_distributed("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
println!("{:?}", ctx.table_locations("events")?);   // the worker of each partition
```

- The RDD is computed on the driver, one partition at a time, to be stored. It must compute
  without a shuffle stage (a `TypedRdd<RecordBatch>` from `parallelize_typed` or closure
  transforms does).
- A worker that lost a partition (restart, cache eviction) answers the scan with a typed
  miss. The scheduler recomputes that partition from the RDD lineage on the driver, stores it
  on a worker, and retries the scan task.
- RDD partitions share the worker's partition cache, an LRU of 1024 partitions. A partition it
  evicts is recomputed on the next scan.
- Without workers the same plan runs in the driver process and reads the RDD through its
  lineage.
- `sql()` still scans an RDD table on the driver, through `RddScanExec`, as before. It does
  not use the stored partitions.
- A query stage may scan at most one table partition per task. A `UNION ALL` of two tables
  is fine, because each task reads one side; a plan whose single task would read partitions
  from two tables is refused with `AtomicSqlError::Unsupported`.
- The table is freed on the workers by `deregister_table`, by replacing it with another
  table of the same name, and when the `AtomicSqlContext` is dropped.

### Cached tables

`register_cached_table(name, sql)` runs a query as stages and keeps its result as a table. The
final stage stores each task's output on the worker that ran it, in the worker's shuffle store
under `(table_id, task, 0)`, and returns nothing to the driver. A later query scans the table
with one task per stored partition, pinned to its holder.

```rust
let cached = ctx
    .register_cached_table(
        "revenue",
        "SELECT l_orderkey, SUM(l_extendedprice) AS revenue FROM lineitem GROUP BY l_orderkey",
    )
    .await?;
println!("{} partitions, {:?}", cached.partitions, cached.placement);

let result = ctx
    .sql_distributed("SELECT o_orderpriority, SUM(revenue) FROM revenue JOIN orders ON l_orderkey = o_orderkey GROUP BY 1")
    .await?;
ctx.drop_cached_table("revenue").await?;     // frees the workers' storage
```

`register_cached_dataframe(name, df)` does the same for a `DataFrame`.

Lifetime. A cached table is not tied to a query or a job. It lives until `drop_cached_table`,
`deregister_table`, a replacement under the same name, or the end of the `AtomicSqlContext`
(whose `Drop` asks every holder to release it, waiting at most ten seconds). Worker storage is
process memory: a worker that restarts has lost its partitions. A lost partition is rebuilt
by rerunning its producing task from the plan the table keeps; the stages that feed it rerun
too. There is no time-based cleanup of table storage and no per-job cleanup of shuffle data
in this release, so tables of a context that died without dropping them stay on the workers
until they restart.

Limits: the driver-side `sql()` path cannot read a cached table that lives on workers (it
fails with a message naming `sql_distributed`); `register_cached_table` accepts queries only.

## Object stores

`register_object_store("s3://bucket", ObjectStoreSpec::s3()...)` makes `s3://bucket/...` URLs
resolve through an S3-compatible store, on the driver and on every worker that runs the query:

```rust
ctx.register_object_store(
    "s3://warehouse",
    ObjectStoreSpec::s3().region("us-east-1").endpoint("http://minio:9000").allow_http(true).into(),
)?;
ctx.register_parquet("events", "s3://warehouse/events/", Default::default()).await?;
let result = ctx.sql_distributed("SELECT COUNT(*) FROM events").await?;
```

The spec holds the region, an optional endpoint, `allow_http` and `virtual_hosted_style`. It
never holds credentials. The spec travels to the workers inside each stage's plan bytes, and
the driver and every worker build the store from their own environment with
`AmazonS3Builder::from_env()`: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, a web identity
token file, or an instance profile. Start each worker with the credentials it needs. Plans, specs
and error messages carry no credential. An unknown scheme (`gs://`) or a URL with a path fails
with a typed `AtomicSqlError::ObjectStore`.

`ObjectStoreSpec::Local { root }` maps `local://name` to a directory. A process accepts it only
with `ATOMIC_ALLOW_LOCAL_STORE_SPEC=1` (tests and development); a worker without the variable
refuses a plan that carries one, with an `unsupported` error.

Tested: the `Local` kind through real worker processes, the S3 store build and registration
offline, and the plan path. The S3 path against a live endpoint has a test that runs when
`ATOMIC_TEST_S3_*` is set (see the crate README); it has not been run against AWS.

## Python

```python
import atomic_compute

ctx = atomic_compute.SqlContext()
ctx.register_csv("orders", "data/orders.csv")

df = ctx.sql("SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id")
df.show()

df.write_parquet("/tmp/output/")
table = df.to_arrow()      # PyArrow table
```

## Types

| Type | Role |
|---|---|
| `AtomicSqlContext` | Entry point; wraps a DataFusion `SessionContext` |
| `DataFrame` | Lazy result; wraps a DataFusion `DataFrame` |
| `RddTableProvider` | Table backed by a live `TypedRdd<RecordBatch>` |

The row format is Arrow `RecordBatch` throughout. Custom optimizer rules and
physical operators are not added on top of DataFusion; its built-in rules and
operators handle planning and execution.
