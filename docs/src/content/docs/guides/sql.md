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

- Every worker must open the same paths or URLs. A shared filesystem path works; object
  stores need a worker binary that registers them (`atomic_sql::distributed::set_runtime_hook`),
  with credentials from the worker's environment. No object store beyond the local
  filesystem is tested.
- Tables registered from RDDs run on the driver: `sql_distributed` returns
  `AtomicSqlError::DriverOnly` ("RDD-backed tables run on the driver; distributed SQL reads
  files"). Use `sql()` for them.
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
embedded in the plan of every stage that reads them, so keep them small. The binding tests run
without workers; the worker path is tested through the Rust cluster tests, because workers must
be built from the same binary as the addon.

Limits from `QueryLimits` apply per task on the workers: `memory_bytes` is each task's
memory pool (operators spill to disk under it), `timeout` stops tasks and the job, and
`max_rows` fails a result that is too large. Each failure is a typed `AtomicSqlError`, and
the workers keep running. See the [Execution Matrix](/architecture/execution-matrix/).

## RDD-backed tables

Register a `TypedRdd<RecordBatch>` as a table with `with_compute`. When a query runs,
`RddScanExec` reads one RDD partition per DataFusion partition by calling
`Context::run_job_with_partitions` on the driver scheduler. DataFusion then applies
filter, projection, aggregation, and join to the returned batches. The table provider
reads whole partitions: it does not push filters or limits into the RDD.

```rust
let sc = Context::local()?;
let rdd = sc.parallelize_typed(batches, num_partitions);

let ctx = AtomicSqlContext::with_compute(Arc::clone(&sc));
ctx.register_rdd("events", rdd)?;          // schema inferred from the first batch
let df = ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
df.show().await?;
```

The data flows from the RDD through a table provider into the DataFusion physical
plan, where each partition is a scan leaf:

```text
TypedRdd<RecordBatch>  ──register_rdd()──►  table provider
DataFusion physical plan (leaf = RddScanExec)
  ├─ execute(partition = 0) ── driver scheduler ──► RDD compute in the driver process
  └─ execute(partition = 1) ── driver scheduler ──► RDD compute in the driver process
DataFusion: Filter / Project / Aggregate / Join  →  DataFrame.collect()
```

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
