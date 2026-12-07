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
- Scalar, aggregate and window UDFs registered with `register_scalar_udf!`,
  `register_aggregate_udf!` and `register_window_udf!` in the driver and worker binary can be
  used by name, and Python and JavaScript scalar functions travel as source (see below). Any
  other UDF is not shipped; a plan that names one fails on the worker with a typed error.
- Driver and workers must run the same `atomic` build with the same DataFusion and Arrow
  versions. They may differ in CPU architecture and operating system; see
  [Mixed architectures](/guides/deployment/#mixed-architectures).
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
not cover functions the constructor calls, so rename the UDF when only a callee changes.

### Aggregate and window UDFs by name

```rust
use atomic_sql::{register_aggregate_udf, register_window_udf};

register_aggregate_udf!("weighted_avg", || weighted_avg_udaf());   // fn() -> AggregateUDF
register_window_udf!("running_total", || running_total_udwf());    // fn() -> WindowUDF
```

They follow the scalar rules: the plan carries the name, the registration is part of the
registry fingerprint (`sql_udaf::<name>`, `sql_udwf::<name>`), and a worker without it is refused
at registration. An aggregate runs in two phases. Each worker task folds its rows with
`update_batch` and emits the accumulator's `state()` columns, which cross the shuffle as Arrow;
the final stage rebuilds an accumulator, combines the states with `merge_batch` and calls
`evaluate`. Declare `state_fields` that describe `state()` exactly, and make `merge_batch`
associative and independent of arrival order. The stage tests run an aggregate with a
three-field state through the splitter, the codec, the in-process runner and `sql_distributed`,
and a two-worker cluster test compares two such aggregates with plain DataFusion. A window UDF
is tested through the codec and `sql_distributed` without workers, not on a cluster.

### Script UDFs: Python and JavaScript source in the plan

`register_script_udf` defines a scalar function from source text. The plan carries the
language, source and signature, and a worker rebuilds the function from them, so no worker
binary has to know it in advance.

```rust
use atomic_sql::{Language, ScriptUdfSpec};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::Volatility;

ctx.register_script_udf(ScriptUdfSpec {
    name: "net_price".into(),
    language: Language::JavaScript,
    source: "(price, discount) => price * (1 - discount)".into(),
    arg_types: vec![DataType::Float64, DataType::Float64],
    return_type: DataType::Float64,
    volatility: Volatility::Immutable,
})?;
let result = ctx.sql_distributed("SELECT region, SUM(net_price(price, discount)) FROM sales GROUP BY 1").await?;
```

Function contract. The SQL arguments reach the function positionally, once per row, and the
function runs once per Arrow batch in one sandbox call:

- JavaScript: one function expression, `(a, b) => a + b` or `function (a, b) { return a + b; }`.
  It runs in a fresh V8 isolate with no globals: no `require`, `import`, `process`, `fetch`,
  file system, timers or async.
- Python: one lambda, `lambda a, b: a + b`, or source that defines `def fn(a, b): ...` (named
  `fn`, otherwise the last `def`). Imports are limited to `math`, `json`, `re`, `datetime`,
  `statistics`, `collections`, `itertools`, `functools`, `decimal`, `fractions`, `string` and
  `operator`; `eval`, `exec`, `open` and `__import__` are removed. Python needs `python3` on the
  machine that runs it, and runs in a hardened subprocess per call.

Type mapping, the same in both languages:

| Arrow type | Type name | The function receives | The function returns |
| --- | --- | --- | --- |
| `Boolean` | `boolean` | `true` / `false` | a boolean |
| `Int8` .. `Int64`, `UInt8` .. `UInt64` | `int8` .. `int64`, `uint8` .. `uint64` | an integer | an integer in the type's range (a float such as `2.5`, or `2.0` from Python, is an error) |
| `Float32`, `Float64` | `float32`, `float64` | a finite number | any finite number |
| `Utf8`, `LargeUtf8` | `utf8`, `large_utf8` | a string | a string |
| `Binary`, `LargeBinary` | `binary`, `large_binary` | a base64 string (standard alphabet, padded) | a base64 string |
| `Date32` | `date32` | `"2024-01-31"` | an ISO-8601 date string |
| `Timestamp(unit, tz)` | `timestamp(us)`, `timestamp(ns, UTC)` (units `s`, `ms`, `us`, `ns`) | an ISO-8601 string; a zone-aware value carries its offset (`Z` for UTC) | an ISO-8601 string; without an offset it is read in the type's zone, or as naive when it has none |
| `Decimal128(p, s)` | `decimal(10, 2)` | a decimal string such as `"12.30"` | a decimal string that fits `p` and `s` |
| `NULL` (any type) | | `null` (`None`) | `null` (`None`) |

Nested types (list, struct, map) are refused at registration with kind `unsupported_type`.
Accepted aliases: `bool`, `tinyint`, `smallint`, `int`, `integer`, `bigint`, `long`, `float`,
`real`, `double`, `string`, `text`, `varchar`, `bytes`, `date`.
A NaN or infinite float cannot be sent to a function, and a function cannot return one: both
fail with a typed error. A JavaScript number holds integers exactly only up to 2^53 - 1, so a
64-bit integer beyond that fails in either direction with kind `bad_value` instead of rounding;
use Python, or pass the column as a string or decimal. Python integers are exact.

The name is lowercase letters, digits and underscores (at most 64), the function takes 1 to 16
arguments, and the source is at most 64 KiB. Registration checks the declaration, then
validates the source in the sandbox (size, syntax, and for Python the import allowlist), so a
bad function fails before any query runs. Registering a name again replaces the function. A
failure is an `AtomicSqlError::ScriptUdf { kind, message, line, column, row }`; `kind` is
`syntax`, `rejected`, `source_too_large`, `unsupported_type`, `invalid_spec`, `unavailable`,
`runtime`, `timeout`, `memory_limit`, `output_too_large`, `wrong_return_type`,
`not_serializable`, `bad_value` or `bad_result`. `row` and the "row N" in a `bad_value`
message are the 0-based index within the batch the function was called on, and no message
quotes row data. `dry_run_script_udf(spec, rows)` runs a declaration on sample argument rows
without registering it.

Where it runs. With no workers, or through `sql()`, the driver evaluates the function in the
sandbox; no gate is involved, and the sandbox limits still apply. A constant call such as
`SELECT net_price(1.0, 0.1)` is folded by the planner on the driver the same way. On a cluster,
a worker decodes the function only when code shipping is enabled on it
(`ATOMIC_ALLOW_CODE_SHIPPING=1`) and it has a non-empty auth token (`ATOMIC_AUTH_TOKEN`); it
shares that gate with every other shipped Python or JavaScript step. Otherwise the plan fails
before any row is read, with `AtomicSqlError::CodeShippingDisabled` whose message starts with
`code_shipping_disabled` (gate off) or `code_shipping_no_token` (gate on, no token). The worker
keeps running and the next query works. Script UDFs are data in the plan, not compiled code, so
they are not part of the registry fingerprint.

Limits. Each call runs under the sandbox limits: 60 s, 256 MiB, 64 MiB of output and 64 KiB of
source by default, lowered by `ATOMIC_CODE_TIMEOUT_SECS`, `ATOMIC_CODE_HEAP_MB`,
`ATOMIC_CODE_MAX_OUTPUT_MB` and `ATOMIC_CODE_MAX_SOURCE_BYTES`, and by the context's
`QueryLimits::timeout` at registration. `register_script_udf_with(spec, &limits)` lowers them
further for one function. The plan carries the limits the function was registered with; a worker
applies the lower of those and its own and never a higher one. An infinite loop, a memory bomb
and runaway recursion each return a typed error inside the limits, and the next query runs. When
`ATOMIC_AUDIT_LOG` names a file, every batch call appends one line (time, language, source hash
and source, row count, duration, outcome kind; never row data or error messages).

Speed. The session batch size (`AtomicSqlConfig::batch_size`, 8192 by default) is the knob: one
batch is one sandbox call, which creates a V8 isolate or a Python process. On a release build, 100,000
rows through `v => v * 3 + 1` took 0.11 s in JavaScript and 0.52 s in Python; the same JavaScript
function over batches of 1,024, 8,192 and 65,536 rows took 0.25 s, 0.054 s and 0.026 s.

JavaScript functions need the `js` cargo feature of `atomic-sql` (it pulls in V8); without it,
registering one fails with kind `unavailable`. The Python wheel does not embed V8, so Python
functions work there and JavaScript ones do not. From Node.js, `await sql.registerScriptUdf({
name, language, source, argTypes, returnType }, limitsJson?)` and `sql.dryRunScriptUdf(declaration,
rowsJson)`; from Python, `sql.register_script_udf(name, language, source, arg_types, return_type)`
and `sql.dry_run_script_udf(...)`. A rejection carries `kind` (`script_udf` or
`code_shipping_disabled`), `scriptKind` / `script_kind` (the tag above) and, where known, `line`,
`column` and `rowIndex` / `row_index`.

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
expose `register_cached_table` or `register_object_store`. The binding tests run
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
too. There is no time-based cleanup of table storage and no per-job cleanup of shuffle data,
so tables of a context that died without dropping them stay on the workers
until they restart.

Limits: the driver-side `sql()` path cannot read a cached table that lives on workers (it
fails with a message naming `sql_distributed`); `register_cached_table` accepts queries only.

## Object stores

`register_object_store("s3://bucket", ObjectStoreSpec::s3()...)` makes `s3://bucket/...` URLs
resolve through an S3-compatible store, on the driver and on every worker that runs the query:

```rust
ctx.register_object_store(
    "s3://warehouse",
    ObjectStoreSpec::s3().region("us-east-1").endpoint("http://rustfs:9100").allow_http(true).into(),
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
