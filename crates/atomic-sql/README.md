# atomic-sql

SQL query layer for the Atomic distributed compute framework.

**DataFusion** handles SQL parsing and query optimization.  
**atomic-compute** handles parallel data materialization across partitions.

DataFusion's optimizer produces a physical plan, and every operator of that plan runs on
the driver. The leaf scan of an RDD-backed table reads its partitions through
atomic-compute's driver scheduler. Parquet, CSV and JSON files are read by DataFusion on
the driver. See the execution matrix in the documentation for what runs where.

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

    // Register the RDD as a table — schema is inferred automatically
    ctx.register_rdd("events", rdd)?;

    // Run SQL — atomic-compute materializes partitions in parallel,
    // then DataFusion applies filter/aggregate/join operators
    let df = ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
    let results = df.collect().await?;
    Ok(())
}
```

---

## Data flow

```text
TypedRdd<RecordBatch>  ──register_rdd()──►  RddTableProvider (in catalog)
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
```

---

## Key types

| Type | Description |
| --- | --- |
| `AtomicSqlContext` | Primary entry point. Wraps DataFusion `SessionContext`. |
| `AtomicSqlContext::new()` | Standalone mode — no atomic-compute context. |
| `AtomicSqlContext::with_compute(sc)` | RDD-backed mode — uses atomic-compute for parallel scan. |
| `AtomicSqlContext::register_rdd(name, rdd)` | Register a `TypedRdd<RecordBatch>` as a SQL table. |
| `AtomicSqlContext::register_batches(name, batches)` | Register in-memory batches (standalone). |
| `DataFrame` | Lazy result of a SQL query. Call `.collect()` to execute. |
| `RddTableProvider` | DataFusion `TableProvider` backed by an atomic RDD. |
| `RddScanExec` | DataFusion `ExecutionPlan` leaf that runs one RDD partition via atomic. |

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

## Distributed stages

The `stages` module cuts a DataFusion physical plan into stages that run as independent tasks.
It covers plan machinery only. Scheduling and the shuffle store live elsewhere.

| Item | Role |
| --- | --- |
| `StageSplitter::split(plan)` | Returns a `StagedQuery` of `Stage`s in dependency order. Fails with `SplitError::Unsupported { node, .. }` instead of returning a plan it cannot show to be equivalent. |
| `StageWriterExec` | Stage root. Writes each task's rows as Arrow IPC blobs, one per output bucket (hash, passthrough, single). |
| `StageReaderExec` | Stage leaf. Reads one bucket of an upstream stage through a `StageInput` found in the task's `SessionConfig`, so a serialized plan runs anywhere. |
| `AtomicPhysicalCodec` | `PhysicalExtensionCodec` for both nodes. `encode_plan` and `decode_plan` produce opaque `datafusion-proto` bytes. |
| `LocalStageRunner` | Runs a `StagedQuery` in process. It encodes and decodes every stage plan before each task. |
| `configure_session` / `plan_for_stages` | Disable dynamic filter pushdown and file-stream work stealing, which share state between partitions. |

`AtomicSqlContext::explain_stages(sql)` returns the stage plan as text.

Stages end at `CoalescePartitionsExec`, `SortPreservingMergeExec` and hash `RepartitionExec`.
Broadcast (`CollectLeft`) and nested-loop join build sides read a single-bucket stage. Joins
that emit unmatched build rows gather their probe side into one partition. Plan nodes outside
a fixed list are rejected.

The differential tests in `tests/stages_corpus.rs` and `tests/stages_random.rs` compare every
query against plain DataFusion. `ATOMIC_SIM_CASES` sets the generated case count (default 128)
and `ATOMIC_SQL_SF` the TPC-H scale factor (default 0.002).

### Attribution

The cut points and the writer/reader pairing follow the static planner of Apache DataFusion
Ballista (`ballista-scheduler`, `src/planner.rs`), licensed under Apache-2.0. The
`make_empty_exec_serde_safe` rewrite in `stages/splitter.rs` is ported from the same file.
Atomic depends on `datafusion-proto` only, not on Ballista.
