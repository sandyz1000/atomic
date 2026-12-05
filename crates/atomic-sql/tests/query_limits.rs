//! Per-query guardrails: row cap, timeout, memory pool with spill, and stage explain.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_sql::conf::{AtomicSqlConfig, QueryLimits};
use atomic_sql::errors::AtomicSqlError;
use atomic_sql::{AtomicSqlContext, stages::SplitError};
use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

/// Rows `first..first + len` of a table of `total` rows, in their own buffers (a slice would
/// keep the whole parent buffer alive and charge it to the memory pool).
fn numbered_range(first: i64, len: i64, total: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((first..first + len).collect::<Vec<_>>())),
            // Reversed so a sort has real work to do.
            Arc::new(StringArray::from(
                (first..first + len)
                    .map(|i| format!("payload-{:012}-{}", total - i, "x".repeat(24)))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

fn numbered(rows: i64) -> RecordBatch {
    numbered_range(0, rows, rows)
}

fn limited(limits: QueryLimits, rows: i64) -> AtomicSqlContext {
    limited_with(limits, rows, 4)
}

fn limited_with(limits: QueryLimits, rows: i64, parallelism: usize) -> AtomicSqlContext {
    let ctx = AtomicSqlContext::builder()
        .config(AtomicSqlConfig {
            default_parallelism: parallelism,
            ..AtomicSqlConfig::default()
        })
        .limits(limits)
        .build()
        .expect("build");
    ctx.register_partitioned_batches(
        "t",
        (0..4)
            .map(|p| {
                let per = rows / 4;
                // Small batches: a pool share has to hold at least one of them to spill.
                (0..per)
                    .step_by(2000)
                    .map(|at| numbered_range(p * per + at, 2000.min(per - at), rows))
                    .collect()
            })
            .collect(),
    )
    .expect("register");
    ctx
}

#[tokio::test]
async fn test_row_cap_error() {
    let ctx = limited(QueryLimits::default().with_max_rows(10), 100);
    let error = ctx
        .sql("SELECT id FROM t")
        .await
        .expect("sql")
        .collect()
        .await
        .expect_err("11+ rows must fail");
    assert!(
        matches!(error, AtomicSqlError::RowLimitExceeded { limit: 10 }),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_row_cap_exact() {
    let ctx = limited(QueryLimits::default().with_max_rows(10), 100);
    let rows = ctx
        .sql("SELECT id FROM t ORDER BY id LIMIT 10")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("exactly at the cap is allowed");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
}

#[tokio::test]
async fn test_row_cap_aggregate() {
    let ctx = limited(QueryLimits::default().with_max_rows(1), 100);
    let count = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .expect("sql")
        .collect()
        .await;
    assert!(
        count.is_ok(),
        "a one-row aggregate over many rows is within the cap"
    );
}

#[test]
fn test_timeout_cancels() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        // More workers than query partitions, so a worker is free to drive the timer while the
        // join spins.
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    let started = Instant::now();
    let error = runtime.block_on(async {
        let ctx = limited_with(QueryLimits::default().with_timeout(Duration::from_millis(50)), 400, 2);
        ctx.sql("SELECT count(*) FROM t a CROSS JOIN t b CROSS JOIN t c WHERE (a.id + b.id + c.id) % 2 = 0")
            .await
            .expect("sql")
            .collect()
            .await
            .expect_err("cube join must time out")
    });
    // Do not wait for the cancelled tasks: an operator that never yields would stall shutdown.
    runtime.shutdown_background();
    assert!(matches!(error, AtomicSqlError::Timeout(_)), "{error:?}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "stream was not cancelled"
    );
}

#[tokio::test]
async fn test_timeout_unused() {
    let ctx = limited(
        QueryLimits::default().with_timeout(Duration::from_secs(60)),
        100,
    );
    let count = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .expect("sql")
        .count()
        .await;
    assert!(count.is_ok());
}

fn spill_outcome(result: Result<Vec<RecordBatch>, AtomicSqlError>, rows: usize) {
    match result {
        Ok(batches) => {
            let ids: Vec<i64> = batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("ids")
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids.len(), rows);
            // payload sorts opposite to id, so ids come back in descending order.
            assert!(ids.windows(2).all(|w| w[0] > w[1]), "result is not sorted");
        }
        Err(AtomicSqlError::MemoryLimitExceeded(_)) => {}
        Err(other) => panic!("expected rows or a typed memory error, got {other:?}"),
    }
}

/// `EXPLAIN ANALYZE` text of `sql`, or the typed error it failed with.
async fn analyzed(ctx: &AtomicSqlContext, sql: &str) -> Result<String, AtomicSqlError> {
    let batches = ctx
        .sql(&format!("EXPLAIN ANALYZE {sql}"))
        .await?
        .collect()
        .await?;
    Ok(datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_memory_spills() {
    let rows = 200_000;
    let sql = "SELECT id, payload FROM t ORDER BY payload";
    let mut spilled = Vec::new();
    // The same sort under pools from tight to roomy. Each run must give the right rows or a typed
    // memory error; at least one must finish by spilling.
    for mib in [8usize, 12, 16, 24] {
        let spill = tempfile::tempdir().expect("tempdir");
        let ctx = limited(
            QueryLimits::default()
                .with_memory_bytes(mib * 1024 * 1024)
                .with_spill_dir(spill.path()),
            rows,
        );
        spill_outcome(
            ctx.sql(sql).await.expect("sql").collect().await,
            rows as usize,
        );
        match analyzed(&ctx, sql).await {
            Ok(text) if text.contains("spill_count=") && !text.contains("spill_count=0") => {
                spilled.push(mib);
            }
            Ok(_) | Err(AtomicSqlError::MemoryLimitExceeded(_)) => {}
            Err(other) => panic!("untyped failure at {mib} MiB: {other:?}"),
        }
    }
    assert!(!spilled.is_empty(), "no pool size produced a spilling sort");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_memory_tiny() {
    let ctx = limited(QueryLimits::default().with_memory_bytes(64 * 1024), 100_000);
    spill_outcome(
        ctx.sql("SELECT id, payload FROM t ORDER BY payload")
            .await
            .expect("sql")
            .collect()
            .await,
        100_000,
    );
    // A grouped aggregate with one group per row cannot fit either; it must not abort.
    let groups = ctx
        .sql("SELECT payload, count(*) FROM t GROUP BY payload")
        .await
        .expect("sql")
        .collect()
        .await;
    assert!(matches!(
        groups,
        Ok(_) | Err(AtomicSqlError::MemoryLimitExceeded(_))
    ));
}

#[tokio::test]
async fn test_explain_stages() {
    let ctx = limited(QueryLimits::default(), 100);
    let text = ctx
        .explain_stages("SELECT payload, count(*) FROM t GROUP BY payload ORDER BY payload LIMIT 3")
        .await
        .expect("explain");
    assert!(text.contains("Stage 1: tasks="), "{text}");
    assert!(text.contains("StageWriterExec"), "{text}");
    assert!(text.contains("StageReaderExec"), "{text}");
    assert!(text.contains("output=result"), "{text}");
}

#[tokio::test]
async fn test_explain_unsupported() {
    let ctx = limited(QueryLimits::default(), 100);
    let error = ctx
        .explain_stages("INSERT INTO t SELECT id, payload FROM t")
        .await
        .expect_err("writes cannot be staged");
    assert!(
        matches!(error, AtomicSqlError::Split(SplitError::Unsupported { .. })),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_builder_defaults() {
    let ctx = AtomicSqlContext::builder().build().expect("build");
    ctx.register_batches("t", vec![numbered(10)])
        .expect("register");
    let rows = ctx
        .sql("SELECT id FROM t")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
}

#[tokio::test]
async fn test_legacy_constructors() {
    for ctx in [
        AtomicSqlContext::new(),
        AtomicSqlContext::with_config(AtomicSqlConfig::default()),
    ] {
        ctx.register_batches("t", vec![numbered(5)])
            .expect("register");
        assert_eq!(
            ctx.sql("SELECT id FROM t")
                .await
                .expect("sql")
                .count()
                .await
                .expect("count"),
            5
        );
    }
}
