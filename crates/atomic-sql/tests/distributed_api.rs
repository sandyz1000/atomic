//! The driver API of distributed SQL without a cluster: local contexts run the staged plan on
//! the driver, RDD-backed tables are refused with a clear error, and file scans split across
//! tasks by file group.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_sql::AtomicSqlContext;
use atomic_sql::conf::AtomicSqlConfig;
use atomic_sql::distributed::Placement;
use atomic_sql::errors::AtomicSqlError;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::ParquetReadOptions;

fn batch(offset: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                (0..100)
                    .map(|i| format!("key{}", (i + offset) % 6))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                (0..100).map(|i| i + offset * 100).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

fn context(parallelism: usize, compute: Option<Arc<Context>>) -> AtomicSqlContext {
    let mut builder = AtomicSqlContext::builder().config(AtomicSqlConfig {
        default_parallelism: parallelism,
        batch_size: 64,
        enable_parquet_pruning: true,
    });
    if let Some(compute) = compute {
        builder = builder.compute(compute);
    }
    builder.build().expect("context")
}

/// Four Parquet files in one directory.
async fn parquet_table(dir: &std::path::Path) {
    let source = SessionContext::new();
    let schema = batch(0).schema();
    let parts = (0..4).map(|p| vec![batch(p)]).collect();
    source
        .register_table(
            "src",
            Arc::new(datafusion::datasource::MemTable::try_new(schema, parts).expect("table")),
        )
        .expect("register");
    source
        .table("src")
        .await
        .expect("src")
        .write_parquet(
            dir.to_str().expect("utf8"),
            DataFrameWriteOptions::new(),
            None,
        )
        .await
        .expect("write");
}

#[tokio::test]
async fn test_local_staged() {
    let dir = tempfile::tempdir().expect("dir");
    parquet_table(dir.path()).await;
    let ctx = context(4, None);
    ctx.register_parquet(
        "t",
        dir.path().to_str().expect("utf8"),
        ParquetReadOptions::default(),
    )
    .await
    .expect("register");
    let query = "SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY k";

    let staged = ctx.sql_distributed(query).await.expect("distributed");
    let direct = ctx
        .sql(query)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");

    assert_eq!(staged.placement, Placement::Driver);
    assert!(staged.stages.is_empty());
    assert_eq!(staged.batches, direct);
    assert!(staged.plan.contains("Stage 1"), "{}", staged.plan);
}

#[tokio::test]
async fn test_scan_groups() {
    let dir = tempfile::tempdir().expect("dir");
    parquet_table(dir.path()).await;
    let ctx = context(4, None);
    ctx.register_parquet(
        "t",
        dir.path().to_str().expect("utf8"),
        ParquetReadOptions::default(),
    )
    .await
    .expect("register");

    let plan = ctx
        .explain_stages("SELECT k, SUM(v) FROM t GROUP BY k")
        .await
        .expect("plan");

    // One scan task per file group: four files, four tasks, each reading its own files.
    let first = plan.lines().next().expect("first line");
    assert!(first.starts_with("Stage 1: tasks=4"), "{plan}");
    assert!(plan.contains("DataSourceExec"), "{plan}");
    assert!(plan.contains("mode=Partial"), "{plan}");
}

#[tokio::test]
async fn test_rdd_driver_only() {
    let sc = Context::local().expect("local context");
    let ctx = AtomicSqlContext::with_compute(Arc::clone(&sc));
    ctx.register_rdd_on_driver("events", sc.parallelize_typed(vec![batch(0)], 1))
        .expect("register rdd");

    let error = ctx
        .sql_distributed("SELECT k, SUM(v) FROM events GROUP BY k")
        .await
        .expect_err("a driver-only RDD table cannot run on workers");

    match error {
        AtomicSqlError::DriverOnly(message) => {
            assert!(message.contains("driver-only table provider"), "{message}");
            assert!(message.contains("register_rdd"), "{message}");
        }
        other => panic!("expected DriverOnly, got {other}"),
    }
    // The same query still runs through the driver path.
    let rows = ctx
        .sql("SELECT k, SUM(v) FROM events GROUP BY k")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
}

#[tokio::test]
async fn test_rdd_staged() {
    let sc = Context::local().expect("local context");
    let ctx = AtomicSqlContext::with_compute(Arc::clone(&sc));
    ctx.register_rdd("events", sc.parallelize_typed(vec![batch(0), batch(1)], 2))
        .expect("register rdd");

    let result = ctx
        .sql_distributed("SELECT k, SUM(v) FROM events GROUP BY k")
        .await
        .expect("an RDD table is a staged scan");

    assert_eq!(result.placement, Placement::Driver);
    assert_eq!(result.num_rows(), 6);
    assert!(result.plan.contains("TableScanExec"), "{}", result.plan);
    assert!(result.plan.contains("Stage 1: tasks=2"), "{}", result.plan);
}

#[tokio::test]
async fn test_local_compute() {
    // A local compute context has no workers: the plan runs on the driver.
    let sc = Context::local().expect("local context");
    let ctx = AtomicSqlContext::with_compute(sc);
    ctx.register_batches("t", vec![batch(0), batch(1)])
        .expect("register");

    let result = ctx
        .sql_distributed("SELECT COUNT(*) AS n FROM t")
        .await
        .expect("distributed");

    assert_eq!(result.placement, Placement::Driver);
    assert_eq!(result.num_rows(), 1);
}
