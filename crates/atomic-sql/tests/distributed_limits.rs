//! Per-call limits and statement rules of `sql_distributed_with`, on the driver fallback (a
//! context without workers runs the staged plan in process).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use atomic_sql::conf::AtomicSqlConfig;
use atomic_sql::errors::AtomicSqlError;
use atomic_sql::{AtomicSqlContext, QueryLimits, SqlErrorKind, read_only_options};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SQLOptions;

fn big_context(rows: i64) -> AtomicSqlContext {
    let ctx = AtomicSqlContext::builder()
        .config(AtomicSqlConfig {
            default_parallelism: 2,
            batch_size: 2000,
            enable_parquet_pruning: true,
        })
        .build()
        .expect("context");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batches = (0..rows)
        .step_by(2000)
        .map(|at| {
            let len = 2000.min(rows - at);
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from((at..at + len).collect::<Vec<_>>())),
                    Arc::new(StringArray::from(
                        (at..at + len)
                            .map(|i| format!("payload-{:012}-{}", rows - i, "x".repeat(24)))
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .expect("batch")
        })
        .collect();
    ctx.register_batches("big", batches).expect("register");
    ctx
}

#[tokio::test]
async fn test_call_row_cap() {
    let ctx = big_context(1_000);
    let limits = QueryLimits::default().with_max_rows(10);

    let error = ctx
        .sql_distributed_with("SELECT id FROM big", &limits, SQLOptions::new())
        .await
        .expect_err("1000 rows exceed the cap");

    assert!(
        matches!(error, AtomicSqlError::RowLimitExceeded { limit: 10 }),
        "{error:?}"
    );
    assert_eq!(error.kind(), SqlErrorKind::RowLimit);
}

#[tokio::test]
async fn test_call_memory() {
    let ctx = big_context(100_000);
    let limits = QueryLimits::default().with_memory_bytes(16 * 1024);

    let error = ctx
        .sql_distributed_with(
            "SELECT id, payload FROM big ORDER BY payload",
            &limits,
            SQLOptions::new(),
        )
        .await
        .expect_err("a 16 KiB pool cannot sort 100k rows");

    assert_eq!(error.kind(), SqlErrorKind::MemoryLimit, "{error:?}");
}

#[test]
fn test_call_timeout() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    let error = runtime.block_on(async {
        let ctx = big_context(2_000);
        let limits = QueryLimits::default().with_timeout(Duration::from_millis(50));
        ctx.sql_distributed_with(
            "SELECT count(*) FROM big a CROSS JOIN big b CROSS JOIN big c \
             WHERE (a.id + b.id + c.id) % 2 = 0",
            &limits,
            SQLOptions::new(),
        )
        .await
        .expect_err("cube join must time out")
    });
    // Do not wait for cancelled tasks: an operator that never yields would stall shutdown.
    runtime.shutdown_background();

    assert_eq!(error.kind(), SqlErrorKind::Timeout, "{error:?}");
}

#[tokio::test]
async fn test_read_only_rejects() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = big_context(10);
    let copy = format!("COPY (SELECT 1) TO '{}/out.csv'", dir.path().display());
    for statement in [
        "CREATE TABLE x AS SELECT 1",
        "DROP TABLE big",
        "INSERT INTO big VALUES (1, 'a')",
        copy.as_str(),
        "SET datafusion.execution.batch_size = 1",
    ] {
        let error = ctx
            .sql_distributed_with(statement, &QueryLimits::default(), read_only_options())
            .await
            .expect_err(statement);
        assert_eq!(
            error.kind(),
            SqlErrorKind::NotAllowed,
            "{statement}: {error:?}"
        );
        assert!(
            ctx.explain_stages_with(statement, read_only_options())
                .await
                .is_err(),
            "{statement}"
        );
    }
    assert!(std::fs::read_dir(dir.path()).expect("dir").next().is_none());
    assert_eq!(ctx.table_names().expect("tables"), vec!["big".to_string()]);
}

#[tokio::test]
async fn test_read_only_select() {
    let ctx = big_context(10);

    let result = ctx
        .sql_distributed_with(
            "SELECT count(*) AS n FROM big",
            &QueryLimits::default(),
            read_only_options(),
        )
        .await
        .expect("select runs");

    assert_eq!(result.num_rows(), 1);
}
