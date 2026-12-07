//! Object stores for distributed SQL: registration, the specs a stage carries, and the worker
//! path that rebuilds a store from a spec before it decodes the plan.
//!
//! The `Local` spec kind stands in for S3 here: it exercises the same driver and worker code
//! without a bucket. It is accepted only with `ATOMIC_ALLOW_LOCAL_STORE_SPEC=1`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_data::distributed::{SqlFailureKind, SqlStagePayload, SqlTaskLimits};
use atomic_sql::AtomicSqlContext;
use atomic_sql::conf::QueryLimits;
use atomic_sql::distributed::{
    BucketFetchError, BucketSource, JobExtras, StageBlob, StageOutput, StageOutputStore,
    StageRuntime, StageTaskError, build_job_with, decode_result_rows, run_stage_task,
};
use atomic_sql::errors::AtomicSqlError;
use atomic_sql::object_stores::{
    ALLOW_LOCAL_STORE_SPEC_ENV, ObjectStoreError, ObjectStoreSpec, StoreSpec,
};
use atomic_sql::stages::{StageSplitter, plan_for_stages};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::ParquetReadOptions;
use futures::future::BoxFuture;

fn allow_local_specs() {
    // SAFETY: every test in this binary sets the same value, and none reads it concurrently
    // with a different one.
    unsafe { std::env::set_var(ALLOW_LOCAL_STORE_SPEC_ENV, "1") };
}

fn data() -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    (0..3_i64)
        .map(|p| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from((0..50).map(|i| i % 5).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(
                        (0..50).map(|i| i + p * 100).collect::<Vec<_>>(),
                    )),
                ],
            )
            .expect("batch")
        })
        .collect()
}

/// Three Parquet files under `root/tbl/`.
async fn write_table(root: &std::path::Path) {
    let source = SessionContext::new();
    let batches = data();
    let schema = batches[0].schema();
    let parts = batches.into_iter().map(|b| vec![b]).collect();
    source
        .register_table(
            "src",
            Arc::new(MemTable::try_new(schema, parts).expect("memtable")),
        )
        .expect("register");
    source
        .table("src")
        .await
        .expect("src")
        .write_parquet(
            root.join("tbl").to_str().expect("utf8"),
            DataFrameWriteOptions::new(),
            None,
        )
        .await
        .expect("write");
}

async fn oracle_rows(sql: &str) -> Vec<RecordBatch> {
    let oracle = SessionContext::new();
    let batches = data();
    let schema = batches[0].schema();
    oracle
        .register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![batches]).expect("memtable")),
        )
        .expect("register");
    oracle
        .sql(sql)
        .await
        .expect("oracle")
        .collect()
        .await
        .expect("rows")
}

fn sorted(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = batches
        .iter()
        .flat_map(|b| {
            let k = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("k");
            let v = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v");
            (0..b.num_rows())
                .map(|i| (k.value(i), v.value(i)))
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort_unstable();
    out
}

const QUERY: &str = "SELECT k, sum(v) AS s FROM t GROUP BY k";

#[tokio::test]
async fn test_local_store() {
    allow_local_specs();
    let dir = tempfile::tempdir().expect("dir");
    write_table(dir.path()).await;
    let ctx = AtomicSqlContext::with_compute(Context::local().expect("context"));
    ctx.register_object_store(
        "local://warehouse",
        ObjectStoreSpec::Local {
            root: dir.path().to_path_buf(),
        },
    )
    .expect("register store");
    ctx.register_parquet("t", "local://warehouse/tbl/", ParquetReadOptions::default())
        .await
        .expect("register through the store");

    let actual = ctx.sql_distributed(QUERY).await.expect("distributed");
    let expected = oracle_rows(QUERY).await;
    assert_eq!(sorted(&actual.batches), sorted(&expected));
    assert!(actual.plan.contains("DataSourceExec"), "{}", actual.plan);
}

#[tokio::test]
async fn test_store_after_limits() {
    allow_local_specs();
    let dir = tempfile::tempdir().expect("dir");
    write_table(dir.path()).await;
    let ctx = AtomicSqlContext::with_compute(Context::local().expect("context"));
    ctx.register_object_store(
        "local://warehouse",
        ObjectStoreSpec::Local {
            root: dir.path().to_path_buf(),
        },
    )
    .expect("register store");
    ctx.register_parquet("t", "local://warehouse/tbl/", ParquetReadOptions::default())
        .await
        .expect("register");

    // Per-call limits run the query in a session with its own runtime environment; the store
    // must follow.
    let limits = QueryLimits::default().with_max_rows(1000);
    let actual = ctx
        .sql_distributed_with(
            QUERY,
            &limits,
            datafusion::execution::context::SQLOptions::new(),
        )
        .await
        .expect("distributed");
    assert_eq!(sorted(&actual.batches), sorted(&oracle_rows(QUERY).await));
}

#[tokio::test]
async fn test_unknown_scheme() {
    let ctx = AtomicSqlContext::new();
    let error = ctx
        .register_object_store("gs://bucket", ObjectStoreSpec::s3().into())
        .expect_err("gs is not supported");
    assert!(
        matches!(
            error,
            AtomicSqlError::ObjectStore(ObjectStoreError::UnknownScheme { .. })
        ),
        "{error}"
    );
    let error = ctx
        .register_object_store("s3://bucket/prefix", ObjectStoreSpec::s3().into())
        .expect_err("no path");
    assert!(
        matches!(
            error,
            AtomicSqlError::ObjectStore(ObjectStoreError::InvalidUrl { .. })
        ),
        "{error}"
    );
}

#[tokio::test]
async fn test_s3_registers() {
    let ctx = AtomicSqlContext::new();
    let spec = ObjectStoreSpec::s3()
        .region("us-east-1")
        .endpoint("http://127.0.0.1:9")
        .allow_http(true);
    ctx.register_object_store("s3://bucket", spec.into())
        .expect("an S3 store registers without contacting the bucket");
}

/// Stage tasks that need no shuffle: the store and the source are never used.
struct NoShuffle;

impl StageOutputStore for NoShuffle {
    fn store(&self, _: usize, _: usize, _: Vec<Vec<u8>>) -> Result<(), StageTaskError> {
        Ok(())
    }
}

impl std::fmt::Debug for NoShuffle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NoShuffle")
    }
}

impl BucketSource for NoShuffle {
    fn fetch<'a>(
        &'a self,
        _: &'a atomic_data::distributed::SqlStageInputRef,
        _: u32,
    ) -> BoxFuture<'a, Result<Vec<Vec<u8>>, BucketFetchError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

fn worker_runtime() -> StageRuntime {
    StageRuntime {
        store: Arc::new(NoShuffle),
        source: Arc::new(NoShuffle),
        spill_dir: None,
        runtime_hook: None,
        tables: None,
    }
}

/// The driver's plan for `SELECT k, v FROM t`, which splits into one result stage whose tasks
/// scan Parquet files through a registered store.
async fn scan_job(root: &std::path::Path, extras: &JobExtras) -> atomic_scheduler::SqlJob {
    let session = SessionContext::new();
    let store = StoreSpec::new(
        "local://warehouse",
        ObjectStoreSpec::Local {
            root: root.to_path_buf(),
        },
    )
    .expect("spec");
    store.register(&session.runtime_env()).expect("register");
    session
        .register_parquet("t", "local://warehouse/tbl/", ParquetReadOptions::default())
        .await
        .expect("register parquet");
    let plan = plan_for_stages(&session, "SELECT k, v FROM t")
        .await
        .expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let mut next = 0;
    build_job_with(
        &staged,
        &QueryLimits::default(),
        || {
            next += 1;
            next
        },
        extras,
    )
    .expect("job")
}

#[tokio::test]
async fn test_worker_store() {
    allow_local_specs();
    let dir = tempfile::tempdir().expect("dir");
    write_table(dir.path()).await;
    let store = StoreSpec::new(
        "local://warehouse",
        ObjectStoreSpec::Local {
            root: dir.path().to_path_buf(),
        },
    )
    .expect("spec");
    let extras = JobExtras {
        stores: vec![store],
        ..JobExtras::default()
    };
    let job = scan_job(dir.path(), &extras).await;
    let stage = &job.stages[0];
    let blob = StageBlob::decode(&stage.plan_bytes).expect("blob");
    assert_eq!(blob.stores.len(), 1);

    // A worker has none of the driver's session: its runtime environment learns the store from
    // the blob alone.
    let payload = SqlStagePayload {
        stage_id: stage.stage_id,
        plan_bytes: stage.plan_bytes.clone(),
        output_shuffle_id: None,
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };
    let mut batches = Vec::new();
    for task in 0..stage.task_count {
        match run_stage_task(&worker_runtime(), &payload, task)
            .await
            .expect("task")
        {
            StageOutput::Rows { ipc, .. } => {
                batches.extend(decode_result_rows(&ipc).expect("rows"));
            }
            StageOutput::Stored { .. } => panic!("result stage stored buckets"),
        }
    }
    let expected: Vec<(i64, i64)> = sorted(&data());
    assert_eq!(sorted(&batches), expected);
}

#[tokio::test]
async fn test_worker_no_store() {
    allow_local_specs();
    let dir = tempfile::tempdir().expect("dir");
    write_table(dir.path()).await;
    let job = scan_job(dir.path(), &JobExtras::default()).await;
    let stage = &job.stages[0];
    let payload = SqlStagePayload {
        stage_id: stage.stage_id,
        plan_bytes: stage.plan_bytes.clone(),
        output_shuffle_id: None,
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };
    let error = run_stage_task(&worker_runtime(), &payload, 0)
        .await
        .expect_err("the worker cannot resolve the store the plan names");
    assert!(
        matches!(&error, StageTaskError::Failure(f) if f.kind == SqlFailureKind::Execution
            || f.kind == SqlFailureKind::Decode),
        "{error}"
    );
}

#[tokio::test]
async fn test_no_secrets() {
    allow_local_specs();
    const CANARY: &str = "canary-credential-7f3a91";
    // SAFETY: this test only adds variables no other test reads.
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", CANARY);
        std::env::set_var("AWS_SECRET_ACCESS_KEY", CANARY);
        std::env::set_var("AWS_SESSION_TOKEN", CANARY);
    }
    let dir = tempfile::tempdir().expect("dir");
    write_table(dir.path()).await;
    let s3 = StoreSpec::new(
        "s3://bucket",
        ObjectStoreSpec::s3()
            .region("us-east-1")
            .endpoint("http://127.0.0.1:9")
            .allow_http(true)
            .into(),
    )
    .expect("spec");
    // Building reads the environment; the spec, the plan and any error must not echo it.
    s3.build().expect("store builds");
    let extras = JobExtras {
        stores: vec![s3.clone()],
        ..JobExtras::default()
    };
    let job = scan_job(dir.path(), &extras).await;
    let canary = CANARY.as_bytes();
    for stage in &job.stages {
        assert!(
            !stage.plan_bytes.windows(canary.len()).any(|w| w == canary),
            "a credential reached the plan bytes"
        );
    }
    assert!(!format!("{s3:?}").contains(CANARY));
    assert!(!format!("{job:?}").contains(CANARY));
}
