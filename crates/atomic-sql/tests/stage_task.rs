//! The worker-side stage task against an in-memory shuffle store: each stage of a split query
//! runs task by task through `run_stage_task`, the way a worker would run it, and the result
//! is compared with plain DataFusion.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use atomic_data::distributed::{SqlFailureKind, SqlStageInputRef, SqlStagePayload, SqlTaskLimits};
use atomic_sql::distributed::{
    BucketFetchError, BucketSource, StageOutput, StageOutputStore, StageRuntime, StageTaskError,
    decode_result_rows, run_stage_task,
};
use atomic_sql::stages::{
    AtomicPhysicalCodec, IpcCompression, OutputPartitioning, StageSplitter, StageWriterExec,
    StagedQuery, plan_for_stages,
};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use futures::future::BoxFuture;
use parking_lot::Mutex;

/// Buckets of one task, by `(shuffle, task)`.
type Outputs = HashMap<(usize, usize), Vec<Vec<u8>>>;

#[derive(Default)]
struct FakeShuffle {
    outputs: Mutex<Outputs>,
}

impl fmt::Debug for FakeShuffle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FakeShuffle")
    }
}

impl StageOutputStore for FakeShuffle {
    fn store(
        &self,
        shuffle_id: usize,
        task_index: usize,
        buckets: Vec<Vec<u8>>,
    ) -> Result<(), StageTaskError> {
        self.outputs
            .lock()
            .insert((shuffle_id, task_index), buckets);
        Ok(())
    }
}

impl BucketSource for FakeShuffle {
    fn fetch<'a>(
        &'a self,
        input: &'a SqlStageInputRef,
        bucket: u32,
    ) -> BoxFuture<'a, Result<Vec<Vec<u8>>, BucketFetchError>> {
        Box::pin(async move {
            let outputs = self.outputs.lock();
            (0..input.locations.len())
                .map(|map_id| {
                    outputs
                        .get(&(input.shuffle_id, map_id))
                        .and_then(|buckets| buckets.get(bucket as usize))
                        .cloned()
                        .ok_or_else(|| {
                            BucketFetchError::Lost(atomic_data::distributed::FetchFailedInfo {
                                shuffle_id: input.shuffle_id,
                                map_id,
                                server_uri: "fake".to_string(),
                            })
                        })
                })
                .collect()
        })
    }
}

fn runtime(shuffle: &Arc<FakeShuffle>) -> StageRuntime {
    StageRuntime {
        store: Arc::clone(shuffle) as Arc<dyn StageOutputStore>,
        source: Arc::clone(shuffle) as Arc<dyn BucketSource>,
        spill_dir: None,
        runtime_hook: None,
        tables: None,
    }
}

fn session(partitions: usize) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(partitions)
            .with_batch_size(64),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let parts = (0..3_i64)
        .map(|p| {
            let keys: Vec<String> = (0..200).map(|i| format!("key{}", (i + p) % 7)).collect();
            let values: Vec<i64> = (0..200).map(|i| i + p * 1000).collect();
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(StringArray::from(keys)),
                        Arc::new(Int64Array::from(values)),
                    ],
                )
                .expect("batch"),
            ]
        })
        .collect();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema, parts).expect("memtable")),
    )
    .expect("register");
    ctx
}

async fn split(ctx: &SessionContext, sql: &str) -> StagedQuery {
    let plan = plan_for_stages(ctx, sql).await.expect("plan");
    StageSplitter::split(plan).expect("split")
}

fn payload(query: &StagedQuery, stage_id: u32, limits: SqlTaskLimits) -> SqlStagePayload {
    let stage = query.stage(stage_id).expect("stage");
    SqlStagePayload {
        stage_id,
        plan_bytes: AtomicPhysicalCodec::default()
            .encode_plan(Arc::clone(&stage.plan))
            .expect("encode"),
        output_shuffle_id: (stage_id != query.final_stage).then_some(stage_id as usize),
        inputs: stage
            .input_stage_ids
            .iter()
            .map(|id| SqlStageInputRef {
                stage_id: *id,
                shuffle_id: *id as usize,
                locations: vec![Some("fake".into()); query.stage(*id).expect("input").task_count],
            })
            .collect(),
        limits,
    }
}

/// Run every stage but the last; return the final stage's payload.
async fn run_inputs(
    query: &StagedQuery,
    shuffle: &Arc<FakeShuffle>,
    limits: SqlTaskLimits,
) -> Result<(), StageTaskError> {
    for stage in query.stages.iter().filter(|s| s.id != query.final_stage) {
        let payload = payload(query, stage.id, limits);
        for task in 0..stage.task_count {
            run_stage_task(&runtime(shuffle), &payload, task).await?;
        }
    }
    Ok(())
}

async fn run_final(
    query: &StagedQuery,
    shuffle: &Arc<FakeShuffle>,
    limits: SqlTaskLimits,
) -> Result<Vec<RecordBatch>, StageTaskError> {
    let stage = query.stage(query.final_stage).expect("final");
    let payload = payload(query, stage.id, limits);
    let mut batches = Vec::new();
    for task in 0..stage.task_count {
        match run_stage_task(&runtime(shuffle), &payload, task).await? {
            StageOutput::Rows { ipc, .. } => {
                batches.extend(decode_result_rows(&ipc).expect("decode rows"));
            }
            StageOutput::Stored { .. } => panic!("final stage stored buckets"),
        }
    }
    Ok(batches)
}

fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows: Vec<String> = datafusion::arrow::util::pretty::pretty_format_batches(batches)
        .expect("format")
        .to_string()
        .lines()
        .filter(|line| line.starts_with('|'))
        .skip(1)
        .map(str::to_string)
        .collect();
    rows.sort();
    rows
}

const AGG: &str = "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM t GROUP BY k";

#[tokio::test]
async fn test_stages_match() {
    let ctx = session(4);
    let query = split(&ctx, AGG).await;
    assert!(query.stages.len() >= 2, "plan:\n{query}");
    let shuffle = Arc::new(FakeShuffle::default());
    run_inputs(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("input stages");
    let actual = run_final(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("final stage");
    let oracle = ctx
        .sql(AGG)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("oracle");
    assert_eq!(sorted_rows(&actual), sorted_rows(&oracle));
}

#[tokio::test]
async fn test_empty_buckets() {
    // Seven keys over many buckets leave most buckets empty for most map tasks.
    let ctx = session(16);
    let query = split(&ctx, AGG).await;
    let shuffle = Arc::new(FakeShuffle::default());
    run_inputs(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("input stages");
    let empty = shuffle
        .outputs
        .lock()
        .values()
        .flatten()
        .filter(|bucket| bucket.is_empty())
        .count();
    assert!(empty > 0, "expected some empty buckets");
    let actual = run_final(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("final stage");
    let oracle = ctx
        .sql(AGG)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("oracle");
    assert_eq!(sorted_rows(&actual), sorted_rows(&oracle));
}

#[tokio::test]
async fn test_lost_output() {
    let ctx = session(4);
    let query = split(&ctx, AGG).await;
    let shuffle = Arc::new(FakeShuffle::default());
    run_inputs(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("input stages");
    let stage = query.stage(query.final_stage).expect("final");
    let lost_stage = stage.input_stage_ids[0];
    shuffle.outputs.lock().remove(&(lost_stage as usize, 1));

    let error = run_final(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect_err("a map output is gone");

    match error {
        StageTaskError::FetchFailed(info) => {
            assert_eq!(info.shuffle_id, lost_stage as usize);
            assert_eq!(info.map_id, 1);
        }
        other => panic!("expected FetchFailed, got {other}"),
    }
}

#[tokio::test]
async fn test_decode_typed() {
    let ctx = session(2);
    let query = split(&ctx, AGG).await;
    let mut bad = payload(&query, query.final_stage, SqlTaskLimits::default());
    bad.plan_bytes = vec![0xFF; 40];
    let shuffle = Arc::new(FakeShuffle::default());

    let error = run_stage_task(&runtime(&shuffle), &bad, 0)
        .await
        .expect_err("garbage plan");

    assert!(matches!(
        error,
        StageTaskError::Failure(f) if f.kind == SqlFailureKind::Decode
    ));
}

#[tokio::test]
async fn test_task_range() {
    let ctx = session(2);
    let query = split(&ctx, AGG).await;
    let stage = query.stage(query.final_stage).expect("final");
    let shuffle = Arc::new(FakeShuffle::default());
    let payload = payload(&query, stage.id, SqlTaskLimits::default());

    let error = run_stage_task(&runtime(&shuffle), &payload, stage.task_count + 5)
        .await
        .expect_err("no such partition");

    assert!(matches!(
        error,
        StageTaskError::Failure(f) if f.kind == SqlFailureKind::Decode
    ));
}

#[tokio::test]
async fn test_row_cap() {
    let ctx = session(2);
    let query = split(&ctx, AGG).await;
    let shuffle = Arc::new(FakeShuffle::default());
    run_inputs(&query, &shuffle, SqlTaskLimits::default())
        .await
        .expect("input stages");
    let limits = SqlTaskLimits {
        max_result_rows: 3,
        ..SqlTaskLimits::default()
    };

    let error = run_final(&query, &shuffle, limits)
        .await
        .expect_err("seven groups exceed three rows");

    assert!(matches!(
        error,
        StageTaskError::Failure(f) if f.kind == SqlFailureKind::RowLimit
    ));
}

#[tokio::test]
async fn test_task_timeout() {
    let ctx = SessionContext::new();
    let sql = "SELECT SUM(value) FROM generate_series(1, 20000000000)";
    let query = split(&ctx, sql).await;
    let shuffle = Arc::new(FakeShuffle::default());
    let limits = SqlTaskLimits {
        timeout_ms: 100,
        ..SqlTaskLimits::default()
    };

    let outcome = async {
        run_inputs(&query, &shuffle, limits).await?;
        run_final(&query, &shuffle, limits).await
    }
    .await;

    assert!(matches!(
        outcome,
        Err(StageTaskError::Failure(f)) if f.kind == SqlFailureKind::Timeout
    ));
}

#[tokio::test]
async fn test_memory_bomb() {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let sql = "SELECT array_agg(value) FROM generate_series(1, 20000000)";
    let query = split(&ctx, sql).await;
    let shuffle = Arc::new(FakeShuffle::default());
    let limits = SqlTaskLimits {
        memory_bytes: 4 << 20,
        ..SqlTaskLimits::default()
    };

    let outcome = async {
        run_inputs(&query, &shuffle, limits).await?;
        run_final(&query, &shuffle, limits).await
    }
    .await;

    assert!(matches!(
        outcome,
        Err(StageTaskError::Failure(f)) if f.kind == SqlFailureKind::MemoryExceeded
    ));
}

#[tokio::test]
async fn test_sink_refused() {
    let ctx = SessionContext::new();
    let dir = tempfile::tempdir().expect("dir");
    let target = dir.path().join("out.parquet");
    let sink = ctx
        .sql(&format!(
            "COPY (SELECT 1 AS a) TO '{}' STORED AS PARQUET",
            target.display()
        ))
        .await
        .expect("copy")
        .create_physical_plan()
        .await
        .expect("sink plan");
    let root = Arc::new(StageWriterExec::new(
        1,
        sink,
        OutputPartitioning::Result,
        IpcCompression::None,
    ));
    let payload = SqlStagePayload {
        stage_id: 1,
        plan_bytes: AtomicPhysicalCodec::default()
            .encode_plan(root)
            .expect("encode"),
        output_shuffle_id: None,
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };
    let shuffle = Arc::new(FakeShuffle::default());

    let error = run_stage_task(&runtime(&shuffle), &payload, 0)
        .await
        .expect_err("a worker must not write");

    assert!(matches!(
        error,
        StageTaskError::Failure(f)
            if matches!(f.kind, SqlFailureKind::Unsupported | SqlFailureKind::Decode)
    ));
    assert!(!target.exists(), "the sink ran");
}

#[tokio::test]
async fn test_runtime_hook() {
    let ctx = session(2);
    let query = split(&ctx, AGG).await;
    let shuffle = Arc::new(FakeShuffle::default());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let mut runtime = runtime(&shuffle);
    runtime.runtime_hook = Some(Arc::new(move |_| {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }));
    let stage = &query.stages[0];

    run_stage_task(
        &runtime,
        &payload(&query, stage.id, SqlTaskLimits::default()),
        0,
    )
    .await
    .expect("task");

    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_spill_succeeds() {
    // 24 MB of rows sorted under a 6 MB pool: the sort must spill to disk to finish.
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let sql = "SELECT MAX(rn) AS m FROM (SELECT row_number() OVER (ORDER BY value DESC) AS rn \
               FROM generate_series(1, 3000000))";
    let query = split(&ctx, sql).await;
    let shuffle = Arc::new(FakeShuffle::default());
    let spill = tempfile::tempdir().expect("spill dir");
    let mut runtime = runtime(&shuffle);
    runtime.spill_dir = Some(spill.path().to_path_buf());
    let limits = SqlTaskLimits {
        memory_bytes: 6 << 20,
        spill_bytes: 1 << 30,
        ..SqlTaskLimits::default()
    };
    for stage in &query.stages {
        let payload = payload(&query, stage.id, limits);
        for task in 0..stage.task_count {
            match run_stage_task(&runtime, &payload, task).await {
                Ok(StageOutput::Rows { rows, .. }) => assert_eq!(rows, 1),
                Ok(StageOutput::Stored { .. }) => {}
                Err(e) => panic!("stage {} failed under a small pool: {e}", stage.id),
            }
        }
    }
}
