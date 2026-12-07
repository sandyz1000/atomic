//! The registered `SqlStage` handler as a worker invokes it: through `ComputeEngine`, with a
//! shuffle store installed. Malformed input is a typed failure, never a panic, and a stage's
//! output lands under `(shuffle, task, bucket)` in the store the shuffle server reads.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Once};

use atomic_compute::runtimes::ComputeEngine;
use atomic_data::distributed::{
    EngineAction, ResultStatus, SqlFailure, SqlFailureKind, SqlStagePayload, SqlTaskLimits, Step,
    StepKind, TaskEnvelope, TaskRuntime, WireEncode,
};
use atomic_data::shuffle::cache::{DashMapShuffleCache, ShuffleCache, get_consolidated_or_bucket};
use atomic_sql::distributed::unpack_frames;
use atomic_sql::stages::{AtomicPhysicalCodec, StageSplitter, plan_for_stages};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;

fn store() -> Arc<DashMapShuffleCache> {
    static INIT: Once = Once::new();
    static STORE: std::sync::OnceLock<Arc<DashMapShuffleCache>> = std::sync::OnceLock::new();
    let store = STORE.get_or_init(|| Arc::new(DashMapShuffleCache::default()));
    INIT.call_once(|| {
        atomic_data::env::set_shuffle_cache(Arc::clone(store) as Arc<dyn ShuffleCache>);
    });
    Arc::clone(store)
}

fn envelope(payload: Vec<u8>, partition: usize) -> TaskEnvelope {
    let step = Step {
        task_name: "sql-stage-1".to_string(),
        kind: StepKind::Engine(EngineAction::SqlStage),
        runtime: TaskRuntime::Native,
        payload,
    };
    TaskEnvelope::new(1, 1, 1, 0, partition, "t".into(), vec![step], Vec::new())
}

#[test]
fn test_garbage_payload() {
    let result = ComputeEngine::default()
        .execute("w", &envelope(vec![0xAB; 33], 0))
        .expect("a failure result, not an error");

    assert_eq!(result.status, ResultStatus::FatalFailure);
    let failure = SqlFailure::find_in(&result.error.expect("error")).expect("typed failure");
    assert_eq!(failure.kind, SqlFailureKind::Decode);
}

#[test]
fn test_garbage_plan() {
    let payload = SqlStagePayload {
        stage_id: 1,
        plan_bytes: vec![0xFF; 64],
        output_shuffle_id: Some(7),
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };
    let _ = store();

    let result = ComputeEngine::default()
        .execute("w", &envelope(payload.encode_wire().expect("encode"), 0))
        .expect("a failure result, not an error");

    assert_eq!(result.status, ResultStatus::FatalFailure);
    let failure = SqlFailure::find_in(&result.error.expect("error")).expect("typed failure");
    assert_eq!(failure.kind, SqlFailureKind::Decode);
}

#[test]
fn test_output_keys() {
    let cache = store();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(
                (0..50).map(|i| format!("k{}", i % 5)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from((0..50).collect::<Vec<_>>())),
        ],
    )
    .expect("batch");
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema, vec![vec![batch.clone()], vec![batch]]).expect("table")),
    )
    .expect("register");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let staged = runtime.block_on(async {
        let plan = plan_for_stages(&ctx, "SELECT k, SUM(v) FROM t GROUP BY k")
            .await
            .expect("plan");
        StageSplitter::split(plan).expect("split")
    });
    let first = &staged.stages[0];
    let buckets = first.output.buckets();
    let shuffle_id = 9_001;
    let payload = SqlStagePayload {
        stage_id: first.id,
        plan_bytes: AtomicPhysicalCodec::default()
            .encode_plan(Arc::clone(&first.plan))
            .expect("encode"),
        output_shuffle_id: Some(shuffle_id),
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };

    for task in 0..first.task_count {
        let result = ComputeEngine::default()
            .execute("w", &envelope(payload.encode_wire().expect("encode"), task))
            .expect("result");
        assert_eq!(result.status, ResultStatus::Success, "{:?}", result.error);
        assert!(result.data.is_empty(), "a map task returns no rows");
    }

    // Every task stored every bucket, empty ones as zero-length values, under the keys the
    // shuffle server's `/shuffle/{shuffle}/{task}/{bucket}` route reads.
    let mut rows = 0;
    for task in 0..first.task_count {
        for bucket in 0..buckets {
            let value = get_consolidated_or_bucket(cache.as_ref(), shuffle_id, task, bucket)
                .unwrap_or_else(|| panic!("task {task} bucket {bucket} missing"));
            for blob in unpack_frames(&value).expect("frames") {
                rows += atomic_sql::stages::decode_ipc_blob(blob)
                    .expect("blob")
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>();
            }
        }
    }
    assert!(rows > 0, "no rows were stored");
    assert!(
        get_consolidated_or_bucket(cache.as_ref(), shuffle_id, first.task_count, 0).is_none(),
        "a task that never ran has no output"
    );
}
