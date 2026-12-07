//! A worker's stage task over an in-memory store, for tests that need the worker-side decode
//! path (and so the code-shipping gate) without a worker process.

#![allow(dead_code)]

use std::sync::Arc;

use atomic_data::distributed::{SqlStagePayload, SqlTaskLimits};
use atomic_sql::distributed::{
    BucketFetchError, BucketSource, StageOutput, StageOutputStore, StageRuntime, StageTaskError,
    decode_result_rows, run_stage_task,
};
use atomic_sql::stages::{AtomicPhysicalCodec, StageSplitter, plan_for_stages};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use futures::future::BoxFuture;

#[derive(Debug)]
struct NoShuffle;

impl StageOutputStore for NoShuffle {
    fn store(&self, _: usize, _: usize, _: Vec<Vec<u8>>) -> Result<(), StageTaskError> {
        Ok(())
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

pub fn session() -> SessionContext {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("batch");
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable")),
    )
    .expect("register");
    ctx
}

/// Plan `query` as one result stage and run its only task the way a worker does.
pub async fn run_worker_task(
    ctx: &SessionContext,
    query: &str,
) -> Result<Vec<RecordBatch>, StageTaskError> {
    let plan = plan_for_stages(ctx, query).await.expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    assert_eq!(staged.stages.len(), 1, "expected a single stage:\n{staged}");
    let stage = &staged.stages[0];
    let payload = SqlStagePayload {
        stage_id: stage.id,
        plan_bytes: AtomicPhysicalCodec::default()
            .encode_plan(Arc::clone(&stage.plan))
            .expect("encode"),
        output_shuffle_id: None,
        inputs: Vec::new(),
        limits: SqlTaskLimits::default(),
    };
    let runtime = StageRuntime {
        store: Arc::new(NoShuffle),
        source: Arc::new(NoShuffle),
        spill_dir: None,
        runtime_hook: None,
        tables: None,
    };
    let mut batches = Vec::new();
    for task in 0..stage.task_count {
        match run_stage_task(&runtime, &payload, task).await? {
            StageOutput::Rows { ipc, .. } => {
                batches.extend(decode_result_rows(&ipc).expect("rows"));
            }
            StageOutput::Stored { .. } => panic!("result stage stored buckets"),
        }
    }
    Ok(batches)
}
