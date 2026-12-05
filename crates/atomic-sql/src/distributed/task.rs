//! One task of a distributed SQL stage, as a worker runs it.
//!
//! The task decodes the stage plan, builds a session with the task's limits, executes the
//! partition it was assigned and either stores the stage writer's buckets or returns the rows.
//! It touches the outside world only through [`StageOutputStore`] and [`BucketSource`], so the
//! whole path runs in unit tests without a worker process.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use atomic_data::distributed::{
    FetchFailedInfo, SqlFailure, SqlFailureKind, SqlStagePayload, SqlTaskLimits, TableMiss,
};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::context::SessionContext;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt;

use super::blob::{BlobError, StageBlob};
use super::frames::pack_frames;
use super::shuffle_input::{BucketSource, ShuffleStageInput};
use crate::script_udf::{ScriptPolicy, ScriptUdfError};
use crate::stages::{
    AtomicPhysicalCodec, OutputPartitioning, StageWriterExec, TableRef, TableScanExec, TableSource,
    blob_rows, configure_session, decode_ipc_blob, install_stage_input, install_table_source,
};

/// Where a stage task stores the buckets it writes.
pub trait StageOutputStore: Send + Sync {
    /// Store the task's output: `buckets[b]` is the framed value of bucket `b`, and an empty
    /// value is an empty bucket. Every bucket is stored, so a reader can tell an empty bucket
    /// from a lost output.
    fn store(
        &self,
        shuffle_id: usize,
        task_index: usize,
        buckets: Vec<Vec<u8>>,
    ) -> Result<(), StageTaskError>;
}

/// How a stage task failed.
#[derive(Debug, thiserror::Error)]
pub enum StageTaskError {
    /// A map output of an upstream stage could not be read; the scheduler reruns it.
    #[error("{}", .0.to_line())]
    FetchFailed(FetchFailedInfo),

    #[error("{}", .0.to_line())]
    Failure(SqlFailure),
}

impl StageTaskError {
    pub fn new(kind: SqlFailureKind, message: impl Into<String>) -> Self {
        Self::Failure(SqlFailure::new(kind, message))
    }

    /// The line the handler returns in its `Err`: both variants carry a marker the scheduler
    /// recognises.
    pub fn to_line(&self) -> String {
        self.to_string()
    }
}

/// Called with the runtime environment of every stage task before its plan is decoded. A
/// worker binary uses it to register object stores (for example S3) with credentials read from
/// its own environment, so no credential ever travels in a plan.
pub type RuntimeHook = Arc<dyn Fn(&RuntimeEnv) + Send + Sync>;

/// What a worker provides to a stage task.
pub struct StageRuntime {
    pub store: Arc<dyn StageOutputStore>,
    pub source: Arc<dyn BucketSource>,
    /// Directory for spill files; the OS temp directory when `None`.
    pub spill_dir: Option<PathBuf>,
    pub runtime_hook: Option<RuntimeHook>,
    /// Where table scans read their partitions. A stage that scans a table fails without it.
    pub tables: Option<Arc<dyn TableSource>>,
}

/// What a finished task hands back.
#[derive(Debug, PartialEq, Eq)]
pub enum StageOutput {
    /// The buckets are in the store. `bytes` is their total size.
    Stored { buckets: usize, bytes: usize },
    /// The result stage's rows as one Arrow IPC stream (empty when there are no rows).
    Rows { rows: usize, ipc: Vec<u8> },
}

/// Decode the rows a result-stage task returned. Empty bytes are no rows.
pub fn decode_result_rows(ipc: &[u8]) -> Result<Vec<RecordBatch>, DataFusionError> {
    if ipc.is_empty() {
        return Ok(Vec::new());
    }
    decode_ipc_blob(ipc)
}

/// Run partition `task_index` of the stage in `payload`.
pub async fn run_stage_task(
    runtime: &StageRuntime,
    payload: &SqlStagePayload,
    task_index: usize,
) -> Result<StageOutput, StageTaskError> {
    let limits = payload.limits;
    let work = execute(runtime, payload, task_index);
    match limits.timeout_ms {
        0 => work.await,
        ms => tokio::time::timeout(Duration::from_millis(ms), work)
            .await
            .map_err(|_| {
                StageTaskError::new(
                    SqlFailureKind::Timeout,
                    format!(
                        "stage {} task {task_index} exceeded its {ms} ms budget",
                        payload.stage_id
                    ),
                )
            })?,
    }
}

async fn execute(
    runtime: &StageRuntime,
    payload: &SqlStagePayload,
    task_index: usize,
) -> Result<StageOutput, StageTaskError> {
    let session = task_session(
        &payload.limits,
        runtime.spill_dir.as_deref(),
        runtime.runtime_hook.as_ref(),
    )
    .map_err(|e| classify(&e, payload, task_index))?;
    let blob = StageBlob::decode(&payload.plan_bytes).map_err(|e| {
        // A store this worker refuses is a policy answer, not a corrupt plan.
        let kind = match e {
            BlobError::Store(_) => SqlFailureKind::Unsupported,
            BlobError::Corrupt(_) => SqlFailureKind::Decode,
        };
        StageTaskError::new(kind, e.to_string())
    })?;
    for store in &blob.stores {
        store
            .register(&session.runtime_env())
            .map_err(|e| StageTaskError::new(SqlFailureKind::Unsupported, e.to_string()))?;
    }
    let mut state = session.state();
    let mut config = install_stage_input(
        state.config().clone(),
        Arc::new(ShuffleStageInput::new(
            Arc::clone(&runtime.source),
            &payload.inputs,
        )),
    );
    if let Some(tables) = &runtime.tables {
        config = install_table_source(config, Arc::clone(tables));
    }
    *state.config_mut() = config;
    let context = state.task_ctx();

    // A worker runs shipped scripts only when its code-shipping gate is open.
    let plan = AtomicPhysicalCodec::default()
        .with_script_policy(ScriptPolicy::Gated)
        .decode_plan(&blob.plan, &context)
        .map_err(decode_failure)?;
    check_runnable(&plan, task_index)?;
    check_tables(&plan, &blob.tables)?;
    let writer = plan.downcast_ref::<StageWriterExec>().ok_or_else(|| {
        StageTaskError::new(SqlFailureKind::Decode, "stage plan has no writer root")
    })?;

    let stream = plan
        .execute(task_index, context)
        .map_err(|e| classify(&e, payload, task_index))?;
    match (writer.output(), payload.output_shuffle_id) {
        (OutputPartitioning::Result, None) => collect_rows(stream, payload.limits.max_result_rows)
            .await
            .map_err(|e| classify_failure(e, payload, task_index)),
        (OutputPartitioning::Result, Some(_)) => Err(StageTaskError::new(
            SqlFailureKind::Decode,
            "result stage given an output shuffle",
        )),
        (output, Some(shuffle_id)) => {
            let buckets = collect_buckets(stream, output.buckets()).await;
            finish_stored(runtime, shuffle_id, task_index, buckets, payload)
        }
        (_, None) => Err(StageTaskError::new(
            SqlFailureKind::Decode,
            "shuffle stage given no output shuffle",
        )),
    }
}

fn finish_stored(
    runtime: &StageRuntime,
    shuffle_id: usize,
    task_index: usize,
    buckets: Result<Vec<Vec<Vec<u8>>>, TaskFailure>,
    payload: &SqlStagePayload,
) -> Result<StageOutput, StageTaskError> {
    let framed: Vec<Vec<u8>> = buckets
        .map_err(|e| classify_failure(e, payload, task_index))?
        .iter()
        .map(|blobs| pack_frames(blobs.iter().map(Vec::as_slice)))
        .collect();
    let output = StageOutput::Stored {
        buckets: framed.len(),
        bytes: framed.iter().map(Vec::len).sum(),
    };
    runtime.store.store(shuffle_id, task_index, framed)?;
    Ok(output)
}

/// A failure while draining a stage stream, before it is mapped to a [`StageTaskError`].
enum TaskFailure {
    DataFusion(DataFusionError),
    RowLimit(u64),
}

fn classify_failure(
    failure: TaskFailure,
    payload: &SqlStagePayload,
    task_index: usize,
) -> StageTaskError {
    match failure {
        TaskFailure::DataFusion(e) => classify(&e, payload, task_index),
        TaskFailure::RowLimit(limit) => StageTaskError::new(
            SqlFailureKind::RowLimit,
            format!(
                "stage {} task {task_index} produced more than {limit} rows",
                payload.stage_id
            ),
        ),
    }
}

impl From<DataFusionError> for TaskFailure {
    fn from(error: DataFusionError) -> Self {
        Self::DataFusion(error)
    }
}

async fn collect_buckets(
    mut stream: SendableRecordBatchStream,
    buckets: usize,
) -> Result<Vec<Vec<Vec<u8>>>, TaskFailure> {
    let mut out: Vec<Vec<Vec<u8>>> = vec![Vec::new(); buckets];
    while let Some(batch) = stream.try_next().await? {
        for (bucket, blob) in blob_rows(&batch)? {
            let slot = out.get_mut(bucket as usize).ok_or_else(|| {
                DataFusionError::Internal(format!("writer emitted bucket {bucket} of {buckets}"))
            })?;
            slot.push(blob.to_vec());
        }
    }
    Ok(out)
}

async fn collect_rows(
    mut stream: SendableRecordBatchStream,
    max_rows: u64,
) -> Result<StageOutput, TaskFailure> {
    let schema = stream.schema();
    let mut rows = 0_usize;
    let mut writer: Option<StreamWriter<Vec<u8>>> = None;
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        rows += batch.num_rows();
        if max_rows > 0 && rows as u64 > max_rows {
            return Err(TaskFailure::RowLimit(max_rows));
        }
        let writer = match &mut writer {
            Some(writer) => writer,
            None => writer.insert(StreamWriter::try_new(Vec::new(), &schema).map_err(arrow)?),
        };
        write_batch(writer, &batch)?;
    }
    let ipc = match writer {
        Some(mut writer) => {
            writer.finish().map_err(arrow)?;
            writer.into_inner().map_err(arrow)?
        }
        None => Vec::new(),
    };
    Ok(StageOutput::Rows { rows, ipc })
}

fn write_batch(writer: &mut StreamWriter<Vec<u8>>, batch: &RecordBatch) -> Result<(), TaskFailure> {
    writer.write(batch).map_err(arrow)?;
    Ok(())
}

fn arrow(error: datafusion::arrow::error::ArrowError) -> TaskFailure {
    TaskFailure::DataFusion(DataFusionError::from(error))
}

/// The session a stage task runs in: the shared staged-execution settings plus the task's
/// memory pool and spill disk.
fn task_session(
    limits: &SqlTaskLimits,
    spill_dir: Option<&Path>,
    hook: Option<&RuntimeHook>,
) -> Result<SessionContext, DataFusionError> {
    let mut config = configure_session(SessionConfig::new());
    let mut runtime = RuntimeEnvBuilder::new();
    if limits.memory_bytes > 0 {
        let bytes = usize::try_from(limits.memory_bytes).unwrap_or(usize::MAX);
        runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(bytes)));
        // Sorts hold back a reservation to merge spilled runs; the default exceeds a small pool.
        let execution = &mut config.options_mut().execution;
        execution.sort_spill_reservation_bytes =
            execution.sort_spill_reservation_bytes.min(bytes / 32);
    }
    let mut disk = DiskManagerBuilder::default();
    if let Some(dir) = spill_dir {
        std::fs::create_dir_all(dir).map_err(DataFusionError::from)?;
        disk = disk.with_mode(DiskManagerMode::Directories(vec![dir.to_path_buf()]));
    }
    if limits.spill_bytes > 0 {
        disk = disk.with_max_temp_directory_size(limits.spill_bytes);
    }
    let env: Arc<RuntimeEnv> = runtime.with_disk_manager_builder(disk).build_arc()?;
    if let Some(hook) = hook {
        hook(&env);
    }
    Ok(SessionContext::new_with_config_rt(config, env))
}

/// A plan that does not decode is a `Decode` failure, except when the gate refused shipped code:
/// that is an unsupported request, and keeps its stable `code_shipping_*` code in the message.
fn decode_failure(error: DataFusionError) -> StageTaskError {
    let refused = matches!(
        error.find_root(),
        DataFusionError::External(source)
            if matches!(
                source.downcast_ref::<ScriptUdfError>(),
                Some(ScriptUdfError::CodeShipping(_))
            )
    );
    let kind = if refused {
        SqlFailureKind::Unsupported
    } else {
        SqlFailureKind::Decode
    };
    StageTaskError::new(kind, format!("stage plan: {error}"))
}

/// Refuse plans a worker must not run: write sinks, and a partition the plan does not have.
fn check_runnable(plan: &Arc<dyn ExecutionPlan>, task_index: usize) -> Result<(), StageTaskError> {
    let mut sink = None;
    plan.apply(|node| {
        if node.name().contains("DataSink") {
            sink = Some(node.name().to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|e| StageTaskError::new(SqlFailureKind::Decode, e.to_string()))?;
    if let Some(name) = sink {
        return Err(StageTaskError::new(
            SqlFailureKind::Unsupported,
            format!("workers do not run write nodes ({name})"),
        ));
    }
    let partitions = plan.properties().output_partitioning().partition_count();
    if task_index >= partitions {
        return Err(StageTaskError::new(
            SqlFailureKind::Decode,
            format!("task {task_index} of a stage with {partitions} partitions"),
        ));
    }
    Ok(())
}

/// Refuse a plan that scans a table its blob does not declare.
fn check_tables(
    plan: &Arc<dyn ExecutionPlan>,
    declared: &[TableRef],
) -> Result<(), StageTaskError> {
    let mut undeclared = None;
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<TableScanExec>()
            && !declared.contains(&scan.table())
        {
            undeclared = Some(scan.table().table_id);
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|e| StageTaskError::new(SqlFailureKind::Decode, e.to_string()))?;
    match undeclared {
        Some(id) => Err(StageTaskError::new(
            SqlFailureKind::Decode,
            format!("stage plan scans table {id}, which its blob does not declare"),
        )),
        None => Ok(()),
    }
}

/// Map a DataFusion error to the typed failure the driver reads.
fn classify(
    error: &DataFusionError,
    payload: &SqlStagePayload,
    task_index: usize,
) -> StageTaskError {
    let text = error.to_string();
    if let Some(info) = FetchFailedInfo::find_in(&text) {
        return StageTaskError::FetchFailed(info);
    }
    if let Some(miss) = TableMiss::find_in(&text) {
        return StageTaskError::Failure(miss.into_failure());
    }
    let kind = match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => SqlFailureKind::MemoryExceeded,
        _ => SqlFailureKind::Execution,
    };
    StageTaskError::new(
        kind,
        format!("stage {} task {task_index}: {text}", payload.stage_id),
    )
}
