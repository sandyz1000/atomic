//! Driver side of distributed SQL: plan, split, serialize, submit, decode.

use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::error::ComputeError;
use atomic_data::distributed::{SqlFailureKind, SqlTaskLimits};
use atomic_scheduler::{SchedulerError, SqlJob, SqlJobStage, SqlStageStats};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::physical_plan::ExecutionPlan;

use super::task::decode_result_rows;
use crate::conf::QueryLimits;
use crate::errors::{AtomicSqlError, Result};
use crate::rdd_table::RddScanExec;
use crate::stages::{
    AtomicPhysicalCodec, LocalStageRunner, StageRunError, StageSplitter, StagedQuery,
    plan_for_stages_with,
};

/// Where a query ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// Stage tasks ran on workers; only the final stage's rows came back to the driver.
    Workers,
    /// The context has no workers: the staged plan ran in this process.
    Driver,
}

/// The result of [`AtomicSqlContext::sql_distributed`](crate::context::AtomicSqlContext).
#[derive(Debug, Clone)]
pub struct DistributedQuery {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    pub placement: Placement,
    /// What ran per stage; empty when the query ran on the driver.
    pub stages: Vec<SqlStageStats>,
    /// The stage plan, as `explain_stages` prints it.
    pub plan: String,
}

impl DistributedQuery {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Shown when a plan reads an RDD-backed table, whose scan holds a handle to driver memory.
const RDD_TABLE_MESSAGE: &str = "RDD-backed tables run on the driver; distributed SQL reads files";

pub(crate) async fn run(
    session: &SessionContext,
    compute: Option<&Arc<Context>>,
    query: &str,
    limits: &QueryLimits,
    options: SQLOptions,
) -> Result<DistributedQuery> {
    std::hint::black_box(super::worker::registered_key());
    let plan = plan_for_stages_with(session, query, options).await?;
    if reads_rdd_table(&plan)? {
        return Err(AtomicSqlError::DriverOnly(RDD_TABLE_MESSAGE.to_string()));
    }
    let schema = plan.schema();
    let staged = StageSplitter::split(plan)?;
    let plan_text = staged.to_string();

    let Some(compute) = compute.filter(|compute| compute.is_distributed()) else {
        let batches = run_on_driver(session, &staged, limits).await?;
        check_rows(&batches, limits)?;
        return Ok(DistributedQuery {
            schema,
            batches,
            placement: Placement::Driver,
            stages: Vec::new(),
            plan: plan_text,
        });
    };

    let job = build_job(&staged, limits, || compute.new_shuffle_id())?;
    let output = compute
        .run_sql_job(job)
        .await
        .map_err(|error| map_compute_error(error, limits))?;
    let mut batches = Vec::new();
    for bytes in &output.results {
        batches.extend(decode_result_rows(bytes)?);
    }
    check_rows(&batches, limits)?;
    Ok(DistributedQuery {
        schema,
        batches,
        placement: Placement::Workers,
        stages: output.stats,
        plan: plan_text,
    })
}

/// Run the staged plan in this process, within the job's timeout.
///
/// With a timeout the plan runs on its own task: a stage that never yields to the runtime cannot
/// be interrupted, but the caller still gets `Timeout` on time while the abandoned task is
/// aborted at its next yield.
async fn run_on_driver(
    session: &SessionContext,
    staged: &StagedQuery,
    limits: &QueryLimits,
) -> Result<Vec<RecordBatch>> {
    let outcome = match limits.timeout {
        Some(timeout) => {
            let (session, staged) = (session.clone(), staged.clone());
            let mut task =
                tokio::spawn(async move { LocalStageRunner::new(&session).run(&staged).await });
            match tokio::time::timeout(timeout, &mut task).await {
                Ok(joined) => joined.map_err(|e| AtomicSqlError::Internal(e.to_string()))?,
                Err(_) => {
                    task.abort();
                    return Err(AtomicSqlError::Timeout(timeout));
                }
            }
        }
        None => LocalStageRunner::new(session).run(staged).await,
    };
    outcome.map_err(|error| match error {
        StageRunError::Task { source, .. } | StageRunError::Stage { source, .. } => {
            AtomicSqlError::from(source)
        }
    })
}

fn reads_rdd_table(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if node.is::<RddScanExec>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Serialize every stage and describe the query as a scheduler job.
///
/// Fails with [`AtomicSqlError::Unsupported`] when a stage holds a node `datafusion-proto`
/// cannot serialize, which is how a table that lives only in driver memory is refused.
pub fn build_job(
    staged: &StagedQuery,
    limits: &QueryLimits,
    mut new_shuffle_id: impl FnMut() -> usize,
) -> Result<SqlJob> {
    let codec = AtomicPhysicalCodec::default();
    let mut stages = Vec::with_capacity(staged.stages.len());
    for stage in &staged.stages {
        let plan_bytes = codec.encode_plan(Arc::clone(&stage.plan)).map_err(|e| {
            AtomicSqlError::Unsupported(format!(
                "stage {} cannot be sent to a worker: {e}; distributed SQL reads files",
                stage.id
            ))
        })?;
        stages.push(SqlJobStage {
            stage_id: stage.id,
            shuffle_id: new_shuffle_id(),
            task_count: stage.task_count,
            plan_bytes,
            input_stage_ids: stage.input_stage_ids.clone(),
        });
    }
    Ok(SqlJob {
        stages,
        final_stage: staged.final_stage,
        limits: SqlTaskLimits {
            memory_bytes: limits.memory_bytes.map_or(0, |bytes| bytes as u64),
            spill_bytes: 0,
            timeout_ms: limits
                .timeout
                .map_or(0, |timeout| timeout.as_millis().max(1) as u64),
            max_result_rows: limits.max_rows.map_or(0, |rows| rows as u64),
        },
        timeout: limits.timeout,
    })
}

fn check_rows(batches: &[RecordBatch], limits: &QueryLimits) -> Result<()> {
    let Some(limit) = limits.max_rows else {
        return Ok(());
    };
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if rows > limit {
        return Err(AtomicSqlError::RowLimitExceeded { limit });
    }
    Ok(())
}

fn map_compute_error(error: ComputeError, limits: &QueryLimits) -> AtomicSqlError {
    let ComputeError::SchedulerError(error) = error else {
        return AtomicSqlError::Distributed(error.to_string());
    };
    match error {
        SchedulerError::SqlTask {
            stage_id,
            task,
            failure,
        } => match failure.kind {
            SqlFailureKind::MemoryExceeded => AtomicSqlError::MemoryLimitExceeded(failure.message),
            SqlFailureKind::Timeout => AtomicSqlError::Timeout(limits.timeout.unwrap_or_default()),
            SqlFailureKind::RowLimit => AtomicSqlError::RowLimitExceeded {
                limit: limits.max_rows.unwrap_or_default(),
            },
            SqlFailureKind::Unsupported => AtomicSqlError::Unsupported(failure.message),
            SqlFailureKind::Decode
            | SqlFailureKind::Execution
            | SqlFailureKind::Input
            | SqlFailureKind::Cancelled => AtomicSqlError::Stage {
                stage_id,
                task,
                message: failure.message,
            },
        },
        SchedulerError::JobTimeout { timeout, .. } => AtomicSqlError::Timeout(timeout),
        SchedulerError::Cancelled(run_id) => AtomicSqlError::Cancelled(run_id),
        other => AtomicSqlError::Distributed(other.to_string()),
    }
}
