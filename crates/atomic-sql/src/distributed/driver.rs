//! Driver side of distributed SQL: plan, split, serialize, submit, decode.

use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::error::ComputeError;
use atomic_data::distributed::TableStore;
use atomic_data::distributed::{SqlFailureKind, SqlTaskLimits};
use atomic_scheduler::{
    SchedulerError, SqlJob, SqlJobStage, SqlStageStats, TablePin, TableRecovery,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;

use super::blob::StageBlob;
use super::table_ops;
use super::task::decode_result_rows;
use crate::conf::QueryLimits;
use crate::errors::{AtomicSqlError, Result};
use crate::object_stores::StoreSpec;
use crate::rdd_table::RddScanExec;
use crate::script_udf::kind_in_message;
use crate::stages::{
    AtomicPhysicalCodec, LocalStageRunner, Stage, StageRunError, StageSplitter, StagedQuery,
    TableRef, TableScanExec, TableSourceKind, plan_for_stages_with,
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

/// Shown when a plan holds a scan that keeps a handle to driver memory.
const DRIVER_SCAN_MESSAGE: &str = "this plan scans an RDD through a driver-only table provider; \
     register the RDD with register_rdd so its scan runs where the partitions are";

/// What a job needs besides its stage plans.
#[derive(Clone, Default)]
pub struct JobExtras {
    /// Object stores the stage plans' scans resolve through. Their specs travel in each stage's
    /// plan blob; no credential is part of a spec.
    pub stores: Vec<StoreSpec>,
    /// Rebuilds a table partition a worker lost.
    pub recovery: Option<Arc<dyn TableRecovery>>,
    /// The final stage stores its output as a persistent table instead of returning rows. Plan
    /// the query with [`StageSplitter::with_final_output`] set to `OutputPartitioning::Single`.
    pub persist_final: bool,
}

pub(crate) async fn run(
    session: &SessionContext,
    compute: Option<&Arc<Context>>,
    query: &str,
    limits: &QueryLimits,
    options: SQLOptions,
    extras: &JobExtras,
) -> Result<DistributedQuery> {
    std::hint::black_box(super::worker::registered_key());
    std::hint::black_box(table_ops::registered_key());
    let plan = plan_for_stages_with(session, query, options).await?;
    ensure_no_driver_scan(&plan)?;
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

    let job = build_job_with(&staged, limits, || compute.new_shuffle_id(), extras)?;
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
    outcome.map_err(map_run_error)
}

/// The failure of an in-process staged run as the error the caller sees.
pub(crate) fn map_run_error(error: StageRunError) -> AtomicSqlError {
    match error {
        StageRunError::Task { source, .. } | StageRunError::Stage { source, .. } => {
            AtomicSqlError::from(source)
        }
    }
}

/// Refuse a plan that holds a scan whose data lives only in driver memory. Table scans
/// (`TableScanExec`) are not such scans: they name a table and serialize.
pub(crate) fn ensure_no_driver_scan(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let mut found = false;
    plan.apply(|node| {
        if node.is::<RddScanExec>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if found {
        return Err(AtomicSqlError::DriverOnly(DRIVER_SCAN_MESSAGE.to_string()));
    }
    Ok(())
}

/// Serialize every stage and describe the query as a scheduler job.
///
/// Fails with [`AtomicSqlError::Unsupported`] when a stage holds a node `datafusion-proto`
/// cannot serialize, which is how a table that lives only in driver memory is refused.
pub fn build_job(
    staged: &StagedQuery,
    limits: &QueryLimits,
    new_shuffle_id: impl FnMut() -> usize,
) -> Result<SqlJob> {
    build_job_with(staged, limits, new_shuffle_id, &JobExtras::default())
}

/// [`build_job`] with object stores, table recovery and a persisted final stage.
///
/// Every stage's plan bytes become a [`StageBlob`] carrying `extras.stores` and the tables the
/// stage scans, and each task that scans a table partition is pinned to the worker holding it.
pub fn build_job_with(
    staged: &StagedQuery,
    limits: &QueryLimits,
    mut new_shuffle_id: impl FnMut() -> usize,
    extras: &JobExtras,
) -> Result<SqlJob> {
    let codec = AtomicPhysicalCodec::default();
    let mut stages = Vec::with_capacity(staged.stages.len());
    for stage in &staged.stages {
        let plan = codec.encode_plan(Arc::clone(&stage.plan)).map_err(|e| {
            AtomicSqlError::Unsupported(format!(
                "stage {} cannot be sent to a worker: {e}; distributed SQL reads files and \
                 registered tables",
                stage.id
            ))
        })?;
        let blob = StageBlob {
            stores: extras.stores.clone(),
            tables: scanned_tables(&stage.plan)?,
            plan,
        };
        stages.push(SqlJobStage {
            stage_id: stage.id,
            shuffle_id: new_shuffle_id(),
            task_count: stage.task_count,
            plan_bytes: blob.encode(),
            input_stage_ids: stage.input_stage_ids.clone(),
            pins: stage_pins(stage)?,
            persist: extras.persist_final && stage.id == staged.final_stage,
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
        recovery: extras.recovery.clone(),
        final_tasks: None,
    })
}

/// The distinct tables a stage plan scans.
fn scanned_tables(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<TableRef>> {
    let mut tables = Vec::new();
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<TableScanExec>()
            && !tables.contains(&scan.table())
        {
            tables.push(scan.table());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(tables)
}

/// The table partition each task of `stage` scans, or an empty list when it scans none.
///
/// Task `t` runs output partition `t` of the stage plan. A scan under a union supplies a slice
/// of those partitions, so the walk follows the union's child offsets. A task that would read
/// partitions from more than one worker cannot be pinned and is refused.
fn stage_pins(stage: &Stage) -> Result<Vec<Option<TablePin>>> {
    let mut found_any = false;
    let mut pins = Vec::with_capacity(stage.task_count);
    for task in 0..stage.task_count {
        let mut reads = Vec::new();
        partition_reads(&stage.plan, task, &mut reads);
        reads.dedup();
        if reads.len() > 1 {
            return Err(AtomicSqlError::Unsupported(format!(
                "stage {} task {task} scans {} table partitions, which live on different \
                 workers; scan one table per stage (for example by joining them)",
                stage.id,
                reads.len()
            )));
        }
        found_any |= !reads.is_empty();
        pins.push(reads.pop().map(|(table, partition)| {
            let (store, id) = match table.kind {
                TableSourceKind::RddCache { rdd_id } => (TableStore::Cache, rdd_id),
                TableSourceKind::StageOutput { shuffle_id } => (TableStore::Output, shuffle_id),
            };
            TablePin {
                store,
                id,
                partition,
            }
        }));
    }
    Ok(if found_any { pins } else { Vec::new() })
}

/// Collect the `(table, partition)` reads that executing `partition` of `node` performs.
fn partition_reads(
    node: &Arc<dyn ExecutionPlan>,
    partition: usize,
    reads: &mut Vec<(TableRef, usize)>,
) {
    if let Some(scan) = node.downcast_ref::<TableScanExec>() {
        reads.push((scan.table(), partition));
    } else if node.is::<UnionExec>() {
        let mut offset = 0;
        for child in node.children() {
            let width = child.properties().output_partitioning().partition_count();
            if partition < offset + width {
                partition_reads(child, partition - offset, reads);
                return;
            }
            offset += width;
        }
    } else {
        for child in node.children() {
            partition_reads(child, partition, reads);
        }
    }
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

pub(crate) fn map_compute_error(error: ComputeError, limits: &QueryLimits) -> AtomicSqlError {
    let ComputeError::SchedulerError(error) = error else {
        return AtomicSqlError::Distributed(error.to_string());
    };
    match error {
        SchedulerError::SqlTask {
            stage_id,
            task,
            failure,
        } => match failure.kind {
            _ if kind_in_message(&failure.message).is_some() => {
                AtomicSqlError::from_script_message(failure.message)
            }
            SqlFailureKind::MemoryExceeded => AtomicSqlError::MemoryLimitExceeded(failure.message),
            SqlFailureKind::Timeout => AtomicSqlError::Timeout(limits.timeout.unwrap_or_default()),
            SqlFailureKind::RowLimit => AtomicSqlError::RowLimitExceeded {
                limit: limits.max_rows.unwrap_or_default(),
            },
            SqlFailureKind::Unsupported => AtomicSqlError::Unsupported(failure.message),
            SqlFailureKind::Decode
            | SqlFailureKind::Execution
            | SqlFailureKind::Input
            | SqlFailureKind::TableMiss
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::joins::CrossJoinExec;

    use super::*;

    fn scan(table_id: u64, rdd_id: usize, partitions: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let table = TableRef {
            table_id,
            kind: TableSourceKind::RddCache { rdd_id },
        };
        Arc::new(TableScanExec::try_new(table, schema, partitions, None).expect("scan"))
    }

    fn job(plan: Arc<dyn ExecutionPlan>) -> Result<SqlJob> {
        let staged = StageSplitter::split(plan).expect("split");
        let mut next = 0;
        build_job(&staged, &QueryLimits::default(), || {
            next += 1;
            next
        })
    }

    fn pin(id: usize, partition: usize) -> Option<TablePin> {
        Some(TablePin {
            store: TableStore::Cache,
            id,
            partition,
        })
    }

    #[test]
    fn scan_pins_partitions() {
        let job = job(scan(1, 70, 3)).expect("job");
        assert_eq!(job.stages[0].pins, vec![pin(70, 0), pin(70, 1), pin(70, 2)]);
    }

    #[test]
    fn union_pins_offsets() {
        let union = UnionExec::try_new(vec![scan(1, 70, 2), scan(2, 71, 3)]).expect("union");
        let job = job(union).expect("job");
        assert_eq!(
            job.stages[0].pins,
            vec![pin(70, 0), pin(70, 1), pin(71, 0), pin(71, 1), pin(71, 2)]
        );
    }

    #[test]
    fn two_scans_refused() {
        let cross = Arc::new(CrossJoinExec::new(scan(1, 70, 1), scan(2, 71, 2)));
        let error = job(cross).expect_err("a task would read two workers");
        assert!(matches!(error, AtomicSqlError::Unsupported(_)), "{error}");
    }

    #[test]
    fn blob_names_tables() {
        let job = job(scan(4, 70, 2)).expect("job");
        let blob = StageBlob::decode(&job.stages[0].plan_bytes).expect("blob");
        assert_eq!(blob.tables.len(), 1);
        assert_eq!(blob.tables[0].table_id, 4);
    }
}
