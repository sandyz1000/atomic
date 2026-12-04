//! Runs a query through plain DataFusion (the oracle) and through split + serialize + run.

use std::fmt;
use std::time::Duration;

use atomic_sql::stages::{
    IpcCompression, LocalStageRunner, SplitError, StageReaderExec, StageSplitter, StageWriterExec,
    StagedQuery, plan_for_stages,
};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::SessionConfig;

use super::compare::{Order, compare};

/// Join strategy the session is steered toward, so one corpus covers every join node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinMode {
    /// DataFusion's defaults: small build sides become broadcast (`CollectLeft`) hash joins.
    Default,
    /// Hash joins are always partitioned.
    HashPartitioned,
    /// Sort-merge joins instead of hash joins.
    SortMerge,
    /// Order-preserving repartitions are preferred over re-sorting.
    PreferExistingSort,
}

impl JoinMode {
    pub const ALL: [JoinMode; 4] = [
        JoinMode::Default,
        JoinMode::HashPartitioned,
        JoinMode::SortMerge,
        JoinMode::PreferExistingSort,
    ];
}

#[derive(Debug, Clone, Copy)]
pub struct Setup {
    pub target_partitions: usize,
    pub join_mode: JoinMode,
}

impl fmt::Display for Setup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tp={} {:?}", self.target_partitions, self.join_mode)
    }
}

pub fn session(setup: Setup) -> SessionContext {
    let mut config = SessionConfig::new()
        .with_target_partitions(setup.target_partitions)
        .with_batch_size(256);
    match setup.join_mode {
        JoinMode::Default => {}
        JoinMode::HashPartitioned => {
            config = config
                .set_usize(
                    "datafusion.optimizer.hash_join_single_partition_threshold",
                    0,
                )
                .set_usize(
                    "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                    0,
                );
        }
        JoinMode::SortMerge => {
            config = config
                .set_bool("datafusion.optimizer.prefer_hash_join", false)
                .set_usize(
                    "datafusion.optimizer.hash_join_single_partition_threshold",
                    0,
                )
                .set_usize(
                    "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                    0,
                );
        }
        JoinMode::PreferExistingSort => {
            config = config.set_bool("datafusion.optimizer.prefer_existing_sort", true);
        }
    }
    SessionContext::new_with_config(config)
}

#[derive(Debug)]
pub enum Verdict {
    /// Both paths agreed; `stages` is the stage count of the staged plan.
    Equal { stages: usize },
    /// The splitter refused the plan at `node`.
    Unsupported { node: String },
}

const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

/// Compare `sql` on the oracle and on the staged path. `Err` carries a full diagnosis.
pub async fn check(ctx: &SessionContext, sql: &str, order: Order) -> Result<Verdict, String> {
    check_with(ctx, sql, order, IpcCompression::None).await
}

/// [`check`] with the stage writers compressing their IPC blobs.
pub async fn check_with(
    ctx: &SessionContext,
    sql: &str,
    order: Order,
    compression: IpcCompression,
) -> Result<Verdict, String> {
    tokio::time::timeout(QUERY_TIMEOUT, check_inner(ctx, sql, order, compression))
        .await
        .map_err(|_| format!("timed out after {QUERY_TIMEOUT:?}: {sql}"))?
}

async fn check_inner(
    ctx: &SessionContext,
    sql: &str,
    order: Order,
    compression: IpcCompression,
) -> Result<Verdict, String> {
    let oracle = ctx
        .sql(sql)
        .await
        .map_err(|e| format!("oracle planning failed: {e}\n{sql}"))?
        .collect()
        .await
        .map_err(|e| format!("oracle failed: {e}\n{sql}"))?;

    let plan = plan_for_stages(ctx, sql)
        .await
        .map_err(|e| format!("staged planning failed: {e}\n{sql}"))?;
    let staged = match StageSplitter::default()
        .with_compression(compression)
        .split_plan(plan)
    {
        Ok(staged) => staged,
        Err(SplitError::Unsupported { node, .. }) => return Ok(Verdict::Unsupported { node }),
        Err(e) => return Err(format!("split failed: {e}\n{sql}")),
    };
    validate(&staged).map_err(|e| format!("invalid stage graph: {e}\n{sql}\n{staged}"))?;
    let actual = LocalStageRunner::new(ctx)
        .run(&staged)
        .await
        .map_err(|e| format!("staged run failed: {e}\n{sql}\n{staged}"))?;

    compare(&oracle, &actual, order).map_err(|diff| format!("{diff}\n{sql}\n{staged}"))?;
    Ok(Verdict::Equal {
        stages: staged.stages.len(),
    })
}

/// Structural invariants of a staged query: ids ascend and the final stage is last, every reader
/// points at an earlier stage and agrees with that stage's output bucket count, and every stage
/// root is a writer whose task count is its input's partition count.
pub fn validate(staged: &StagedQuery) -> Result<(), String> {
    let mut previous = 0;
    for stage in &staged.stages {
        if stage.id <= previous {
            return Err(format!("stage ids not ascending at {}", stage.id));
        }
        previous = stage.id;
        let writer = stage
            .plan
            .downcast_ref::<StageWriterExec>()
            .ok_or_else(|| format!("stage {} root is not a writer", stage.id))?;
        if writer.input().output_partitioning().partition_count() != stage.task_count {
            return Err(format!("stage {} task count mismatch", stage.id));
        }
        let mut readers = Vec::new();
        stage
            .plan
            .apply(|node| {
                if let Some(reader) = node.downcast_ref::<StageReaderExec>() {
                    readers.push((
                        reader.stage_id(),
                        node.output_partitioning().partition_count(),
                    ));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .map_err(|e| e.to_string())?;
        for (upstream, buckets) in &readers {
            let up = staged
                .stage(*upstream)
                .filter(|up| up.id < stage.id)
                .ok_or_else(|| format!("stage {} reads missing stage {upstream}", stage.id))?;
            if up.output.buckets() != *buckets {
                return Err(format!(
                    "stage {} reads {buckets} buckets of stage {upstream}, which writes {}",
                    stage.id,
                    up.output.buckets()
                ));
            }
            if !stage.input_stage_ids.contains(upstream) {
                return Err(format!("stage {} does not list input {upstream}", stage.id));
            }
        }
    }
    if staged.stages.last().map(|s| s.id) != Some(staged.final_stage) {
        return Err("final stage is not the last stage".to_string());
    }
    Ok(())
}
