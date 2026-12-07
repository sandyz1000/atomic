//! Cuts a DataFusion physical plan into stages.
//!
//! The cut points and the writer/reader pairing follow the static planner of Apache DataFusion
//! Ballista (Apache-2.0): stages end at `CoalescePartitionsExec`, `SortPreservingMergeExec` and
//! hash `RepartitionExec`, and the stage root writes buckets that the consumer reads through a
//! late-bound reader. The node whitelist, the broadcast-join handling and the ordering repair
//! are Atomic's own.
//!
//! # Correctness contract
//!
//! A stage runs one task per output partition of its plan, each task in a separate decoded copy
//! of the plan. A node is therefore splittable only if executing partition `p` never depends on
//! state shared with other partitions of the same node. Nodes that share state across partitions
//! are either cut away (coalesce, merge, repartition), moved behind a single-bucket stage
//! (broadcast build sides), or rejected with [`SplitError::Unsupported`]. Unknown nodes are
//! rejected: the splitter never returns a plan it cannot show to be equivalent.

use std::fmt;
use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::execution_props::ScalarSubqueryResults;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, PartitionMode, SortMergeJoinExec,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::InterleaveExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, displayable,
    with_new_children_if_necessary,
};

use super::reader::StageReaderExec;
use super::stable_hash::supports as supports_stable_hash;
use super::writer::{IpcCompression, OutputPartitioning, StageWriterExec};

/// Nodes whose partitions execute independently. Anything else is rejected.
const PARTITION_LOCAL_NODES: &[&str] = &[
    "AggregateExec",
    "AsyncFuncExec",
    "BoundedWindowAggExec",
    "BufferExec",
    "CoalesceBatchesExec",
    "CooperativeExec",
    "CrossJoinExec",
    "DataSourceExec",
    "EmptyExec",
    "FilterExec",
    "GlobalLimitExec",
    "InterleaveExec",
    "LazyMemoryExec",
    "LocalLimitExec",
    "PlaceholderRowExec",
    "ProjectionExec",
    "RddScanExec",
    "SortExec",
    "SortMergeJoinExec",
    "TableScanExec",
    "UnionExec",
    "UnnestExec",
    "WindowAggExec",
];

/// Why a plan could not be split.
#[derive(Debug, thiserror::Error)]
pub enum SplitError {
    /// `node` cannot be split without risking a wrong answer.
    #[error("cannot split plan node {node}: {reason}")]
    Unsupported { node: String, reason: String },

    #[error(transparent)]
    DataFusion(#[from] DataFusionError),
}

fn unsupported(node: &str, reason: &str) -> SplitError {
    SplitError::Unsupported {
        node: node.to_string(),
        reason: reason.to_string(),
    }
}

/// One stage of a [`StagedQuery`].
#[derive(Debug, Clone)]
pub struct Stage {
    /// Stable id. Ids ascend in dependency order: a stage's inputs have smaller ids.
    pub id: u32,
    /// The stage plan. Its root is a [`StageWriterExec`].
    pub plan: Arc<dyn ExecutionPlan>,
    /// Ids of the stages this plan reads through [`StageReaderExec`] leaves.
    pub input_stage_ids: Vec<u32>,
    /// How the root writer buckets its output.
    pub output: OutputPartitioning,
    /// Number of tasks: one per output partition of the plan under the writer.
    pub task_count: usize,
}

/// The stages of one query, in dependency order.
#[derive(Debug, Clone)]
pub struct StagedQuery {
    pub stages: Vec<Stage>,
    /// Id of the stage whose output is the query result.
    pub final_stage: u32,
}

impl StagedQuery {
    pub fn stage(&self, id: u32) -> Option<&Stage> {
        self.stages.iter().find(|stage| stage.id == id)
    }
}

impl fmt::Display for StagedQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for stage in &self.stages {
            let inputs = stage
                .input_stage_ids
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            writeln!(
                f,
                "Stage {}: tasks={}, inputs=[{}], output={}",
                stage.id, stage.task_count, inputs, stage.output
            )?;
            for line in displayable(stage.plan.as_ref())
                .indent(false)
                .to_string()
                .lines()
            {
                writeln!(f, "  {line}")?;
            }
        }
        Ok(())
    }
}

/// Splits a physical plan into a [`StagedQuery`].
///
/// The plan must come from a session configured with
/// [`configure_session`](super::configure_session).
#[derive(Debug, Default)]
pub struct StageSplitter {
    compression: IpcCompression,
    final_output: Option<OutputPartitioning>,
    next_id: u32,
    stages: Vec<Stage>,
}

impl StageSplitter {
    /// Split `plan` with uncompressed IPC blobs.
    pub fn split(plan: Arc<dyn ExecutionPlan>) -> Result<StagedQuery, SplitError> {
        Self::default().split_plan(plan)
    }

    /// Compress each IPC blob the stage writers produce.
    pub fn with_compression(mut self, compression: IpcCompression) -> Self {
        self.compression = compression;
        self
    }

    /// End the query in a stage that stores its output buckets instead of returning rows.
    ///
    /// `OutputPartitioning::Single` makes task `t` store its whole output as bucket 0 of map
    /// output `t`, which is how a persisted table keeps one partition per task.
    pub fn with_final_output(mut self, output: OutputPartitioning) -> Self {
        self.final_output = Some(output);
        self
    }

    pub fn split_plan(mut self, plan: Arc<dyn ExecutionPlan>) -> Result<StagedQuery, SplitError> {
        let root = self.walk(plan)?;
        let output = self
            .final_output
            .take()
            .unwrap_or(OutputPartitioning::Result);
        let final_stage = self.push_stage(root, output)?;
        Ok(StagedQuery {
            stages: self.stages,
            final_stage,
        })
    }

    fn walk(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        check_supported(&plan)?;
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            return self.walk_hash_join(&plan, join);
        }
        if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
            return self.walk_broadcast_join(&plan, join.left(), join.right(), *join.join_type());
        }
        if let Some(subqueries) = plan.downcast_ref::<ScalarSubqueryExec>() {
            return self.walk_scalar_subquery(subqueries);
        }

        let mut children = Vec::new();
        for child in plan.children() {
            children.push(self.walk(Arc::clone(child))?);
        }

        if plan.is::<SortMergeJoinExec>() || plan.is::<InterleaveExec>() {
            check_copartitioned(plan.name(), &children)?;
        }

        if plan.is::<CoalescePartitionsExec>() || plan.is::<SortPreservingMergeExec>() {
            // Each map task keeps its own output bucket, so per-partition row order survives for
            // the merge above the reader.
            let input = children.swap_remove(0);
            let buckets = input.output_partitioning().partition_count();
            let reader = self.cut(input, OutputPartitioning::Passthrough { buckets })?;
            return Ok(with_new_children_if_necessary(plan, vec![reader])?);
        }
        if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
            return self.walk_repartition(repartition, children.swap_remove(0));
        }
        Ok(with_new_children_if_necessary(plan, children)?)
    }

    fn walk_repartition(
        &mut self,
        repartition: &RepartitionExec,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        match repartition.partitioning() {
            Partitioning::Hash(exprs, buckets) => {
                let output = OutputPartitioning::Hash {
                    exprs: exprs.clone(),
                    buckets: *buckets,
                };
                let reader = self.cut(input, output)?;
                if !repartition.preserve_order() {
                    return Ok(reader);
                }
                // A sort-preserving repartition merges sorted runs per bucket. Across a stage
                // cut the runs arrive as separate map outputs, so restore the order by sorting
                // each bucket.
                let ordering = repartition
                    .properties()
                    .output_ordering()
                    .cloned()
                    .ok_or_else(|| {
                        unsupported(
                            "RepartitionExec",
                            "order-preserving repartition has no ordering",
                        )
                    })?;
                Ok(Arc::new(
                    SortExec::new(ordering, reader).with_preserve_partitioning(true),
                ))
            }
            // Round-robin only changes parallelism. Every consumer whose answer depends on
            // placement requires hash or single-partition input and has its own cut, so dropping
            // it cannot change a result.
            Partitioning::RoundRobinBatch(_) => Ok(input),
            Partitioning::UnknownPartitioning(_) => Err(unsupported(
                "RepartitionExec",
                "only hash and round-robin repartitioning can be split",
            )),
        }
    }

    fn walk_hash_join(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        join: &HashJoinExec,
    ) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        if join.dynamic_filter_expr().is_some() {
            return Err(unsupported(
                "HashJoinExec",
                "dynamic filter pushdown shares build bounds across partitions; plan with configure_session",
            ));
        }
        match join.partition_mode() {
            PartitionMode::Partitioned => {
                if join.null_aware {
                    return Err(unsupported(
                        "HashJoinExec",
                        "null-aware join needs the whole probe side in one partition",
                    ));
                }
                let left = self.walk(Arc::clone(join.left()))?;
                let right = self.walk(Arc::clone(join.right()))?;
                check_copartitioned("HashJoinExec", &[Arc::clone(&left), Arc::clone(&right)])?;
                Ok(with_new_children_if_necessary(
                    Arc::clone(plan),
                    vec![left, right],
                )?)
            }
            PartitionMode::CollectLeft => {
                self.walk_broadcast_join(plan, join.left(), join.right(), *join.join_type())
            }
            PartitionMode::Auto => Err(unsupported(
                "HashJoinExec",
                "partition mode Auto is not resolved",
            )),
        }
    }

    /// `ScalarSubqueryExec` evaluates its subqueries once and publishes the values to the
    /// expressions in its input through a shared container. That container cannot cross a stage
    /// boundary, so every stage cut out of the input whose plan reads a subquery value is wrapped
    /// in its own `ScalarSubqueryExec`, and each of its tasks evaluates the (small) subqueries
    /// itself.
    fn walk_scalar_subquery(
        &mut self,
        node: &ScalarSubqueryExec,
    ) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        let mut links = Vec::with_capacity(node.subqueries().len());
        for link in node.subqueries() {
            let plan = self.walk(Arc::clone(&link.plan))?;
            links.push(ScalarSubqueryLink {
                plan,
                index: link.index,
            });
        }
        let first_input_stage = self.stages.len();
        let input = self.walk(Arc::clone(node.input()))?;
        for index in first_input_stage..self.stages.len() {
            if reads_subquery_value(&self.stages[index].plan) {
                let wrapped = self.wrap_stage(&self.stages[index], &links, node.results())?;
                self.stages[index] = wrapped;
            }
        }
        Ok(Arc::new(ScalarSubqueryExec::new(
            input,
            links,
            node.results().clone(),
        )))
    }

    fn wrap_stage(
        &self,
        stage: &Stage,
        links: &[ScalarSubqueryLink],
        results: &ScalarSubqueryResults,
    ) -> Result<Stage, SplitError> {
        let writer = stage
            .plan
            .downcast_ref::<StageWriterExec>()
            .ok_or_else(|| unsupported(stage.plan.name(), "stage root is not a stage writer"))?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(ScalarSubqueryExec::new(
            Arc::clone(writer.input()),
            links.to_vec(),
            results.clone(),
        ));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StageWriterExec::new(
            stage.id,
            input,
            stage.output.clone(),
            writer.compression(),
        ));
        Ok(Stage {
            input_stage_ids: reader_stage_ids(&plan)?,
            plan,
            ..stage.clone()
        })
    }

    /// A join that collects its left input once and probes it from every right partition.
    ///
    /// The build side moves behind a single-bucket stage, so each probe task reads the whole of
    /// it. Join types that emit unmatched build rows track those rows in state shared by the
    /// probe partitions; split across tasks they would be emitted once per task. For those the
    /// probe side is also gathered into one partition.
    fn walk_broadcast_join(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        left: &Arc<dyn ExecutionPlan>,
        right: &Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        let mut build = Arc::clone(left);
        if build.is::<CoalescePartitionsExec>() && build.fetch().is_none() {
            build = Arc::clone(build.children()[0]);
        }
        let build = self.walk(build)?;
        let build = self.cut(build, OutputPartitioning::Single)?;

        let mut probe = self.walk(Arc::clone(right))?;
        if !probe_driven(join_type) && probe.output_partitioning().partition_count() > 1 {
            probe = self.cut(probe, OutputPartitioning::Single)?;
        }
        Ok(with_new_children_if_necessary(
            Arc::clone(plan),
            vec![build, probe],
        )?)
    }

    /// Close `input` as a stage and return the reader that consumes it.
    fn cut(
        &mut self,
        input: Arc<dyn ExecutionPlan>,
        output: OutputPartitioning,
    ) -> Result<Arc<dyn ExecutionPlan>, SplitError> {
        let schema = input.schema();
        let partitioning = match &output {
            OutputPartitioning::Hash { exprs, buckets } => {
                for expr in exprs {
                    let data_type = expr.data_type(&schema)?;
                    if !supports_stable_hash(&data_type) {
                        return Err(unsupported(
                            "StageWriterExec",
                            &format!("hash key of type {data_type} has no stable hash"),
                        ));
                    }
                }
                Partitioning::Hash(exprs.clone(), *buckets)
            }
            other => Partitioning::UnknownPartitioning(other.buckets()),
        };
        let stage_id = self.push_stage(input, output)?;
        Ok(Arc::new(StageReaderExec::new(
            stage_id,
            schema,
            partitioning,
        )))
    }

    fn push_stage(
        &mut self,
        input: Arc<dyn ExecutionPlan>,
        output: OutputPartitioning,
    ) -> Result<u32, SplitError> {
        let input = make_empty_exec_serde_safe(input)?;
        self.next_id += 1;
        let id = self.next_id;
        let task_count = input.output_partitioning().partition_count();
        let input_stage_ids = reader_stage_ids(&input)?;
        let plan = Arc::new(StageWriterExec::new(
            id,
            input,
            output.clone(),
            self.compression,
        ));
        self.stages.push(Stage {
            id,
            plan,
            input_stage_ids,
            output,
            task_count,
        });
        Ok(id)
    }
}

/// Operators that pair partition `p` of every input need those inputs bucketed by the same
/// function into the same number of buckets, over the same number of keys. Every writer uses the
/// one stable hash, which also equates equal values of different widths, so the function agrees by
/// construction; this guards the rest.
fn check_copartitioned(node: &str, inputs: &[Arc<dyn ExecutionPlan>]) -> Result<(), SplitError> {
    let counts: Vec<usize> = inputs
        .iter()
        .map(|input| input.output_partitioning().partition_count())
        .collect();
    if counts.windows(2).any(|pair| pair[0] != pair[1]) {
        return Err(unsupported(
            node,
            &format!("inputs have different bucket counts {counts:?}"),
        ));
    }
    let arities: Vec<usize> = inputs
        .iter()
        .filter_map(|input| match input.output_partitioning() {
            Partitioning::Hash(exprs, _) => Some(exprs.len()),
            _ => None,
        })
        .collect();
    if arities.windows(2).any(|pair| pair[0] != pair[1]) {
        return Err(unsupported(
            node,
            &format!("inputs are hashed on different key counts {arities:?}"),
        ));
    }
    Ok(())
}

/// True when the join emits rows only on behalf of the probe (right) side, so each probe task can
/// work from a private copy of the build side.
fn probe_driven(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark
    )
}

/// True when an expression in `plan` reads a scalar subquery value.
///
/// Plan nodes expose no generic expression walk, so this reads the rendered plan: a subquery
/// expression renders as `scalar_subquery(..)`. A false positive only costs a redundant
/// evaluation; a false negative fails loudly at decode time, never with a wrong answer.
fn reads_subquery_value(plan: &Arc<dyn ExecutionPlan>) -> bool {
    displayable(plan.as_ref())
        .indent(false)
        .to_string()
        .contains("scalar_subquery(")
}

fn check_supported(plan: &Arc<dyn ExecutionPlan>) -> Result<(), SplitError> {
    // `SortExec` reports itself as `SortExec(TopK)` when it has a fetch.
    let name = plan.name().split('(').next().unwrap_or_default();
    let known = PARTITION_LOCAL_NODES.contains(&name)
        || plan.is::<HashJoinExec>()
        || plan.is::<NestedLoopJoinExec>()
        || plan.is::<ScalarSubqueryExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<RepartitionExec>();
    if known {
        Ok(())
    } else {
        Err(unsupported(
            name,
            "node is not known to execute partitions independently",
        ))
    }
}

/// Ids of the stages `plan` reads, sorted and unique.
fn reader_stage_ids(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<u32>, SplitError> {
    let mut ids = Vec::new();
    plan.apply(|node| {
        if let Some(reader) = node.downcast_ref::<StageReaderExec>() {
            ids.push(reader.stage_id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

/// Replace every multi-partition `EmptyExec` with a round-robin repartition of a single-partition
/// one.
///
/// `datafusion-proto` encodes an `EmptyExec` as its schema alone, so a decoded node always has one
/// partition and a task for partition 1 fails. A `RepartitionExec` carries its partition count on
/// the wire. The same rewrite is used by Apache DataFusion Ballista.
fn make_empty_exec_serde_safe(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    plan.transform_up(|node| {
        let Some(empty) = node.downcast_ref::<EmptyExec>() else {
            return Ok(Transformed::no(node));
        };
        let partitions = empty.properties().output_partitioning().partition_count();
        if partitions <= 1 {
            return Ok(Transformed::no(node));
        }
        let single: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(empty.schema()));
        let spread = RepartitionExec::try_new(single, Partitioning::RoundRobinBatch(partitions))?;
        Ok(Transformed::yes(Arc::new(spread) as Arc<dyn ExecutionPlan>))
    })
    .data()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema, UnionFields, UnionMode};
    use datafusion::physical_expr::expressions::Column;

    use super::*;

    fn hashed(data_type: DataType, buckets: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", data_type, true)]));
        let input = Arc::new(EmptyExec::new(schema));
        let key = Arc::new(Column::new("k", 0));
        let plan = RepartitionExec::try_new(input, Partitioning::Hash(vec![key], buckets))
            .expect("repartition");
        Arc::new(plan)
    }

    #[test]
    fn test_hashable_key() {
        let split = StageSplitter::split(hashed(DataType::Utf8, 3)).expect("split");
        assert_eq!(split.stages.len(), 2);
        assert_eq!(split.stages[0].output.buckets(), 3);
    }

    #[test]
    fn test_unhashable_key() {
        let union = DataType::Union(UnionFields::empty(), UnionMode::Dense);
        let err = StageSplitter::split(hashed(union, 3)).expect_err("union keys have no hash");
        assert!(matches!(err, SplitError::Unsupported { .. }), "{err}");
    }

    #[test]
    fn test_bucket_counts_differ() {
        let two = hashed(DataType::Int64, 2);
        let three = hashed(DataType::Int64, 3);
        let err = check_copartitioned("HashJoinExec", &[two, three]).expect_err("different counts");
        assert!(err.to_string().contains("bucket counts"), "{err}");
        let same = [hashed(DataType::Int64, 4), hashed(DataType::Utf8, 4)];
        assert!(check_copartitioned("HashJoinExec", &same).is_ok());
    }
}
