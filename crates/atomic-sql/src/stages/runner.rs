//! In-process execution of a [`StagedQuery`].

use std::sync::Arc;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::execution::context::SessionContext;
use futures::TryStreamExt;

use super::codec::AtomicPhysicalCodec;
use super::configure_session;
use super::input::{InMemoryStageInput, install_stage_input};
use super::splitter::{Stage, StagedQuery};
use super::writer::{OutputPartitioning, blob_rows};

/// Failure while running a staged query.
#[derive(Debug, thiserror::Error)]
pub enum StageRunError {
    #[error("stage {stage} task {task}: {source}")]
    Task {
        stage: u32,
        task: usize,
        source: DataFusionError,
    },

    #[error("stage {stage}: {source}")]
    Stage { stage: u32, source: DataFusionError },
}

/// Runs a [`StagedQuery`] in this process, stage by stage in dependency order.
///
/// It exists to prove the distributed path without a cluster: every stage plan is encoded with
/// [`AtomicPhysicalCodec`], and every task decodes its own copy before executing one partition,
/// exactly as a worker would. Stage output moves between stages as Arrow IPC bytes held in an
/// [`InMemoryStageInput`]. Tasks run one after another, so a plan that needs its sibling
/// partitions to run concurrently deadlocks here instead of only on a cluster.
pub struct LocalStageRunner {
    state: SessionState,
    codec: AtomicPhysicalCodec,
}

impl LocalStageRunner {
    /// Use `session`'s runtime environment (memory pool, disk manager) and function registry.
    pub fn new(session: &SessionContext) -> Self {
        // Edit the config in place. `SessionStateBuilder::build` would re-register the default
        // catalog and drop the session's tables.
        let mut state = session.state();
        *state.config_mut() = configure_session(state.config().clone());
        Self {
            state,
            codec: AtomicPhysicalCodec::default(),
        }
    }

    /// Execute `query` and return the final stage's batches in task order.
    pub async fn run(&self, query: &StagedQuery) -> Result<Vec<RecordBatch>, StageRunError> {
        Ok(self
            .run_partitions(query)
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    /// Execute `query` and return the final stage's batches grouped by task, so a caller that
    /// keeps the result as a table keeps its partitioning.
    pub async fn run_partitions(
        &self,
        query: &StagedQuery,
    ) -> Result<Vec<Vec<RecordBatch>>, StageRunError> {
        let input = Arc::new(InMemoryStageInput::new());
        let mut state = self.state.clone();
        *state.config_mut() = install_stage_input(state.config().clone(), input.clone());

        let mut result = Vec::new();
        for stage in &query.stages {
            let batches = self.run_stage(stage, &state, &input).await?;
            if stage.id == query.final_stage {
                result = batches;
            }
        }
        Ok(result)
    }

    async fn run_stage(
        &self,
        stage: &Stage,
        state: &SessionState,
        input: &InMemoryStageInput,
    ) -> Result<Vec<Vec<RecordBatch>>, StageRunError> {
        let stage_error = |source| StageRunError::Stage {
            stage: stage.id,
            source,
        };
        let bytes = self
            .codec
            .encode_plan(Arc::clone(&stage.plan))
            .map_err(stage_error)?;
        let context = state.task_ctx();
        let mut output = Vec::new();
        for task in 0..stage.task_count {
            let task_error = |source| StageRunError::Task {
                stage: stage.id,
                task,
                source,
            };
            let plan = self
                .codec
                .decode_plan(&bytes, &context)
                .map_err(task_error)?;
            let batches: Vec<RecordBatch> = plan
                .execute(task, Arc::clone(&context))
                .map_err(task_error)?
                .try_collect()
                .await
                .map_err(task_error)?;
            if matches!(stage.output, OutputPartitioning::Result) {
                output.push(batches);
                continue;
            }
            for batch in &batches {
                for (bucket, blob) in blob_rows(batch).map_err(task_error)? {
                    input.put(stage.id, task as u32, bucket, blob.to_vec());
                }
            }
        }
        Ok(output)
    }
}
