//! Distributed query stages.
//!
//! A DataFusion physical plan is cut into [`Stage`]s at the operators that move rows between
//! partitions. Each stage runs one task per output partition, and tasks exchange rows as Arrow
//! IPC buckets. This module owns the plan machinery only: splitting, the two exchange nodes, the
//! wire codec, and an in-process runner. Scheduling and the shuffle store live elsewhere.
//!
//! ```text
//! StageSplitter::split(plan)      -> StagedQuery { stages, final_stage }
//! AtomicPhysicalCodec::encode_plan -> Vec<u8>   (datafusion-proto protobuf, opaque)
//! StageReaderExec  --StageInput--> buckets written by upstream StageWriterExec tasks
//! ```
//!
//! The splitter follows the static planner of Apache DataFusion Ballista (Apache-2.0).
//!
//! Sessions that produce plans for this module, and sessions that execute stage tasks, must
//! apply [`configure_session`].

mod codec;
mod input;
mod reader;
mod runner;
mod splitter;
mod stable_hash;
mod table_scan;
mod writer;

use std::sync::Arc;

use datafusion::error::DataFusionError;
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;

pub use codec::AtomicPhysicalCodec;
pub use input::{
    BatchStream, InMemoryStageInput, StageInput, StageInputHandle, decode_ipc_blob,
    install_stage_input,
};
pub use reader::StageReaderExec;
pub use runner::{LocalStageRunner, StageRunError};
pub use splitter::{SplitError, Stage, StageSplitter, StagedQuery};
pub use stable_hash::{
    StableHashError, bucket_for, stable_hash_arrays, supports as supports_stable_hash,
};
pub use table_scan::{
    TableRef, TableScanExec, TableSource, TableSourceHandle, TableSourceKind, install_table_source,
};
pub use writer::{IpcCompression, OutputPartitioning, StageWriterExec, blob_rows, blob_schema};

/// Marks a session config as planning for stages. A table provider that can scan either on the
/// driver or on workers reads it to choose a scan that serializes.
#[derive(Debug, Clone, Copy)]
pub struct StagedPlanning;

/// True when `config` was adjusted by [`configure_session`].
pub fn is_staged_planning(config: &SessionConfig) -> bool {
    config.get_extension::<StagedPlanning>().is_some()
}

/// Adjust `config` for staged execution.
///
/// Three DataFusion features share state between the partitions of one node, which breaks once
/// each partition runs as its own task:
///
/// - dynamic filter pushdown makes hash join partitions wait for each other's build bounds;
/// - file stream work stealing lets one partition's scan consume another partition's files.
pub fn configure_session(mut config: SessionConfig) -> SessionConfig {
    let options = config.options_mut();
    options.optimizer.enable_dynamic_filter_pushdown = false;
    options.optimizer.enable_join_dynamic_filter_pushdown = false;
    options.optimizer.enable_topk_dynamic_filter_pushdown = false;
    options.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
    options.execution.enable_file_stream_work_stealing = false;
    config.with_extension(Arc::new(StagedPlanning))
}

/// Plan `sql` on `session` under [`configure_session`] and return the physical plan to split.
pub async fn plan_for_stages(
    session: &SessionContext,
    sql: &str,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    plan_for_stages_with(session, sql, SQLOptions::new()).await
}

/// [`plan_for_stages`] accepting only the statements `options` allows.
pub async fn plan_for_stages_with(
    session: &SessionContext,
    sql: &str,
    options: SQLOptions,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let (mut state, plan) = session.sql_with_options(sql, options).await?.into_parts();
    *state.config_mut() = configure_session(state.config().clone());
    state.create_physical_plan(&plan).await
}

/// [`plan_for_stages`] for a `DataFrame` that already holds its logical plan.
pub async fn plan_for_dataframe(
    df: datafusion::dataframe::DataFrame,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let (mut state, plan) = df.into_parts();
    *state.config_mut() = configure_session(state.config().clone());
    state.create_physical_plan(&plan).await
}
