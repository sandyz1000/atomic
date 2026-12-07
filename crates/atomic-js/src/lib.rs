#![deny(clippy::all)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod context;
mod distributed_vars;
mod graph;
mod rdd;
mod sandbox;
mod sql;
mod sql_distributed;
mod sql_script_udf;
mod streaming;
mod structured;

pub use context::JsContext;
pub use distributed_vars::{Accumulator, BroadcastVar};
pub use graph::JsGraph;
pub use rdd::JsRdd;
pub use sandbox::{SandboxTask, sandbox_dry_run, sandbox_transform, sandbox_validate};
pub use sql::{JsDataFrame, JsSqlContext};
pub use sql_distributed::{
    DistributedSqlTask, SqlDistributedOptions, SqlDistributedResult, SqlStageStats,
};
pub use sql_script_udf::{
    DryRunScriptUdfTask, RegisterScriptUdfTask, ScriptUdfDeclaration, ScriptUdfInfo,
};
pub use streaming::{JsBatchQueue, JsDStream, JsStreamingContext};
pub use structured::{
    AggSpec, JsAgg, JsSessionBuilder, JsSink, JsStreamWriter, JsStreamingDataFrame,
    JsStreamingQuery, JsStructuredContext, JsWindowedBuilder,
};

/// Registers the framework-native agent runner once when the native module loads,
#[napi_derive::module_init]
fn init() {}
