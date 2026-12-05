use std::time::Duration;

use datafusion::error::DataFusionError;
use thiserror::Error;

use crate::stages::SplitError;

#[derive(Debug, Error)]
pub enum AtomicSqlError {
    #[error("DataFusion error: {0}")]
    DataFusion(DataFusionError),

    #[error("Arrow error: {0}")]
    Arrow(#[from] datafusion::arrow::error::ArrowError),

    #[error("SQL parse error: {0}")]
    Parse(String),

    #[error("Schema error: {0}")]
    Schema(String),

    #[error("Execution error: {0}")]
    Execution(String),

    #[error("Table not found: {0}")]
    TableNotFound(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("internal error: {0}")]
    Internal(String),

    #[error("query result exceeds the row limit of {limit}")]
    RowLimitExceeded { limit: usize },

    #[error("query exceeded its timeout of {0:?}")]
    Timeout(Duration),

    #[error("query exceeded its memory limit: {0}")]
    MemoryLimitExceeded(String),

    #[error("plan cannot run in stages: {0}")]
    Split(#[from] SplitError),

    /// The query reads data that exists only in driver memory, so it cannot run on workers.
    #[error("{0}")]
    DriverOnly(String),

    /// A stage holds something a worker will not or cannot run.
    #[error("unsupported in distributed SQL: {0}")]
    Unsupported(String),

    /// A stage task failed on a worker.
    #[error("stage {stage_id} task {task} failed: {message}")]
    Stage {
        stage_id: u32,
        task: usize,
        message: String,
    },

    #[error("query job {0} was cancelled")]
    Cancelled(usize),

    /// The cluster could not run the job: no worker could take a task, retries ran out, or a
    /// lost shuffle output could not be recovered.
    #[error("distributed execution failed: {0}")]
    Distributed(String),
}

impl From<DataFusionError> for AtomicSqlError {
    fn from(error: DataFusionError) -> Self {
        match error.find_root() {
            DataFusionError::ResourcesExhausted(message) => {
                Self::MemoryLimitExceeded(message.clone())
            }
            _ => Self::DataFusion(error),
        }
    }
}

pub type Result<T> = std::result::Result<T, AtomicSqlError>;
