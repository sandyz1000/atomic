use std::time::Duration;

use datafusion::error::DataFusionError;
use thiserror::Error;

use crate::object_stores::ObjectStoreError;
use crate::script_udf::{ScriptUdfError, kind_in_message};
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

    /// An object store spec was refused or its store could not be built.
    #[error(transparent)]
    ObjectStore(#[from] ObjectStoreError),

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

    /// The statement is a kind the caller's [`SQLOptions`](datafusion::execution::context::SQLOptions)
    /// refuse: DDL, DML, `COPY` or a session statement under read-only options.
    #[error("statement not allowed: {0}")]
    NotAllowed(String),

    #[error("query job {0} was cancelled")]
    Cancelled(usize),

    /// The cluster could not run the job: no worker could take a task, retries ran out, or a
    /// lost shuffle output could not be recovered.
    #[error("distributed execution failed: {0}")]
    Distributed(String),

    /// A script UDF could not be registered or failed while running. `kind` is the stable tag
    /// (`syntax`, `runtime`, `timeout`, `memory_limit`, `bad_value`, ...); the message names the
    /// UDF and the row index within its batch, never row data.
    #[error("{message}")]
    ScriptUdf {
        kind: String,
        message: String,
        /// 1-based position in the function's source, when the sandbox reported one.
        line: Option<u32>,
        column: Option<u32>,
        /// 0-based row within the batch the function was called on.
        row: Option<usize>,
    },

    /// A worker refused a plan with a script UDF because it does not run shipped code. The
    /// message starts with `code_shipping_disabled` or `code_shipping_no_token`.
    #[error("{0}")]
    CodeShippingDisabled(String),
}

/// What the plan checks of `SQLOptions::verify_plan` say when they refuse a statement.
const NOT_ALLOWED_PREFIXES: [&str; 3] = [
    "DDL not supported",
    "DML not supported",
    "Statement not supported",
];

impl From<DataFusionError> for AtomicSqlError {
    fn from(error: DataFusionError) -> Self {
        match error.find_root() {
            DataFusionError::ResourcesExhausted(message) => {
                Self::MemoryLimitExceeded(message.clone())
            }
            DataFusionError::External(source) if source.is::<ScriptUdfError>() => {
                Self::from_script_message(error.find_root().to_string())
            }
            DataFusionError::Plan(message)
                if NOT_ALLOWED_PREFIXES
                    .iter()
                    .any(|prefix| message.starts_with(prefix)) =>
            {
                Self::NotAllowed(message.clone())
            }
            _ => Self::DataFusion(error),
        }
    }
}

impl From<ScriptUdfError> for AtomicSqlError {
    fn from(error: ScriptUdfError) -> Self {
        let message = error.to_string();
        if let ScriptUdfError::CodeShipping(_) = error {
            return Self::CodeShippingDisabled(message);
        }
        let (line, column, row) = error.location();
        Self::ScriptUdf {
            kind: error.kind().to_string(),
            message,
            line,
            column,
            row,
        }
    }
}

impl AtomicSqlError {
    /// Classify the text of a script UDF failure by the marker it carries, wherever it was
    /// produced: in this process, or on a worker that reported it as a message.
    pub(crate) fn from_script_message(message: String) -> Self {
        let kind = kind_in_message(&message).unwrap_or("unknown").to_string();
        if kind.starts_with("code_shipping_") {
            return Self::CodeShippingDisabled(message);
        }
        Self::script_without_location(&kind, message)
    }

    fn script_without_location(kind: &str, message: String) -> Self {
        Self::ScriptUdf {
            kind: kind.to_string(),
            message,
            line: None,
            column: None,
            row: None,
        }
    }

    /// The stable tag of a script UDF failure: the sandbox kind (`syntax`, `runtime`, `timeout`,
    /// `bad_value`, ...) or `code_shipping_disabled`. `None` for every other error.
    pub fn script_kind(&self) -> Option<&str> {
        match self {
            Self::ScriptUdf { kind, .. } => Some(kind),
            Self::CodeShippingDisabled(message) => {
                kind_in_message(message).or(Some("code_shipping_disabled"))
            }
            _ => None,
        }
    }

    /// Line, column and row of a script UDF failure, where known.
    pub fn script_location(&self) -> (Option<u32>, Option<u32>, Option<usize>) {
        match self {
            Self::ScriptUdf {
                line, column, row, ..
            } => (*line, *column, *row),
            _ => (None, None, None),
        }
    }
}

/// The category of an [`AtomicSqlError`], stable across language bindings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlErrorKind {
    MemoryLimit,
    RowLimit,
    Timeout,
    DriverOnly,
    Unsupported,
    NotAllowed,
    Cancelled,
    Stage,
    Distributed,
    ScriptUdf,
    CodeShippingDisabled,
    Sql,
    Other,
}

impl SqlErrorKind {
    /// The snake_case name bindings expose, for example `memory_limit`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MemoryLimit => "memory_limit",
            Self::RowLimit => "row_limit",
            Self::Timeout => "timeout",
            Self::DriverOnly => "driver_only",
            Self::Unsupported => "unsupported",
            Self::NotAllowed => "not_allowed",
            Self::Cancelled => "cancelled",
            Self::Stage => "stage",
            Self::Distributed => "distributed",
            Self::ScriptUdf => "script_udf",
            Self::CodeShippingDisabled => "code_shipping_disabled",
            Self::Sql => "sql",
            Self::Other => "other",
        }
    }
}

impl AtomicSqlError {
    /// The category of this error. A plan that cannot be split counts as `Unsupported`.
    pub fn kind(&self) -> SqlErrorKind {
        match self {
            Self::MemoryLimitExceeded(_) => SqlErrorKind::MemoryLimit,
            Self::RowLimitExceeded { .. } => SqlErrorKind::RowLimit,
            Self::Timeout(_) => SqlErrorKind::Timeout,
            Self::DriverOnly(_) => SqlErrorKind::DriverOnly,
            Self::Unsupported(_) | Self::Split(_) => SqlErrorKind::Unsupported,
            Self::ObjectStore(
                ObjectStoreError::UnknownScheme { .. } | ObjectStoreError::LocalNotAllowed,
            ) => SqlErrorKind::Unsupported,
            Self::ObjectStore(_) => SqlErrorKind::Other,
            Self::NotAllowed(_) => SqlErrorKind::NotAllowed,
            Self::Cancelled(_) => SqlErrorKind::Cancelled,
            Self::Stage { .. } => SqlErrorKind::Stage,
            Self::Distributed(_) => SqlErrorKind::Distributed,
            Self::ScriptUdf { .. } => SqlErrorKind::ScriptUdf,
            Self::CodeShippingDisabled(_) => SqlErrorKind::CodeShippingDisabled,
            Self::DataFusion(_) | Self::Parse(_) | Self::Schema(_) | Self::TableNotFound(_) => {
                SqlErrorKind::Sql
            }
            Self::Arrow(_) | Self::Execution(_) | Self::Io(_) | Self::Internal(_) => {
                SqlErrorKind::Other
            }
        }
    }
}

pub type Result<T> = std::result::Result<T, AtomicSqlError>;
