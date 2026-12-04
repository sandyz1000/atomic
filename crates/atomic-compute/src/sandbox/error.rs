use serde::Serialize;
use thiserror::Error;

/// Result alias for sandboxed code execution.
pub type SandboxResult<T> = Result<T, SandboxError>;

/// Where in the agent's source a failure happened. Lines and columns are 1-based and refer to
/// the source text exactly as submitted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SourceLocation {
    pub line: Option<u32>,
    pub column: Option<u32>,
    /// Zero-based index of the input row that was being processed when the function failed.
    pub row_index: Option<usize>,
}

impl SourceLocation {
    pub fn row(row_index: usize) -> Self {
        Self {
            row_index: Some(row_index),
            ..Self::default()
        }
    }
}

/// A failure of sandboxed code. Every variant is a typed outcome: nothing is coerced into a
/// result, and nothing panics the host.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum SandboxError {
    #[error("source is {len} bytes, over the {max}-byte limit")]
    SourceTooLarge { len: usize, max: usize },

    #[error("syntax error: {message}")]
    Syntax { message: String, at: SourceLocation },

    /// Rejected before running by the Python import allowlist (a readable speed bump, not the
    /// security boundary).
    #[error("source rejected: {message}")]
    Rejected { message: String, at: SourceLocation },

    #[error("{message}")]
    Runtime { message: String, at: SourceLocation },

    #[error("`{op}` function returned {got}, expected {expected}")]
    WrongReturnType {
        op: String,
        expected: String,
        got: String,
        at: SourceLocation,
    },

    #[error("return value is not JSON-serializable: {message}")]
    NotSerializable { message: String, at: SourceLocation },

    #[error("unsupported key type: {message}")]
    UnsupportedKey { message: String, at: SourceLocation },

    #[error("timed out after {limit_ms} ms")]
    Timeout { limit_ms: u64 },

    #[error("exceeded the {limit_bytes}-byte memory limit")]
    MemoryLimit { limit_bytes: usize },

    #[error("output is over the {limit_bytes}-byte limit")]
    OutputTooLarge { limit_bytes: usize },

    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("{language} execution is unavailable: {reason}")]
    Unavailable { language: String, reason: String },

    #[error("sandbox process failed: {0}")]
    Crashed(String),

    #[error("sandbox internal error: {0}")]
    Internal(String),
}

impl SandboxError {
    /// Stable machine-readable tag for the variant.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::SourceTooLarge { .. } => "source_too_large",
            Self::Syntax { .. } => "syntax",
            Self::Rejected { .. } => "rejected",
            Self::Runtime { .. } => "runtime",
            Self::WrongReturnType { .. } => "wrong_return_type",
            Self::NotSerializable { .. } => "not_serializable",
            Self::UnsupportedKey { .. } => "unsupported_key",
            Self::Timeout { .. } => "timeout",
            Self::MemoryLimit { .. } => "memory_limit",
            Self::OutputTooLarge { .. } => "output_too_large",
            Self::InvalidInput(_) => "invalid_input",
            Self::Unavailable { .. } => "unavailable",
            Self::Crashed(_) => "crashed",
            Self::Internal(_) => "internal",
        }
    }

    pub fn location(&self) -> Option<&SourceLocation> {
        match self {
            Self::Syntax { at, .. }
            | Self::Rejected { at, .. }
            | Self::Runtime { at, .. }
            | Self::WrongReturnType { at, .. }
            | Self::NotSerializable { at, .. }
            | Self::UnsupportedKey { at, .. } => Some(at),
            _ => None,
        }
    }

    /// Structured form for tools: `{kind, message, line, column, rowIndex}`.
    pub fn to_report(&self) -> ErrorReport {
        let at = self.location().cloned().unwrap_or_default();
        ErrorReport {
            kind: self.kind(),
            message: self.to_string(),
            line: at.line,
            column: at.column,
            row_index: at.row_index,
        }
    }
}

/// Serializable error report returned to callers and bindings.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorReport {
    pub kind: &'static str,
    pub message: String,
    pub line: Option<u32>,
    pub column: Option<u32>,
    pub row_index: Option<usize>,
}
