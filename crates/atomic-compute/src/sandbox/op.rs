use std::str::FromStr;
use std::time::Duration;

use super::SandboxError;

/// Language of agent-written code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Language {
    JavaScript,
    Python,
}

impl Language {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::JavaScript => "js",
            Self::Python => "python",
        }
    }
}

impl FromStr for Language {
    type Err = SandboxError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "js" | "javascript" => Ok(Self::JavaScript),
            "py" | "python" => Ok(Self::Python),
            other => Err(SandboxError::InvalidInput(format!(
                "unknown language `{other}`; expected `js` or `python`"
            ))),
        }
    }
}

/// The shape of function the agent's source defines. The harness validates each call's
/// return value against it and never coerces.
///
/// | op | function | must return | output rows |
/// | --- | --- | --- | --- |
/// | `map` | `row -> value` | any JSON value | one per input row |
/// | `filter` | `row -> bool` | boolean | the rows for which it returned `true` |
/// | `flat_map` | `row -> list` | array | all returned elements, concatenated |
/// | `key_by` | `row -> key` | string, finite number, boolean or null | `[key, row]` pairs |
/// | `reduce` | `(acc, row) -> value` | any JSON value | a single row (none for empty input) |
/// | `apply` | `(...args) -> value` | any JSON value | one per input row |
///
/// `apply` is the batch entry point behind script UDFs: every input row is a JSON array and the
/// function receives its elements as positional arguments. It is not accepted from user input
/// (`FromStr` does not parse it), so agent-facing tools expose only the five ops above.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SandboxOp {
    Map,
    Filter,
    FlatMap,
    Reduce,
    KeyBy,
    Apply,
}

impl SandboxOp {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Map => "map",
            Self::Filter => "filter",
            Self::FlatMap => "flat_map",
            Self::Reduce => "reduce",
            Self::KeyBy => "key_by",
            Self::Apply => "apply",
        }
    }
}

impl FromStr for SandboxOp {
    type Err = SandboxError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "map" => Ok(Self::Map),
            "filter" => Ok(Self::Filter),
            "flat_map" | "flatMap" => Ok(Self::FlatMap),
            "reduce" => Ok(Self::Reduce),
            "key_by" | "keyBy" => Ok(Self::KeyBy),
            other => Err(SandboxError::InvalidInput(format!(
                "unknown op `{other}`; expected map, filter, flat_map, reduce or key_by"
            ))),
        }
    }
}

/// Result of a successful sandbox run. Row data is only ever in `rows_json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxOutput {
    /// JSON array of output rows.
    pub rows_json: String,
    pub rows_in: usize,
    pub rows_out: usize,
    pub duration: Duration,
}
