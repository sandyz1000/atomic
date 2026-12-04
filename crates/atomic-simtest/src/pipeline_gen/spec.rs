//! The serialisable description of one differential test case.
//!
//! A [`Case`] is plain data so it can travel to a driver process as one JSON line, print as
//! ordinary `Debug` output when proptest reports a failure, and shrink field by field.

use serde::{Deserialize, Serialize};

use crate::oracle::{Combine, Dataset, Op};

/// Where a pipeline starts: literal rows spread over `partitions` partitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub data: Dataset,
    /// May be one, or exceed the number of rows (the surplus partitions are empty).
    pub partitions: usize,
}

/// The action that ends a pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Collect,
    Count,
    /// Any `n` rows; the first `n` when the order is exact.
    Take(usize),
    /// `Ints` only.
    Reduce(Combine),
    /// `Ints` only; the zero is the combine's identity.
    Fold(Combine),
    Max,
    Min,
    /// The `k` largest rows, descending.
    Top(usize),
    /// `Ints` only; `(value, count)` rows.
    CountByValue,
}

/// A source, the ops applied to it, and the action that reads the result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Case {
    pub source: Source,
    pub ops: Vec<Op>,
    pub action: Action,
}

/// What an action returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Rows(Dataset),
    Count(u64),
    Scalar(Option<i64>),
}

/// A run that did not produce an [`Outcome`]: an error or a panic in the engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineFailure(pub String);

/// Prefix of every reply line, so stray output on the driver's stdout cannot be mistaken
/// for an answer.
pub const REPLY_PREFIX: &str = "@@atomic-reply ";

/// One reply on the driver protocol: a line of JSON per case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Done(Outcome),
    Failed(EngineFailure),
}
