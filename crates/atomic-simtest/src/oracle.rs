//! A sequential reference evaluator.
//!
//! The [`Oracle`] runs a [`Pipeline`] with plain iterators on one thread. A distributed
//! run is correct when it matches the oracle's answer (invariant I1). The pipeline
//! description is a plain enum so generators can build it from a seed and so a
//! failing case prints as ordinary `Debug` output.
//!
//! All arithmetic wraps, so a generated pipeline never panics on overflow.
//!
//! Besides the data, the oracle tracks what the engine promises about row order (see
//! [`Order`]): a result is only compared row by row when its order is defined.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// Data flowing through a pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Dataset {
    Ints(Vec<i64>),
    Pairs(Vec<(i64, i64)>),
}

/// The element type of a [`Dataset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Ints,
    Pairs,
}

/// What the engine guarantees about the order of the rows it returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    /// Input order is preserved: only narrow, order-preserving ops have run.
    Exact,
    /// Ascending, ties included (`Ints` after a sort).
    Sorted,
    /// Pairs ascending by key; rows with equal keys may come back in any order.
    ByKey,
    /// No order promised: compare as multisets.
    Unordered,
}

impl Dataset {
    pub fn kind(&self) -> Kind {
        match self {
            Self::Ints(_) => Kind::Ints,
            Self::Pairs(_) => Kind::Pairs,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Ints(xs) => xs.len(),
            Self::Pairs(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn type_name(&self) -> &'static str {
        match self.kind() {
            Kind::Ints => "ints",
            Kind::Pairs => "pairs",
        }
    }

    /// The same rows in ascending order, for multiset comparison.
    pub fn sorted(&self) -> Self {
        match self {
            Self::Ints(xs) => {
                let mut xs = xs.clone();
                xs.sort_unstable();
                Self::Ints(xs)
            }
            Self::Pairs(rows) => {
                let mut rows = rows.clone();
                rows.sort_unstable();
                Self::Pairs(rows)
            }
        }
    }

    /// The first `n` rows.
    pub fn prefix(&self, n: usize) -> Self {
        match self {
            Self::Ints(xs) => Self::Ints(xs.iter().take(n).copied().collect()),
            Self::Pairs(rows) => Self::Pairs(rows.iter().take(n).copied().collect()),
        }
    }
}

/// An `i64 -> i64` function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntFn {
    Add(i64),
    Mul(i64),
    Negate,
}

impl IntFn {
    fn apply(self, x: i64) -> i64 {
        match self {
            Self::Add(n) => x.wrapping_add(n),
            Self::Mul(n) => x.wrapping_mul(n),
            Self::Negate => x.wrapping_neg(),
        }
    }
}

/// An `i64 -> bool` predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntPredicate {
    Even,
    Odd,
    GreaterThan(i64),
    LessThan(i64),
}

impl IntPredicate {
    fn test(self, x: i64) -> bool {
        match self {
            Self::Even => x % 2 == 0,
            Self::Odd => x % 2 != 0,
            Self::GreaterThan(n) => x > n,
            Self::LessThan(n) => x < n,
        }
    }
}

/// An `i64 -> Vec<i64>` expansion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expand {
    /// `x` repeated this many times; zero drops the element.
    Repeat(usize),
    /// `[x, x + 1]`.
    WithSuccessor,
}

impl Expand {
    fn apply(self, x: i64) -> Vec<i64> {
        match self {
            Self::Repeat(n) => vec![x; n],
            Self::WithSuccessor => vec![x, x.wrapping_add(1)],
        }
    }
}

/// How `ReduceByKey` merges two values for one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Combine {
    Sum,
    Min,
    Max,
}

impl Combine {
    pub fn merge(self, a: i64, b: i64) -> i64 {
        match self {
            Self::Sum => a.wrapping_add(b),
            Self::Min => a.min(b),
            Self::Max => a.max(b),
        }
    }

    /// The value that leaves any other value unchanged under [`merge`](Self::merge).
    pub fn identity(self) -> i64 {
        match self {
            Self::Sum => 0,
            Self::Min => i64::MAX,
            Self::Max => i64::MIN,
        }
    }
}

/// What `GroupFold` computes over the values grouped under one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupFold {
    Sum,
    Count,
}

/// Which side of a join keeps unmatched rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

/// Folds the two sides of a join row into one value; a missing side counts as `-1`.
pub fn join_value(left: Option<i64>, right: Option<i64>) -> i64 {
    left.unwrap_or(-1)
        .wrapping_mul(31)
        .wrapping_add(right.unwrap_or(-1))
}

/// One pipeline stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// `Ints -> Ints`.
    Map(IntFn),
    /// `Ints -> Ints`.
    Filter(IntPredicate),
    /// `Ints -> Ints`.
    FlatMap(Expand),
    /// `Ints -> Pairs`, producing `(key_fn(x), x)`.
    KeyBy(IntFn),
    /// `Pairs -> Pairs`, applying the function to each value.
    MapValues(IntFn),
    /// `Pairs -> Pairs`, one row per key, ordered by key.
    ReduceByKey(Combine),
    /// `Ints` ascending, or `Pairs` lexicographically ascending.
    Sort,
    /// Drops duplicate rows.
    Distinct,
    /// Appends the literal rows, which must have the same kind.
    UnionLiteral(Dataset),
    /// Appends a copy of the data with the function applied (to each value, for pairs).
    UnionSelf(IntFn),
    /// `Ints -> Pairs`, producing `(x, f(x))` by zipping the data with a mapped copy.
    ZipSelf(IntFn),
    /// `Ints -> Pairs`, every element paired with each literal.
    CartesianLiteral(Vec<i64>),
    /// Changes the partition count; the rows are unchanged.
    Coalesce(usize),
    /// Groups each partition into one list, then flattens the lists again.
    GlomFlatten,
    /// Keeps every row (sampling fraction 1).
    SampleAll,
    /// Keeps no row (sampling fraction 0).
    SampleNone,
    /// Splits the data into two random parts, then unions them: the same rows.
    RandomSplitRejoin { seed: u64 },
    /// `Ints -> Pairs`, producing `(x, position)`; needs an exact input order.
    ZipWithIndex,
    /// Sorts the rows inside each partition.
    SortWithinPartitions,
    /// `Pairs -> Pairs`, one row per key folding the grouped values.
    GroupFold(GroupFold),
    /// `Pairs -> Pairs`, joining with the literal rows and folding each result row with
    /// [`join_value`].
    Join {
        kind: JoinKind,
        other: Vec<(i64, i64)>,
    },
    /// `Pairs -> Pairs`, dropping rows whose key is in the list.
    SubtractByKeyLiteral(Vec<i64>),
    /// `Pairs -> Pairs`, the same rows after a shuffle that repartitions them by key.
    PartitionBy,
    /// `Ints -> Ints`, dropping the elements that appear in the literal list.
    Subtract(Vec<i64>),
    /// `Ints -> Ints`, keeping only the elements that appear in the literal list.
    Intersect(Vec<i64>),
    /// `Pairs -> Ints`, the keys.
    Keys,
    /// `Pairs -> Ints`, the values.
    Values,
    /// `Pairs -> Ints`, key plus value.
    PairSum,
}

impl Op {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Map(_) => "map",
            Self::Filter(_) => "filter",
            Self::FlatMap(_) => "flat_map",
            Self::KeyBy(_) => "key_by",
            Self::MapValues(_) => "map_values",
            Self::ReduceByKey(_) => "reduce_by_key",
            Self::Sort => "sort",
            Self::Distinct => "distinct",
            Self::UnionLiteral(_) => "union_literal",
            Self::UnionSelf(_) => "union_self",
            Self::ZipSelf(_) => "zip_self",
            Self::CartesianLiteral(_) => "cartesian_literal",
            Self::Coalesce(_) => "coalesce",
            Self::GlomFlatten => "glom_flatten",
            Self::SampleAll => "sample_all",
            Self::SampleNone => "sample_none",
            Self::RandomSplitRejoin { .. } => "random_split_rejoin",
            Self::ZipWithIndex => "zip_with_index",
            Self::SortWithinPartitions => "sort_within_partitions",
            Self::GroupFold(_) => "group_fold",
            Self::Join { .. } => "join",
            Self::SubtractByKeyLiteral(_) => "subtract_by_key_literal",
            Self::PartitionBy => "partition_by",
            Self::Subtract(_) => "subtract",
            Self::Intersect(_) => "intersect",
            Self::Keys => "keys",
            Self::Values => "values",
            Self::PairSum => "pair_sum",
        }
    }

    /// The kind and order after this op, or `None` when the op cannot run on data of the
    /// given kind and order (wrong element type, or an op whose result depends on an
    /// order the engine does not promise).
    pub fn output(&self, kind: Kind, order: Order) -> Option<(Kind, Order)> {
        use Kind::{Ints, Pairs};
        // Order after an op that keeps input order only while it is exact.
        let keep_exact = match order {
            Order::Exact => Order::Exact,
            _ => Order::Unordered,
        };
        match (self, kind) {
            (Self::Map(_) | Self::FlatMap(_), Ints) => Some((Ints, keep_exact)),
            (Self::Filter(_), Ints) => Some((Ints, order)),
            (Self::SampleAll | Self::SampleNone | Self::GlomFlatten, k) => Some((k, order)),
            (Self::KeyBy(_) | Self::ZipSelf(_), Ints) => Some((Pairs, keep_exact)),
            (Self::MapValues(_), Pairs) => {
                let order = if order == Order::ByKey {
                    Order::ByKey
                } else {
                    keep_exact
                };
                Some((Pairs, order))
            }
            (Self::ReduceByKey(_) | Self::GroupFold(_) | Self::Join { .. }, Pairs) => {
                Some((Pairs, Order::Unordered))
            }
            (Self::Sort, Ints) => Some((Ints, Order::Sorted)),
            (Self::Sort, Pairs) => Some((Pairs, Order::ByKey)),
            (
                Self::Distinct
                | Self::SortWithinPartitions
                | Self::Coalesce(_)
                | Self::RandomSplitRejoin { .. },
                k,
            ) => Some((k, Order::Unordered)),
            (Self::UnionLiteral(data), k) if data.kind() == k => Some((k, keep_exact)),
            (Self::UnionSelf(_), k) => Some((k, keep_exact)),
            (Self::CartesianLiteral(_), Ints) => Some((Pairs, Order::Unordered)),
            (Self::ZipWithIndex, Ints) if order == Order::Exact => Some((Pairs, Order::Exact)),
            // A shuffle reads the rows back in no promised order.
            (Self::SubtractByKeyLiteral(_) | Self::PartitionBy, Pairs) => {
                Some((Pairs, Order::Unordered))
            }
            (Self::Subtract(_) | Self::Intersect(_), Ints) => Some((Ints, Order::Unordered)),
            (Self::Keys, Pairs) => {
                let order = if order == Order::ByKey {
                    Order::Sorted
                } else {
                    keep_exact
                };
                Some((Ints, order))
            }
            (Self::Values | Self::PairSum, Pairs) => Some((Ints, keep_exact)),
            _ => None,
        }
    }
}

/// An input dataset and the operations applied to it, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pipeline {
    pub input: Dataset,
    pub ops: Vec<Op>,
}

/// An op was applied to the wrong kind of data.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OracleError {
    #[error("op {index} ({op}) needs {expected} but the pipeline holds {found}")]
    TypeMismatch {
        index: usize,
        op: &'static str,
        expected: &'static str,
        found: &'static str,
    },
    #[error("op {index} ({op}) depends on a row order the pipeline does not guarantee")]
    OrderDependent { index: usize, op: &'static str },
    #[error("action {action} needs ints but the pipeline holds pairs")]
    ActionMismatch { action: &'static str },
}

/// Evaluates [`Pipeline`]s sequentially.
///
/// Wide ops have a canonical order so results compare with `==`: `ReduceByKey` returns
/// rows ordered by key and `Sort` orders everything. Narrow ops keep input order. When
/// comparing a distributed run whose partitions return in arbitrary order, sort both
/// sides first unless [`Order`] says the order is defined; [`Oracle::evaluate_ordered`]
/// reports it.
///
/// ```
/// use atomic_simtest::{Dataset, IntFn, IntPredicate, Op, Oracle, Pipeline};
///
/// let pipeline = Pipeline {
///     input: Dataset::Ints(vec![1, 2, 3, 4]),
///     ops: vec![Op::Map(IntFn::Mul(10)), Op::Filter(IntPredicate::GreaterThan(15))],
/// };
/// let result = Oracle.evaluate(&pipeline).expect("well-typed");
/// assert_eq!(result, Dataset::Ints(vec![20, 30, 40]));
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct Oracle;

impl Oracle {
    /// Runs every op in order and returns the final dataset.
    ///
    /// # Errors
    ///
    /// Returns [`OracleError::TypeMismatch`] when an op receives the wrong kind of data.
    pub fn evaluate(&self, pipeline: &Pipeline) -> Result<Dataset, OracleError> {
        pipeline
            .ops
            .iter()
            .enumerate()
            .try_fold(pipeline.input.clone(), |data, (index, op)| {
                apply(index, op, data)
            })
    }

    /// Like [`evaluate`](Self::evaluate), also returning the order the engine promises
    /// for the result. The input is taken to be in [`Order::Exact`] order.
    ///
    /// # Errors
    ///
    /// Returns [`OracleError::TypeMismatch`] for a wrongly typed op and
    /// [`OracleError::OrderDependent`] for an op that needs an order that is already lost.
    pub fn evaluate_ordered(&self, pipeline: &Pipeline) -> Result<(Dataset, Order), OracleError> {
        let mut data = pipeline.input.clone();
        let mut order = Order::Exact;
        for (index, op) in pipeline.ops.iter().enumerate() {
            let kind = data.kind();
            data = apply(index, op, data)?;
            order = op.output(kind, order).map(|(_, order)| order).ok_or(
                OracleError::OrderDependent {
                    index,
                    op: op.name(),
                },
            )?;
        }
        Ok((data, order))
    }
}

fn apply(index: usize, op: &Op, data: Dataset) -> Result<Dataset, OracleError> {
    let mismatch = |expected: &'static str, found: &Dataset| OracleError::TypeMismatch {
        index,
        op: op.name(),
        expected,
        found: found.type_name(),
    };
    match (op, data) {
        (Op::Map(f), Dataset::Ints(xs)) => {
            Ok(Dataset::Ints(xs.into_iter().map(|x| f.apply(x)).collect()))
        }
        (Op::Filter(p), Dataset::Ints(xs)) => Ok(Dataset::Ints(
            xs.into_iter().filter(|x| p.test(*x)).collect(),
        )),
        (Op::FlatMap(e), Dataset::Ints(xs)) => Ok(Dataset::Ints(
            xs.into_iter().flat_map(|x| e.apply(x)).collect(),
        )),
        (Op::KeyBy(f), Dataset::Ints(xs)) => Ok(Dataset::Pairs(
            xs.into_iter().map(|x| (f.apply(x), x)).collect(),
        )),
        (Op::MapValues(f), Dataset::Pairs(rows)) => Ok(Dataset::Pairs(
            rows.into_iter().map(|(k, v)| (k, f.apply(v))).collect(),
        )),
        (Op::ReduceByKey(c), Dataset::Pairs(rows)) => {
            let mut merged: BTreeMap<i64, i64> = BTreeMap::new();
            for (k, v) in rows {
                merged
                    .entry(k)
                    .and_modify(|acc| *acc = c.merge(*acc, v))
                    .or_insert(v);
            }
            Ok(Dataset::Pairs(merged.into_iter().collect()))
        }
        (Op::Sort, Dataset::Ints(mut xs)) => {
            xs.sort_unstable();
            Ok(Dataset::Ints(xs))
        }
        (Op::Sort, Dataset::Pairs(mut rows)) => {
            rows.sort_unstable();
            Ok(Dataset::Pairs(rows))
        }
        (Op::Distinct, Dataset::Ints(xs)) => Ok(Dataset::Ints(
            xs.into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        )),
        (Op::Distinct, Dataset::Pairs(rows)) => Ok(Dataset::Pairs(
            rows.into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        )),
        (Op::UnionLiteral(Dataset::Ints(extra)), Dataset::Ints(mut xs)) => {
            xs.extend(extra);
            Ok(Dataset::Ints(xs))
        }
        (Op::UnionLiteral(Dataset::Pairs(extra)), Dataset::Pairs(mut rows)) => {
            rows.extend(extra);
            Ok(Dataset::Pairs(rows))
        }
        (Op::UnionLiteral(extra), found) => Err(mismatch(extra.type_name(), &found)),
        (Op::UnionSelf(f), Dataset::Ints(xs)) => {
            let mapped: Vec<i64> = xs.iter().map(|x| f.apply(*x)).collect();
            Ok(Dataset::Ints(xs.into_iter().chain(mapped).collect()))
        }
        (Op::UnionSelf(f), Dataset::Pairs(rows)) => {
            let mapped: Vec<(i64, i64)> = rows.iter().map(|(k, v)| (*k, f.apply(*v))).collect();
            Ok(Dataset::Pairs(rows.into_iter().chain(mapped).collect()))
        }
        (Op::ZipSelf(f), Dataset::Ints(xs)) => Ok(Dataset::Pairs(
            xs.into_iter().map(|x| (x, f.apply(x))).collect(),
        )),
        (Op::CartesianLiteral(extra), Dataset::Ints(xs)) => Ok(Dataset::Pairs(
            xs.into_iter()
                .flat_map(|x| extra.iter().map(move |c| (x, *c)))
                .collect(),
        )),
        (
            Op::Coalesce(_)
            | Op::GlomFlatten
            | Op::SampleAll
            | Op::RandomSplitRejoin { .. }
            | Op::SortWithinPartitions,
            data,
        ) => Ok(data),
        (Op::SampleNone, Dataset::Ints(_)) => Ok(Dataset::Ints(Vec::new())),
        (Op::SampleNone, Dataset::Pairs(_)) => Ok(Dataset::Pairs(Vec::new())),
        (Op::ZipWithIndex, Dataset::Ints(xs)) => {
            Ok(Dataset::Pairs(xs.into_iter().zip(0i64..).collect()))
        }
        (Op::GroupFold(fold), Dataset::Pairs(rows)) => {
            let mut groups: BTreeMap<i64, i64> = BTreeMap::new();
            for (k, v) in rows {
                let entry = groups.entry(k).or_insert(0);
                *entry = match fold {
                    GroupFold::Sum => entry.wrapping_add(v),
                    GroupFold::Count => entry.wrapping_add(1),
                };
            }
            Ok(Dataset::Pairs(groups.into_iter().collect()))
        }
        (Op::Join { kind, other }, Dataset::Pairs(rows)) => {
            Ok(Dataset::Pairs(join(*kind, &rows, other)))
        }
        (Op::SubtractByKeyLiteral(keys), Dataset::Pairs(rows)) => Ok(Dataset::Pairs(
            rows.into_iter()
                .filter(|(k, _)| !keys.contains(k))
                .collect(),
        )),
        (Op::PartitionBy, Dataset::Pairs(rows)) => Ok(Dataset::Pairs(rows)),
        (Op::Subtract(drop), Dataset::Ints(xs)) => Ok(Dataset::Ints(
            xs.into_iter().filter(|x| !drop.contains(x)).collect(),
        )),
        (Op::Intersect(keep), Dataset::Ints(xs)) => Ok(Dataset::Ints(
            xs.into_iter().filter(|x| keep.contains(x)).collect(),
        )),
        (Op::Keys, Dataset::Pairs(rows)) => {
            Ok(Dataset::Ints(rows.into_iter().map(|(k, _)| k).collect()))
        }
        (Op::Values, Dataset::Pairs(rows)) => {
            Ok(Dataset::Ints(rows.into_iter().map(|(_, v)| v).collect()))
        }
        (Op::PairSum, Dataset::Pairs(rows)) => Ok(Dataset::Ints(
            rows.into_iter().map(|(k, v)| k.wrapping_add(v)).collect(),
        )),
        (
            Op::Map(_)
            | Op::Filter(_)
            | Op::FlatMap(_)
            | Op::KeyBy(_)
            | Op::ZipSelf(_)
            | Op::CartesianLiteral(_)
            | Op::Subtract(_)
            | Op::Intersect(_)
            | Op::ZipWithIndex,
            found,
        ) => Err(mismatch("ints", &found)),
        (
            Op::MapValues(_)
            | Op::ReduceByKey(_)
            | Op::GroupFold(_)
            | Op::Join { .. }
            | Op::SubtractByKeyLiteral(_)
            | Op::PartitionBy
            | Op::Keys
            | Op::Values
            | Op::PairSum,
            found,
        ) => Err(mismatch("pairs", &found)),
    }
}

/// Join rows: one per matching pair, plus unmatched rows for the outer kinds, each folded
/// with [`join_value`].
fn join(kind: JoinKind, left: &[(i64, i64)], right: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let mut by_key: BTreeMap<i64, (Vec<i64>, Vec<i64>)> = BTreeMap::new();
    for (k, v) in left {
        by_key.entry(*k).or_default().0.push(*v);
    }
    for (k, u) in right {
        by_key.entry(*k).or_default().1.push(*u);
    }
    let keep_left = matches!(kind, JoinKind::Left | JoinKind::Full);
    let keep_right = matches!(kind, JoinKind::Right | JoinKind::Full);
    let mut out = Vec::new();
    for (k, (vs, us)) in by_key {
        match (vs.is_empty(), us.is_empty()) {
            (false, false) => {
                for v in &vs {
                    for u in &us {
                        out.push((k, join_value(Some(*v), Some(*u))));
                    }
                }
            }
            (false, true) if keep_left => {
                out.extend(vs.iter().map(|v| (k, join_value(Some(*v), None))));
            }
            (true, false) if keep_right => {
                out.extend(us.iter().map(|u| (k, join_value(None, Some(*u)))));
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(input: Dataset, ops: Vec<Op>) -> Result<Dataset, OracleError> {
        Oracle.evaluate(&Pipeline { input, ops })
    }

    #[test]
    fn test_empty_pipeline() {
        let data = Dataset::Ints(vec![3, 1, 2]);
        assert_eq!(run(data.clone(), vec![]), Ok(data));
    }

    #[test]
    fn test_narrow_chain() {
        let result = run(
            Dataset::Ints(vec![1, 2, 3]),
            vec![
                Op::Map(IntFn::Add(1)),
                Op::Filter(IntPredicate::Even),
                Op::FlatMap(Expand::Repeat(2)),
            ],
        );
        assert_eq!(result, Ok(Dataset::Ints(vec![2, 2, 4, 4])));
    }

    #[test]
    fn test_flat_map_expands() {
        let result = run(
            Dataset::Ints(vec![5, 9]),
            vec![Op::FlatMap(Expand::WithSuccessor)],
        );
        assert_eq!(result, Ok(Dataset::Ints(vec![5, 6, 9, 10])));
    }

    #[test]
    fn test_reduce_sums() {
        let result = run(
            Dataset::Ints((1..=6).collect()),
            vec![Op::KeyBy(IntFn::Mul(0)), Op::ReduceByKey(Combine::Sum)],
        );
        assert_eq!(result, Ok(Dataset::Pairs(vec![(0, 21)])));
    }

    #[test]
    fn test_reduce_groups() {
        let result = run(
            Dataset::Pairs(vec![(2, 1), (1, 5), (2, 7), (1, 3)]),
            vec![Op::ReduceByKey(Combine::Max)],
        );
        assert_eq!(result, Ok(Dataset::Pairs(vec![(1, 5), (2, 7)])));
    }

    #[test]
    fn test_sort_pairs() {
        let result = run(Dataset::Pairs(vec![(2, 1), (1, 9), (1, 2)]), vec![Op::Sort]);
        assert_eq!(result, Ok(Dataset::Pairs(vec![(1, 2), (1, 9), (2, 1)])));
    }

    #[test]
    fn test_empty_input() {
        let result = run(
            Dataset::Ints(vec![]),
            vec![Op::KeyBy(IntFn::Negate), Op::ReduceByKey(Combine::Min)],
        );
        assert_eq!(result, Ok(Dataset::Pairs(vec![])));
    }

    #[test]
    fn test_wrapping_arithmetic() {
        let result = run(Dataset::Ints(vec![i64::MAX]), vec![Op::Map(IntFn::Add(1))]);
        assert_eq!(result, Ok(Dataset::Ints(vec![i64::MIN])));
    }

    #[test]
    fn test_type_mismatch() {
        let result = run(
            Dataset::Ints(vec![1]),
            vec![Op::Map(IntFn::Negate), Op::ReduceByKey(Combine::Sum)],
        );
        assert_eq!(
            result,
            Err(OracleError::TypeMismatch {
                index: 1,
                op: "reduce_by_key",
                expected: "pairs",
                found: "ints",
            })
        );
    }

    #[test]
    fn test_distinct_dedupes() {
        let result = run(Dataset::Ints(vec![3, 1, 3, 2, 1]), vec![Op::Distinct]);
        assert_eq!(result, Ok(Dataset::Ints(vec![1, 2, 3])));
    }

    #[test]
    fn test_union_self_pairs() {
        let result = run(
            Dataset::Pairs(vec![(1, 2)]),
            vec![Op::UnionSelf(IntFn::Mul(5))],
        );
        assert_eq!(result, Ok(Dataset::Pairs(vec![(1, 2), (1, 10)])));
    }

    #[test]
    fn test_zip_with_index() {
        let result = run(Dataset::Ints(vec![7, 8]), vec![Op::ZipWithIndex]);
        assert_eq!(result, Ok(Dataset::Pairs(vec![(7, 0), (8, 1)])));
    }

    #[test]
    fn test_cartesian_order() {
        let result = run(
            Dataset::Ints(vec![1, 2]),
            vec![Op::CartesianLiteral(vec![5, 6])],
        );
        assert_eq!(
            result,
            Ok(Dataset::Pairs(vec![(1, 5), (1, 6), (2, 5), (2, 6)]))
        );
    }

    #[test]
    fn test_group_fold() {
        let rows = Dataset::Pairs(vec![(1, 4), (1, 5), (2, 9)]);
        let sum = run(rows.clone(), vec![Op::GroupFold(GroupFold::Sum)]);
        let count = run(rows, vec![Op::GroupFold(GroupFold::Count)]);
        assert_eq!(sum, Ok(Dataset::Pairs(vec![(1, 9), (2, 9)])));
        assert_eq!(count, Ok(Dataset::Pairs(vec![(1, 2), (2, 1)])));
    }

    #[test]
    fn test_subtract_keys() {
        let result = run(
            Dataset::Pairs(vec![(1, 1), (2, 2), (3, 3)]),
            vec![Op::SubtractByKeyLiteral(vec![2])],
        );
        assert_eq!(result, Ok(Dataset::Pairs(vec![(1, 1), (3, 3)])));
    }

    #[test]
    fn test_order_tracking() {
        let ordered = |ops: Vec<Op>| {
            Oracle
                .evaluate_ordered(&Pipeline {
                    input: Dataset::Ints(vec![2, 1]),
                    ops,
                })
                .map(|(_, order)| order)
        };
        assert_eq!(ordered(vec![Op::Map(IntFn::Negate)]), Ok(Order::Exact));
        assert_eq!(ordered(vec![Op::Distinct]), Ok(Order::Unordered));
        assert_eq!(
            ordered(vec![Op::Sort, Op::Filter(IntPredicate::Even)]),
            Ok(Order::Sorted)
        );
        assert_eq!(
            ordered(vec![Op::KeyBy(IntFn::Negate), Op::Sort]),
            Ok(Order::ByKey)
        );
        assert_eq!(
            ordered(vec![Op::KeyBy(IntFn::Negate), Op::Sort, Op::Keys]),
            Ok(Order::Sorted)
        );
    }

    #[test]
    fn test_index_needs_order() {
        let result = Oracle.evaluate_ordered(&Pipeline {
            input: Dataset::Ints(vec![2, 1]),
            ops: vec![Op::Coalesce(1), Op::ZipWithIndex],
        });
        assert_eq!(
            result,
            Err(OracleError::OrderDependent {
                index: 1,
                op: "zip_with_index"
            })
        );
    }
}
