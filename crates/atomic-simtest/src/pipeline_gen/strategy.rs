//! `proptest` strategies that generate random [`Case`]s.
//!
//! A case is built from *seeds*: plain numbers that a deterministic builder turns into ops.
//! The builder walks the pipeline keeping the current element kind and promised row order,
//! lists the ops that are valid there, and lets a seed pick one. Because the seeds are plain
//! numbers, proptest shrinks a failing case to fewer ops with smaller parameters, and every
//! generated pipeline is well-typed by construction.
//!
//! Coverage rule (the bug class behind C1): every narrow op appears directly after every
//! `_task` op in some case. [`coverage_cases`] lists those combinations explicitly, and
//! [`case`] mixes randomly parameterised versions of them into the stream.

use proptest::prelude::*;

use crate::oracle::{
    Combine, Dataset, Expand, GroupFold, IntFn, IntPredicate, JoinKind, Kind, Op, Oracle, Order,
    Pipeline,
};

use super::spec::{Action, Case, Source};

/// Largest intermediate dataset the builder allows; ops that would exceed it are skipped.
const MAX_ROWS: usize = 600;

/// Most partitions any stage of a generated pipeline may have.
///
/// A distributed stage with more tasks than the workers have slots (one slot per core on
/// each worker) never finishes: the scheduler reports "all workers are at capacity" and
/// retries forever instead of queueing (R3). Four stays inside a four-core runner.
const MAX_PARTITIONS: usize = 4;

/// Whether generated cases end in `reduce_task`.
///
/// The generated binary-task handler (`task_fn!`/`#[task]`) answers `Reduce` on an empty
/// partition with an error, so any case with an empty partition fails and the local
/// scheduler then panics with "some results still missing" instead of returning a typed
/// error. Both live outside this crate's reach (`atomic-runtime-macros`, `atomic-scheduler`).
/// Flip this once the handler returns an empty result for an empty partition; `fold_task`
/// covers the same code path meanwhile and copes with empty partitions through its zero.
const GENERATE_REDUCE_TASK: bool = false;

/// Whether `coalesce` may follow a shuffle.
///
/// `reduce_side_shuffles` and the stage planner follow a coalesced RDD's `rdd` field, which
/// is the coalesced RDD itself, so they never reach the shuffle behind it: the map stage is
/// not run and the reduce side fails with "failed fetching shuffle data uris". The fix is in
/// `atomic-data` and `atomic-scheduler` (follow `prev`). Flip this once they do.
const COALESCE_AFTER_SHUFFLE: bool = false;

/// The ops that dispatch to workers as `_task` steps in distributed mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskOp {
    /// `map_task`.
    Map,
    /// `filter_task`.
    Filter,
    /// `flat_map_task`.
    FlatMap,
    /// `map_partitions_task`.
    MapPartitions,
}

impl TaskOp {
    pub const ALL: [TaskOp; 4] = [Self::Map, Self::Filter, Self::FlatMap, Self::MapPartitions];

    fn instantiate(self, seed: &OpSeed) -> Op {
        match self {
            Self::Map => Op::Map(seed.f),
            Self::Filter => Op::Filter(seed.pred),
            Self::FlatMap => Op::FlatMap(seed.expand),
            Self::MapPartitions => Op::SortWithinPartitions,
        }
    }
}

/// The narrow ops that must work after any [`TaskOp`], on an `Ints` pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NarrowOp {
    KeyBy,
    UnionLiteral,
    UnionSelf,
    Distinct,
    ZipSelf,
    CartesianLiteral,
    Coalesce,
    GlomFlatten,
    SampleAll,
    SampleNone,
    RandomSplitRejoin,
    ZipWithIndex,
}

impl NarrowOp {
    pub const ALL: [NarrowOp; 12] = [
        Self::KeyBy,
        Self::UnionLiteral,
        Self::UnionSelf,
        Self::Distinct,
        Self::ZipSelf,
        Self::CartesianLiteral,
        Self::Coalesce,
        Self::GlomFlatten,
        Self::SampleAll,
        Self::SampleNone,
        Self::RandomSplitRejoin,
        Self::ZipWithIndex,
    ];

    fn instantiate(self, seed: &OpSeed) -> Op {
        match self {
            Self::KeyBy => Op::KeyBy(seed.f),
            Self::UnionLiteral => Op::UnionLiteral(Dataset::Ints(seed.int_literals())),
            Self::UnionSelf => Op::UnionSelf(seed.f),
            Self::Distinct => Op::Distinct,
            Self::ZipSelf => Op::ZipSelf(seed.f),
            Self::CartesianLiteral => Op::CartesianLiteral(seed.int_literals()),
            Self::Coalesce => Op::Coalesce(seed.small),
            Self::GlomFlatten => Op::GlomFlatten,
            Self::SampleAll => Op::SampleAll,
            Self::SampleNone => Op::SampleNone,
            Self::RandomSplitRejoin => Op::RandomSplitRejoin { seed: seed.seed },
            Self::ZipWithIndex => Op::ZipWithIndex,
        }
    }
}

/// Plain numbers an op is built from.
#[derive(Debug, Clone)]
pub struct OpSeed {
    pick: u16,
    f: IntFn,
    pred: IntPredicate,
    expand: Expand,
    combine: Combine,
    small: usize,
    literals: Vec<(i64, i64)>,
    seed: u64,
}

impl OpSeed {
    fn int_literals(&self) -> Vec<i64> {
        self.literals.iter().take(3).map(|(a, _)| *a).collect()
    }

    /// Every op the seed can describe on data of `kind`, valid or not.
    fn all_ops(&self, kind: Kind) -> Vec<Op> {
        let literal_rows = match kind {
            Kind::Ints => Dataset::Ints(self.int_literals()),
            Kind::Pairs => Dataset::Pairs(self.literals.clone()),
        };
        let join_kind = [
            JoinKind::Inner,
            JoinKind::Left,
            JoinKind::Right,
            JoinKind::Full,
        ][self.small % 4];
        let mut ops = vec![
            Op::Map(self.f),
            Op::Filter(self.pred),
            Op::FlatMap(self.expand),
            Op::KeyBy(self.f),
            Op::MapValues(self.f),
            Op::ReduceByKey(self.combine),
            Op::Sort,
            Op::Distinct,
            Op::UnionLiteral(literal_rows),
            Op::UnionSelf(self.f),
            Op::ZipSelf(self.f),
            Op::CartesianLiteral(self.int_literals()),
            Op::Coalesce(self.small),
            Op::GlomFlatten,
            Op::SampleAll,
            Op::RandomSplitRejoin { seed: self.seed },
            Op::ZipWithIndex,
            Op::SortWithinPartitions,
            Op::GroupFold(if self.small.is_multiple_of(2) {
                GroupFold::Sum
            } else {
                GroupFold::Count
            }),
            Op::Join {
                kind: join_kind,
                other: self.literals.clone(),
            },
            Op::SubtractByKeyLiteral(self.literals.iter().map(|(k, _)| *k).collect()),
            Op::Keys,
            Op::Values,
            Op::PairSum,
        ];
        // Dropping everything makes the rest of the pipeline trivial, so it is rare.
        if self.seed.is_multiple_of(8) {
            ops.push(Op::SampleNone);
        }
        ops
    }
}

/// A pipeline under construction: its data, element kind and promised order.
struct Builder {
    data: Dataset,
    order: Order,
    ops: Vec<Op>,
    /// A shuffle has run: some op in `ops` is wide.
    shuffled: bool,
    /// Partitions of the current RDD.
    partitions: usize,
}

impl Builder {
    fn new(source: &Source) -> Self {
        Self {
            data: source.data.clone(),
            order: Order::Exact,
            ops: Vec::new(),
            shuffled: false,
            partitions: source.partitions.max(1),
        }
    }

    /// Partitions after `op`, or `None` when that would exceed [`MAX_PARTITIONS`].
    fn partitions_after(&self, op: &Op) -> Option<usize> {
        let next = match op {
            Op::UnionLiteral(_) => self.partitions + 2,
            Op::UnionSelf(_) | Op::RandomSplitRejoin { .. } => self.partitions * 2,
            Op::Coalesce(n) => self.partitions.min((*n).max(1)),
            // Reduce-side partitions come from the default parallelism, one per core.
            Op::ReduceByKey(_) | Op::GroupFold(_) => MAX_PARTITIONS,
            _ => self.partitions,
        };
        (next <= MAX_PARTITIONS).then_some(next)
    }

    /// Appends `op` when it is valid here and keeps the data small.
    fn try_push(&mut self, op: Op) -> bool {
        let Some((_, order)) = op.output(self.data.kind(), self.order) else {
            return false;
        };
        if matches!(op, Op::Coalesce(_)) && self.shuffled && !COALESCE_AFTER_SHUFFLE {
            return false;
        }
        // These ops read the same RDD twice and pair the reads up by position. A shuffle
        // output has no stable row order between two reads, so the pairing is undefined.
        if matches!(op, Op::ZipSelf(_) | Op::RandomSplitRejoin { .. }) && self.shuffled {
            return false;
        }
        let Some(partitions) = self.partitions_after(&op) else {
            return false;
        };
        let step = Pipeline {
            input: self.data.clone(),
            ops: vec![op.clone()],
        };
        match Oracle.evaluate(&step) {
            Ok(next) if next.len() <= MAX_ROWS => {
                self.data = next;
                self.partitions = partitions;
                self.order = order;
                self.shuffled |= matches!(
                    op,
                    Op::ReduceByKey(_)
                        | Op::Sort
                        | Op::Distinct
                        | Op::GroupFold(_)
                        | Op::Join { .. }
                );
                self.ops.push(op);
                true
            }
            _ => false,
        }
    }

    /// Appends the op the seed picks among those valid here, if any.
    fn push_seed(&mut self, seed: &OpSeed) {
        let candidates: Vec<Op> = seed
            .all_ops(self.data.kind())
            .into_iter()
            .filter(|op| op.output(self.data.kind(), self.order).is_some())
            .collect();
        if candidates.is_empty() {
            return;
        }
        let start = usize::from(seed.pick) % candidates.len();
        // Try the picked op first, then the following ones, so a size cap skips an op
        // instead of ending the pipeline.
        for offset in 0..candidates.len() {
            let op = candidates[(start + offset) % candidates.len()].clone();
            if self.try_push(op) {
                return;
            }
        }
    }

    fn action(&self, seed: &ActionSeed) -> Action {
        let mut actions = vec![
            Action::Collect,
            Action::Count,
            Action::Take(seed.small),
            Action::Max,
            Action::Min,
            Action::Top(seed.small),
        ];
        if self.data.kind() == Kind::Ints {
            actions.extend([Action::Fold(seed.combine), Action::CountByValue]);
            if GENERATE_REDUCE_TASK {
                actions.push(Action::Reduce(seed.combine));
            }
        }
        actions[usize::from(seed.pick) % actions.len()]
    }
}

/// Plain numbers the closing action is built from.
#[derive(Debug, Clone)]
pub struct ActionSeed {
    pick: u16,
    small: usize,
    combine: Combine,
}

fn int_fn() -> impl Strategy<Value = IntFn> {
    prop_oneof![
        (-9i64..=9).prop_map(IntFn::Add),
        (-3i64..=3).prop_map(IntFn::Mul),
        Just(IntFn::Negate),
    ]
}

fn predicate() -> impl Strategy<Value = IntPredicate> {
    prop_oneof![
        Just(IntPredicate::Even),
        Just(IntPredicate::Odd),
        (-6i64..=6).prop_map(IntPredicate::GreaterThan),
        (-6i64..=6).prop_map(IntPredicate::LessThan),
    ]
}

fn expand() -> impl Strategy<Value = Expand> {
    prop_oneof![
        (0usize..=3).prop_map(Expand::Repeat),
        Just(Expand::WithSuccessor),
    ]
}

fn combine() -> impl Strategy<Value = Combine> {
    prop_oneof![Just(Combine::Sum), Just(Combine::Min), Just(Combine::Max)]
}

/// Small values so duplicates are common.
fn value() -> impl Strategy<Value = i64> {
    -20i64..=20
}

/// Mostly key 0, so a few keys carry most of the rows.
fn skewed_key() -> impl Strategy<Value = i64> {
    prop_oneof![3 => Just(0i64), 1 => -4i64..=4]
}

fn op_seed() -> impl Strategy<Value = OpSeed> {
    (
        any::<u16>(),
        int_fn(),
        predicate(),
        expand(),
        combine(),
        1usize..=4,
        prop::collection::vec((skewed_key(), value()), 0..=4),
        any::<u64>(),
    )
        .prop_map(
            |(pick, f, pred, expand, combine, small, literals, seed)| OpSeed {
                pick,
                f,
                pred,
                expand,
                combine,
                small,
                literals,
                seed,
            },
        )
}

fn action_seed() -> impl Strategy<Value = ActionSeed> {
    (any::<u16>(), 1usize..=6, combine()).prop_map(|(pick, small, combine)| ActionSeed {
        pick,
        small,
        combine,
    })
}

/// Row counts include none, fewer rows than partitions, and many more.
fn row_count() -> impl Strategy<Value = usize> {
    prop_oneof![1 => Just(0usize), 6 => 1usize..=12, 2 => 13usize..=40]
}

fn partitions() -> impl Strategy<Value = usize> {
    prop_oneof![2 => Just(1usize), 8 => 1usize..=MAX_PARTITIONS]
}

fn ints_source() -> impl Strategy<Value = Source> {
    (
        row_count().prop_flat_map(|n| prop::collection::vec(value(), n)),
        partitions(),
    )
        .prop_map(|(rows, partitions)| Source {
            data: Dataset::Ints(rows),
            partitions,
        })
}

fn pairs_source() -> impl Strategy<Value = Source> {
    (
        row_count().prop_flat_map(|n| prop::collection::vec((skewed_key(), value()), n)),
        partitions(),
    )
        .prop_map(|(rows, partitions)| Source {
            data: Dataset::Pairs(rows),
            partitions,
        })
}

fn source() -> impl Strategy<Value = Source> {
    prop_oneof![3 => ints_source(), 1 => pairs_source()]
}

fn assemble(source: Source, seeds: &[OpSeed], action: &ActionSeed) -> Case {
    let mut builder = Builder::new(&source);
    for seed in seeds {
        builder.push_seed(seed);
    }
    let action = builder.action(action);
    Case {
        source,
        ops: builder.ops,
        action,
    }
}

/// A random pipeline of up to six ops.
fn general() -> impl Strategy<Value = Case> {
    (
        source(),
        prop::collection::vec(op_seed(), 0..=6),
        action_seed(),
    )
        .prop_map(|(source, seeds, action)| assemble(source, &seeds, &action))
}

/// A `_task` op, then one specific narrow op, then a random tail.
fn task_then_narrow(
    source: Source,
    task: TaskOp,
    narrow: NarrowOp,
    seeds: &[OpSeed; 2],
    tail: &[OpSeed],
    action: &ActionSeed,
) -> Case {
    let mut builder = Builder::new(&source);
    builder.try_push(task.instantiate(&seeds[0]));
    builder.try_push(narrow.instantiate(&seeds[1]));
    for seed in tail {
        builder.push_seed(seed);
    }
    let action = builder.action(action);
    Case {
        source,
        ops: builder.ops,
        action,
    }
}

fn crossed() -> impl Strategy<Value = Case> {
    (
        ints_source(),
        prop::sample::select(TaskOp::ALL.to_vec()),
        prop::sample::select(NarrowOp::ALL.to_vec()),
        [op_seed(), op_seed()],
        prop::collection::vec(op_seed(), 0..=3),
        action_seed(),
    )
        .prop_map(|(source, task, narrow, seeds, tail, action)| {
            task_then_narrow(source, task, narrow, &seeds, &tail, &action)
        })
}

/// The strategy the differential tests draw from: mostly free-form pipelines, with a
/// share of `_task`-then-narrow ones.
pub fn case() -> impl Strategy<Value = Case> {
    prop_oneof![3 => general(), 1 => crossed()]
}

/// Every `_task` op followed by every narrow op, on one fixed multi-partition dataset.
///
/// A narrow op the oracle cannot place after a task op (`ZipWithIndex` needs an exact order
/// that `map_partitions_task` gives up) is left out.
pub fn coverage_cases() -> Vec<(TaskOp, NarrowOp, Case)> {
    let seed = OpSeed {
        pick: 0,
        f: IntFn::Add(1),
        pred: IntPredicate::GreaterThan(0),
        expand: Expand::WithSuccessor,
        combine: Combine::Sum,
        small: 2,
        literals: vec![(7, 1), (-2, 5)],
        seed: 11,
    };
    let action = ActionSeed {
        pick: 0,
        small: 3,
        combine: Combine::Sum,
    };
    let mut cases = Vec::new();
    for task in TaskOp::ALL {
        for narrow in NarrowOp::ALL {
            let source = Source {
                data: Dataset::Ints(vec![3, -1, 4, 1, 5, 9, 2, 6, 5, 3]),
                partitions: 2,
            };
            let case = task_then_narrow(
                source,
                task,
                narrow,
                &[seed.clone(), seed.clone()],
                &[],
                &action,
            );
            if case.ops.len() == 2 {
                cases.push((task, narrow, case));
            }
        }
    }
    cases
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;

    #[test]
    fn test_coverage_complete() {
        let cases = coverage_cases();
        for task in TaskOp::ALL {
            for narrow in NarrowOp::ALL {
                let skipped = task == TaskOp::MapPartitions && narrow == NarrowOp::ZipWithIndex;
                let present = cases.iter().any(|(t, n, _)| *t == task && *n == narrow);
                assert_eq!(present, !skipped, "{task:?} then {narrow:?}");
            }
        }
    }

    #[test]
    fn test_coverage_typed() {
        for (_, _, case) in coverage_cases() {
            Oracle.evaluate_case(&case).expect("well-typed");
        }
    }

    #[test]
    fn test_generated_typed() {
        let mut runner = TestRunner::deterministic();
        let strategy = case();
        for _ in 0..300 {
            let case = strategy.new_tree(&mut runner).expect("tree").current();
            Oracle
                .evaluate_case(&case)
                .expect("generated case is well-typed");
        }
    }

    #[test]
    fn test_generated_variety() {
        let mut runner = TestRunner::deterministic();
        let strategy = case();
        let mut empty = 0;
        let mut one_partition = 0;
        let mut surplus = 0;
        let mut pairs = 0;
        let mut ops = std::collections::HashSet::new();
        for _ in 0..600 {
            let case = strategy.new_tree(&mut runner).expect("tree").current();
            empty += usize::from(case.source.data.is_empty());
            one_partition += usize::from(case.source.partitions == 1);
            surplus += usize::from(case.source.partitions > case.source.data.len());
            pairs += usize::from(case.source.data.kind() == Kind::Pairs);
            ops.extend(case.ops.iter().map(Op::name));
        }
        assert!(empty > 0 && one_partition > 0 && surplus > 0 && pairs > 0);
        assert!(ops.len() >= 20, "only {} distinct ops: {ops:?}", ops.len());
    }
}
