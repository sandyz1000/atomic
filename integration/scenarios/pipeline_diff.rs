//! Scenario: run generated pipelines (`atomic_simtest::pipeline_gen`) on the engine.
//!
//! This file holds the `#[task]` set the generator draws from and the interpreter that
//! turns a `Case` into typed RDD calls. As a scenario it is the driver half of the
//! distributed differential test: it reads one JSON `Case` per stdin line and prints one
//! `Reply` per case. The root package's `tests/test_pipeline_diff.rs` includes the same file
//! to run cases in local mode, so both modes execute identical code.
//!
//! The shuffle registrations below cover every wide op the grammar can produce.

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use atomic_compute::task;
use atomic_compute::task_traits::UnaryTask;
use atomic_data::partitioner::{CustomPartitioner, NamedPartitioner};
use atomic_simtest::pipeline_gen::{
    Action, Case, EngineFailure, Outcome, REPLY_PREFIX, Reply, Source,
};
use atomic_simtest::{
    Combine, Dataset, Expand, GroupFold, IntFn, IntPredicate, JoinKind, Op, join_value,
};
use std::error::Error;
use std::io::{BufRead, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

// `(i64, i64)` is also registered by the `named_partitioner` scenario in the integration
// binary; an identical second registration is deduplicated by the registry.
atomic_compute::register_sort_shuffle_map!(i64, i64);
atomic_compute::register_shuffle_map!(i64, ());
atomic_compute::register_shuffle_map!((i64, i64), ());
// The two-input reduce of every join, cogroup and `subtract_by_key` the grammar produces.
atomic_compute::register_join!(i64, i64, i64);

/// Partitions an `i64` key by `key mod n`, for `partition_by_named`.
struct PdMod {
    n: usize,
}

impl CustomPartitioner for PdMod {
    fn num_partitions(&self) -> usize {
        self.n
    }

    fn try_partition_for_key(
        &self,
        key: &dyn std::any::Any,
    ) -> atomic_data::error::DataResult<usize> {
        let k = key
            .downcast_ref::<i64>()
            .copied()
            .ok_or_else(|| atomic_data::error::DataError::DowncastFailure("expected i64".into()))?;
        Ok(k.rem_euclid(self.n as i64) as usize)
    }
}

impl NamedPartitioner for PdMod {
    const NAME: &'static str = "pd_mod";

    fn create(n: usize) -> Self {
        PdMod { n }
    }
}

atomic_compute::register_partitioner!(PdMod);

#[task]
fn pd_sum(a: i64, b: i64) -> i64 {
    a.wrapping_add(b)
}

#[task]
fn pd_min(a: i64, b: i64) -> i64 {
    a.min(b)
}

#[task]
fn pd_max(a: i64, b: i64) -> i64 {
    a.max(b)
}

#[task]
fn pd_self_key(x: i64) -> (i64, i64) {
    (x, x)
}

#[task]
fn pd_sort_ints(mut rows: Vec<i64>) -> Vec<i64> {
    rows.sort_unstable();
    rows
}

#[task]
fn pd_sort_pairs(mut rows: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    rows.sort_unstable();
    rows
}

#[task]
fn pd_flatten_ints(rows: Vec<i64>) -> Vec<i64> {
    rows
}

#[task]
fn pd_flatten_pairs(rows: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    rows
}

#[task]
fn pd_index_pair(row: (i64, u64)) -> (i64, i64) {
    (row.0, row.1 as i64)
}

#[task]
fn pd_group_sum(row: (i64, Vec<i64>)) -> (i64, i64) {
    (row.0, row.1.iter().fold(0i64, |a, b| a.wrapping_add(*b)))
}

#[task]
fn pd_group_count(row: (i64, Vec<i64>)) -> (i64, i64) {
    (row.0, row.1.len() as i64)
}

#[task]
fn pd_pair_sum(row: (i64, i64)) -> i64 {
    row.0.wrapping_add(row.1)
}

#[task]
fn pd_join_inner(row: (i64, (i64, i64))) -> (i64, i64) {
    (row.0, join_value(Some(row.1.0), Some(row.1.1)))
}

#[task]
fn pd_join_left(row: (i64, (i64, Option<i64>))) -> (i64, i64) {
    (row.0, join_value(Some(row.1.0), row.1.1))
}

#[task]
fn pd_join_right(row: (i64, (Option<i64>, i64))) -> (i64, i64) {
    (row.0, join_value(row.1.0, Some(row.1.1)))
}

#[task]
fn pd_join_full(row: (i64, (Option<i64>, Option<i64>))) -> (i64, i64) {
    (row.0, join_value(row.1.0, row.1.1))
}

fn int_fn_task(f: IntFn) -> impl UnaryTask<i64, i64> {
    let (kind, n) = match f {
        IntFn::Add(n) => (0u8, n),
        IntFn::Mul(n) => (1u8, n),
        IntFn::Negate => (2u8, 0),
    };
    atomic_compute::task_fn!([kind: u8, n: i64] |x: i64| -> i64 {
        match kind {
            0 => x.wrapping_add(n),
            1 => x.wrapping_mul(n),
            _ => x.wrapping_neg(),
        }
    })
}

fn key_by_fn_task(f: IntFn) -> impl UnaryTask<i64, (i64, i64)> {
    let (kind, n) = match f {
        IntFn::Add(n) => (0u8, n),
        IntFn::Mul(n) => (1u8, n),
        IntFn::Negate => (2u8, 0),
    };
    atomic_compute::task_fn!([kind: u8, n: i64] |x: i64| -> (i64, i64) {
        let key = match kind {
            0 => x.wrapping_add(n),
            1 => x.wrapping_mul(n),
            _ => x.wrapping_neg(),
        };
        (key, x)
    })
}

fn predicate_task(p: IntPredicate) -> impl UnaryTask<i64, bool> {
    let (kind, n) = match p {
        IntPredicate::Even => (0u8, 0),
        IntPredicate::Odd => (1u8, 0),
        IntPredicate::GreaterThan(n) => (2u8, n),
        IntPredicate::LessThan(n) => (3u8, n),
    };
    atomic_compute::task_fn!([kind: u8, n: i64] |x: i64| -> bool {
        match kind {
            0 => x % 2 == 0,
            1 => x % 2 != 0,
            2 => x > n,
            _ => x < n,
        }
    })
}

fn expand_task(e: Expand) -> impl UnaryTask<i64, Vec<i64>> {
    let copies = match e {
        Expand::Repeat(n) => n as i64,
        Expand::WithSuccessor => -1,
    };
    atomic_compute::task_fn!([copies: i64] |x: i64| -> Vec<i64> {
        if copies < 0 {
            vec![x, x.wrapping_add(1)]
        } else {
            vec![x; copies as usize]
        }
    })
}

/// The ints or pairs a pipeline currently holds.
enum Live {
    Ints(TypedRdd<i64>),
    Pairs(TypedRdd<(i64, i64)>),
}

fn start(ctx: &Arc<Context>, source: &Source) -> Live {
    let slices = source.partitions.max(1);
    match &source.data {
        Dataset::Ints(rows) => Live::Ints(ctx.parallelize_typed(rows.clone(), slices)),
        Dataset::Pairs(rows) => Live::Pairs(ctx.parallelize_typed(rows.clone(), slices)),
    }
}

fn step(ctx: &Arc<Context>, live: Live, op: &Op) -> Result<Live, String> {
    use Live::{Ints, Pairs};
    let live = match (op, live) {
        (Op::Map(f), Ints(r)) => Ints(r.map_task(int_fn_task(*f))),
        (Op::Filter(p), Ints(r)) => Ints(r.filter_task(predicate_task(*p))),
        (Op::FlatMap(e), Ints(r)) => Ints(r.flat_map_task(expand_task(*e))),
        (Op::KeyBy(f), Ints(r)) => Pairs(r.map_task(key_by_fn_task(*f))),
        (Op::MapValues(f), Pairs(r)) => Pairs(r.map_values_task(int_fn_task(*f))),
        (Op::ReduceByKey(c), Pairs(r)) => Pairs(match c {
            Combine::Sum => r.reduce_by_key_task(PdSum),
            Combine::Min => r.reduce_by_key_task(PdMin),
            Combine::Max => r.reduce_by_key_task(PdMax),
        }),
        (Op::Sort, Ints(r)) => Ints(r.sort_by_task(PdSelfKey, true)),
        (Op::Sort, Pairs(r)) => Pairs(r.sort_by_key(true)),
        (Op::Distinct, Ints(r)) => Ints(r.distinct()),
        (Op::Distinct, Pairs(r)) => Pairs(r.distinct()),
        (Op::UnionLiteral(Dataset::Ints(more)), Ints(r)) => {
            Ints(r.union(ctx.parallelize_typed(more.clone(), 2)))
        }
        (Op::UnionLiteral(Dataset::Pairs(more)), Pairs(r)) => {
            Pairs(r.union(ctx.parallelize_typed(more.clone(), 2)))
        }
        (Op::UnionSelf(f), Ints(r)) => {
            let mapped = r.clone().map_task(int_fn_task(*f));
            Ints(r.union(mapped))
        }
        (Op::UnionSelf(f), Pairs(r)) => {
            let mapped = r.clone().map_values_task(int_fn_task(*f));
            Pairs(r.union(mapped))
        }
        (Op::ZipSelf(f), Ints(r)) => {
            let mapped = r.clone().map_task(int_fn_task(*f));
            Pairs(r.zip(mapped))
        }
        (Op::CartesianLiteral(extra), Ints(r)) => {
            Pairs(r.cartesian(ctx.parallelize_typed(extra.clone(), 1)))
        }
        (Op::Coalesce(n), Ints(r)) => Ints(r.coalesce(*n, false)),
        (Op::Coalesce(n), Pairs(r)) => Pairs(r.coalesce(*n, false)),
        (Op::GlomFlatten, Ints(r)) => Ints(r.glom().flat_map_task(PdFlattenInts)),
        (Op::GlomFlatten, Pairs(r)) => Pairs(r.glom().flat_map_task(PdFlattenPairs)),
        (Op::SampleAll, Ints(r)) => Ints(r.sample(false, 1.0)),
        (Op::SampleAll, Pairs(r)) => Pairs(r.sample(false, 1.0)),
        (Op::SampleNone, Ints(r)) => Ints(r.sample(false, 0.0)),
        (Op::SampleNone, Pairs(r)) => Pairs(r.sample(false, 0.0)),
        (Op::RandomSplitRejoin { seed }, Ints(r)) => {
            let mut parts = r.random_split(&[0.5, 0.5], *seed).into_iter();
            match (parts.next(), parts.next()) {
                (Some(a), Some(b)) => Ints(a.union(b)),
                _ => return Err("random_split returned fewer than two parts".into()),
            }
        }
        (Op::RandomSplitRejoin { seed }, Pairs(r)) => {
            let mut parts = r.random_split(&[0.5, 0.5], *seed).into_iter();
            match (parts.next(), parts.next()) {
                (Some(a), Some(b)) => Pairs(a.union(b)),
                _ => return Err("random_split returned fewer than two parts".into()),
            }
        }
        (Op::ZipWithIndex, Ints(r)) => {
            let indexed = r.zip_with_index().map_err(|e| e.to_string())?;
            Pairs(indexed.map_task(PdIndexPair))
        }
        (Op::SortWithinPartitions, Ints(r)) => Ints(r.map_partitions_task(PdSortInts)),
        (Op::SortWithinPartitions, Pairs(r)) => Pairs(r.map_partitions_task(PdSortPairs)),
        (Op::GroupFold(GroupFold::Sum), Pairs(r)) => Pairs(r.group_by_key().map_task(PdGroupSum)),
        (Op::GroupFold(GroupFold::Count), Pairs(r)) => {
            Pairs(r.group_by_key().map_task(PdGroupCount))
        }
        (Op::Join { kind, other }, Pairs(r)) => {
            let other = ctx.parallelize_typed(other.clone(), 2);
            Pairs(match kind {
                JoinKind::Inner => r.join(other).map_task(PdJoinInner),
                JoinKind::Left => r.left_outer_join(other).map_task(PdJoinLeft),
                JoinKind::Right => r.right_outer_join(other).map_task(PdJoinRight),
                JoinKind::Full => r.full_outer_join(other).map_task(PdJoinFull),
            })
        }
        (Op::SubtractByKeyLiteral(keys), Pairs(r)) => {
            let keyed: Vec<(i64, i64)> = keys.iter().map(|k| (*k, 0)).collect();
            Pairs(r.subtract_by_key(ctx.parallelize_typed(keyed, 1)))
        }
        (Op::PartitionBy, Pairs(r)) => Pairs(r.partition_by_named(PdMod { n: 3 })),
        (Op::Subtract(rows), Ints(r)) => Ints(
            r.subtract(ctx.parallelize_typed(rows.clone(), 2))
                .map_err(|e| e.to_string())?,
        ),
        (Op::Intersect(rows), Ints(r)) => Ints(
            r.intersection(ctx.parallelize_typed(rows.clone(), 2))
                .map_err(|e| e.to_string())?,
        ),
        (Op::Keys, Pairs(r)) => Ints(r.keys()),
        (Op::Values, Pairs(r)) => Ints(r.values()),
        (Op::PairSum, Pairs(r)) => Ints(r.map_task(PdPairSum)),
        (op, _) => {
            return Err(format!(
                "op {op:?} does not fit the pipeline's element type"
            ));
        }
    };
    Ok(live)
}

fn finish(live: Live, action: Action) -> Result<Outcome, String> {
    let err = |e: atomic_compute::rdd::DataError| e.to_string();
    match (live, action) {
        (Live::Ints(r), Action::Collect) => Ok(rows_ints(r.collect().map_err(err)?)),
        (Live::Pairs(r), Action::Collect) => Ok(rows_pairs(r.collect().map_err(err)?)),
        (Live::Ints(r), Action::Count) => Ok(Outcome::Count(r.count().map_err(err)?)),
        (Live::Pairs(r), Action::Count) => Ok(Outcome::Count(r.count().map_err(err)?)),
        (Live::Ints(r), Action::Take(n)) => Ok(rows_ints(r.take(n).map_err(err)?)),
        (Live::Pairs(r), Action::Take(n)) => Ok(rows_pairs(r.take(n).map_err(err)?)),
        (Live::Ints(r), Action::Reduce(c)) => {
            let merged = match c {
                Combine::Sum => r.reduce_task(PdSum),
                Combine::Min => r.reduce_task(PdMin),
                Combine::Max => r.reduce_task(PdMax),
            };
            Ok(Outcome::Scalar(merged.map_err(err)?))
        }
        (Live::Ints(r), Action::Fold(c)) => {
            let zero = c.identity();
            let folded = match c {
                Combine::Sum => r.fold_task(zero, PdSum),
                Combine::Min => r.fold_task(zero, PdMin),
                Combine::Max => r.fold_task(zero, PdMax),
            };
            Ok(Outcome::Scalar(Some(folded.map_err(err)?)))
        }
        (Live::Ints(r), Action::Max) => Ok(Outcome::Scalar(r.max().map_err(err)?)),
        (Live::Ints(r), Action::Min) => Ok(Outcome::Scalar(r.min().map_err(err)?)),
        (Live::Pairs(r), Action::Max) => {
            Ok(rows_pairs(r.max().map_err(err)?.into_iter().collect()))
        }
        (Live::Pairs(r), Action::Min) => {
            Ok(rows_pairs(r.min().map_err(err)?.into_iter().collect()))
        }
        (Live::Ints(r), Action::Top(k)) => Ok(rows_ints(r.top(k).map_err(err)?)),
        (Live::Pairs(r), Action::Top(k)) => Ok(rows_pairs(r.top(k).map_err(err)?)),
        (Live::Ints(r), Action::CountByValue) => {
            let counts = r.count_by_value().map_err(err)?;
            let mut rows: Vec<(i64, i64)> =
                counts.into_iter().map(|(v, n)| (v, n as i64)).collect();
            rows.sort_unstable();
            Ok(rows_pairs(rows))
        }
        (Live::Pairs(_), action) => Err(format!("action {action:?} needs ints")),
    }
}

fn rows_ints(rows: Vec<i64>) -> Outcome {
    Outcome::Rows(Dataset::Ints(rows))
}

fn rows_pairs(rows: Vec<(i64, i64)>) -> Outcome {
    Outcome::Rows(Dataset::Pairs(rows))
}

fn run(ctx: &Arc<Context>, case: &Case) -> Result<Outcome, String> {
    let mut live = start(ctx, &case.source);
    for op in &case.ops {
        live = step(ctx, live, op)?;
    }
    finish(live, case.action)
}

/// Evaluates one case on `ctx`; a panic in the engine becomes an [`EngineFailure`].
pub fn execute(ctx: &Arc<Context>, case: &Case) -> Result<Outcome, EngineFailure> {
    match catch_unwind(AssertUnwindSafe(|| run(ctx, case))) {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(message)) => Err(EngineFailure(message)),
        Err(panic) => {
            let message = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "panic".to_string());
            Err(EngineFailure(format!("panic: {message}")))
        }
    }
}

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Case>(&line) {
            Ok(case) => match execute(ctx, &case) {
                Ok(outcome) => Reply::Done(outcome),
                Err(failure) => Reply::Failed(failure),
            },
            Err(e) => Reply::Failed(EngineFailure(format!("unreadable case: {e}"))),
        };
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{REPLY_PREFIX}{}", serde_json::to_string(&reply)?)?;
        stdout.flush()?;
    }
    Ok(())
}
