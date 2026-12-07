//! The reduce kinds a worker runs beyond merge and group: passthrough (`partition_by_named`),
//! sort, the two-input joins and cogroup, distinct keys and the set operations.
//!
//! Local mode runs each reduce as `ShuffleReduce` tasks in process, so these tests check two
//! things without a cluster: the stage an RDD plans for workers (`shuffle_reduce_stage`), and
//! that the rows it yields equal what the driver-side reduce of the same shuffle yields.
//! Shuffles that a reduce handler is not registered for, and closure reducers, must plan no
//! worker stage and still give the same rows.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use atomic_compute::task;
use atomic_data::distributed::{JoinKind, ReduceKind};
use atomic_data::partitioner::{CustomPartitioner, NamedPartitioner};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

atomic_compute::register_sort_shuffle_map!(i64, i64);
atomic_compute::register_shuffle_map!(i64, ());
atomic_compute::register_shuffle_map!(i64, i32);
atomic_compute::register_join!(i64, i64, i64);

struct ModTwo {
    n: usize,
}

impl CustomPartitioner for ModTwo {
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

impl NamedPartitioner for ModTwo {
    const NAME: &'static str = "kinds_mod_two";

    fn create(n: usize) -> Self {
        ModTwo { n }
    }
}

atomic_compute::register_partitioner!(ModTwo);

#[task]
fn kinds_self_key(x: i64) -> (i64, i64) {
    (x, x)
}

#[task]
fn kinds_add(a: i32, b: i32) -> i32 {
    a + b
}

/// Local mode shares process-wide shuffle state, so the tests take turns on one context.
fn context() -> (MutexGuard<'static, ()>, Arc<Context>) {
    static LOCK: Mutex<()> = Mutex::new(());
    static CONTEXT: OnceLock<Arc<Context>> = OnceLock::new();
    let guard = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let ctx = CONTEXT
        .get_or_init(|| Context::local().expect("local context"))
        .clone();
    (guard, ctx)
}

fn pairs(ctx: &Arc<Context>, rows: &[(i64, i64)]) -> TypedRdd<(i64, i64)> {
    ctx.parallelize_typed(rows.to_vec(), 3)
}

fn kind_of<T: atomic_data::data::Data + Clone>(rdd: &TypedRdd<T>) -> Option<ReduceKind> {
    rdd.inner().shuffle_reduce_stage().map(|stage| stage.kind)
}

fn sorted<T: Ord>(mut rows: Vec<T>) -> Vec<T> {
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_partition_keeps_rows() {
    let (_guard, ctx) = context();
    let rdd =
        pairs(&ctx, &[(1, 10), (1, 20), (2, 30), (3, 40)]).partition_by_named(ModTwo { n: 2 });
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Passthrough));
    assert_eq!(
        sorted(rdd.collect().unwrap()),
        vec![(1, 10), (1, 20), (2, 30), (3, 40)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_partition_places_keys() {
    let (_guard, ctx) = context();
    let parts = pairs(&ctx, &[(0, 1), (1, 2), (2, 3), (3, 4)])
        .partition_by_named(ModTwo { n: 2 })
        .collect_partitions()
        .unwrap();
    let keys: Vec<Vec<i64>> = parts
        .into_iter()
        .map(|rows| sorted(rows.into_iter().map(|(k, _)| k).collect()))
        .collect();
    assert_eq!(keys, vec![vec![0, 2], vec![1, 3]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_values_only() {
    let (_guard, ctx) = context();
    let rdd = ctx
        .parallelize_typed(vec![3i64, 1, 2, 5, 4, 2], 3)
        .sort_by_task(KindsSelfKey, false);
    assert_eq!(
        kind_of(&rdd),
        Some(ReduceKind::Sort {
            ascending: false,
            values_only: true
        })
    );
    assert_eq!(rdd.collect().unwrap(), vec![5, 4, 3, 2, 2, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_by_key() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, &[(5, 1), (2, 2), (9, 3), (2, 4), (7, 5)]).sort_by_key(true);
    assert_eq!(
        kind_of(&rdd),
        Some(ReduceKind::Sort {
            ascending: true,
            values_only: false
        })
    );
    let keys: Vec<i64> = rdd.collect().unwrap().into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![2, 2, 5, 7, 9]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_unregistered() {
    let (_guard, ctx) = context();
    let rows = vec![(5i64, 1i32), (2, 2), (9, 3), (7, 4)];
    let rdd = ctx.parallelize_typed(rows, 3).sort_by_key(true);
    assert_eq!(kind_of(&rdd), None);
    let keys: Vec<i64> = rdd.collect().unwrap().into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, vec![2, 5, 7, 9]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_empty() {
    let (_guard, ctx) = context();
    let rdd = ctx
        .parallelize_typed(Vec::<i64>::new(), 3)
        .sort_by_task(KindsSelfKey, true);
    assert_eq!(rdd.collect().unwrap(), Vec::<i64>::new());
}

const LEFT: &[(i64, i64)] = &[(1, 1), (2, 2), (2, 3), (4, 4)];
const RIGHT: &[(i64, i64)] = &[(2, 20), (3, 30), (4, 40), (4, 41)];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_inner_join() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).join(pairs(&ctx, RIGHT));
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Join(JoinKind::Inner)));
    assert_eq!(
        sorted(rdd.collect().unwrap()),
        vec![(2, (2, 20)), (2, (3, 20)), (4, (4, 40)), (4, (4, 41))]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_left_join() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).left_outer_join(pairs(&ctx, RIGHT));
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Join(JoinKind::LeftOuter)));
    assert_eq!(
        sorted(rdd.collect().unwrap()),
        vec![
            (1, (1, None)),
            (2, (2, Some(20))),
            (2, (3, Some(20))),
            (4, (4, Some(40))),
            (4, (4, Some(41)))
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_right_join() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).right_outer_join(pairs(&ctx, RIGHT));
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Join(JoinKind::RightOuter)));
    assert_eq!(
        sorted(rdd.collect().unwrap()),
        vec![
            (2, (Some(2), 20)),
            (2, (Some(3), 20)),
            (3, (None, 30)),
            (4, (Some(4), 40)),
            (4, (Some(4), 41))
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_full_join() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).full_outer_join(pairs(&ctx, RIGHT));
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Join(JoinKind::FullOuter)));
    assert_eq!(
        sorted(rdd.collect().unwrap()),
        vec![
            (1, (Some(1), None)),
            (2, (Some(2), Some(20))),
            (2, (Some(3), Some(20))),
            (3, (None, Some(30))),
            (4, (Some(4), Some(40))),
            (4, (Some(4), Some(41)))
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cogroup_rows() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).cogroup(pairs(&ctx, RIGHT));
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Join(JoinKind::CoGroup)));
    let mut rows = rdd.collect().unwrap();
    for (_, vs, ws) in &mut rows {
        vs.sort();
        ws.sort();
    }
    assert_eq!(
        sorted(rows),
        vec![
            (1, vec![1], vec![]),
            (2, vec![2, 3], vec![20]),
            (3, vec![], vec![30]),
            (4, vec![4], vec![40, 41])
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_subtract_keys() {
    let (_guard, ctx) = context();
    let rdd = pairs(&ctx, LEFT).subtract_by_key(pairs(&ctx, RIGHT));
    assert_eq!(
        kind_of(&rdd),
        Some(ReduceKind::Join(JoinKind::SubtractRows))
    );
    assert_eq!(sorted(rdd.collect().unwrap()), vec![(1, 1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_distinct_stage() {
    let (_guard, ctx) = context();
    let rdd = ctx
        .parallelize_typed(vec![3i64, 1, 3, 2, 1, 1], 3)
        .distinct();
    assert_eq!(kind_of(&rdd), Some(ReduceKind::Keys));
    assert_eq!(sorted(rdd.collect().unwrap()), vec![1, 2, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_subtract_elements() {
    let (_guard, ctx) = context();
    let left = ctx.parallelize_typed(vec![1i64, 1, 2, 3, 3], 2);
    let rdd = left
        .subtract(ctx.parallelize_typed(vec![3i64, 8], 2))
        .unwrap();
    assert_eq!(
        kind_of(&rdd),
        Some(ReduceKind::Join(JoinKind::SubtractKeys))
    );
    assert_eq!(sorted(rdd.collect().unwrap()), vec![1, 1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_intersect_elements() {
    let (_guard, ctx) = context();
    let left = ctx.parallelize_typed(vec![1i64, 1, 2, 3, 3], 2);
    let rdd = left
        .intersection(ctx.parallelize_typed(vec![1i64, 3, 9], 2))
        .unwrap();
    assert_eq!(
        kind_of(&rdd),
        Some(ReduceKind::Join(JoinKind::IntersectKeys))
    );
    assert_eq!(sorted(rdd.collect().unwrap()), vec![1, 1, 3, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_count_values() {
    let (_guard, ctx) = context();
    let counts = ctx
        .parallelize_typed(vec![4i64, 4, 5, 4, 6, 5], 3)
        .count_by_value()
        .unwrap();
    assert_eq!(
        sorted(counts.into_iter().collect::<Vec<_>>()),
        vec![(4, 3), (5, 2), (6, 1)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_join_unregistered() {
    let (_guard, ctx) = context();
    let left = ctx.parallelize_typed(vec![(1i64, 1i32), (2, 2)], 2);
    let right = ctx.parallelize_typed(vec![(2i64, 20i32), (3, 30)], 2);
    let rdd = left.join(right);
    assert_eq!(kind_of(&rdd), None);
    assert_eq!(rdd.collect().unwrap(), vec![(2, (2, 20))]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_closure_reducer() {
    let (_guard, ctx) = context();
    let rdd = ctx
        .parallelize_typed(vec![(1i64, 1i32), (1, 2), (2, 5)], 2)
        .combine_by_key(|v| v, |c, v| c + v, |a, b| a + b, 2);
    assert_eq!(kind_of(&rdd), None);
    assert_eq!(sorted(rdd.collect().unwrap()), vec![(1, 3), (2, 5)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_merge_stage() {
    let (_guard, ctx) = context();
    let rdd = ctx
        .parallelize_typed(vec![(1i64, 1i32), (1, 2), (2, 5)], 2)
        .reduce_by_key_task(KindsAdd);
    assert!(matches!(kind_of(&rdd), Some(ReduceKind::Merge { .. })));
    assert_eq!(sorted(rdd.collect().unwrap()), vec![(1, 3), (2, 5)]);
}
