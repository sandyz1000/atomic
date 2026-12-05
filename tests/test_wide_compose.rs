//! Narrow transforms applied after a shuffle must still see the shuffle's output.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;

atomic_compute::register_shuffle_map!(i32, ());

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cartesian_shuffled() {
    let ctx = Context::local().unwrap();
    let unique = ctx.parallelize_typed(vec![1, 2, 2, 3, 1], 2).distinct();
    let mut rows = unique
        .cartesian(ctx.parallelize_typed(vec![10], 1))
        .collect()
        .unwrap();
    rows.sort();
    assert_eq!(rows, vec![(1, 10), (2, 10), (3, 10)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cartesian_right() {
    let ctx = Context::local().unwrap();
    let unique = ctx.parallelize_typed(vec![4, 4, 5], 2).distinct();
    let mut rows = ctx
        .parallelize_typed(vec![1], 1)
        .cartesian(unique)
        .collect()
        .unwrap();
    rows.sort();
    assert_eq!(rows, vec![(1, 4), (1, 5)]);
}
