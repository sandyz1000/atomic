//! Typed errors instead of panics for bad inputs to shuffle-building transforms.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::env::Config;

fn ctx() -> std::sync::Arc<Context> {
    Context::new_with_config(Config::local()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_zero_partitions() {
    let ctx = ctx();
    let rows = ctx.parallelize_typed(vec![(2i32, 1i32), (1, 2)], 2);
    let err = rows.sort_by_key_range(0, true).collect().unwrap_err();
    assert!(err.to_string().contains("at least one partition"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_range_sorted() {
    let ctx = ctx();
    let rows = ctx.parallelize_typed(vec![(3i32, 1i32), (1, 2), (2, 3)], 2);
    let sorted = rows.sort_by_key_range(2, true).collect().unwrap();
    assert_eq!(sorted, vec![(1, 2), (2, 3), (3, 1)]);
}

/// A shuffle over a type the binary never registered fails the action with the instruction,
/// instead of panicking while the plan is built.
#[tokio::test(flavor = "multi_thread")]
async fn test_unregistered_shuffle() {
    let ctx = ctx();
    let rows = ctx.parallelize_typed(vec![(1u16, 2u16), (1, 3)], 2);
    let err = rows.reduce_by_key(|a, b| a + b).collect().unwrap_err();
    assert!(err.to_string().contains("register_shuffle_map!"), "{err}");
}
