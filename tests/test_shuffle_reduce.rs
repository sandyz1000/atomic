//! Reduce-side shuffle behavior in local mode: the reduce stage runs as `ShuffleReduce` tasks,
//! empty partitions reduce to nothing, and a coalesce after a shuffle reads its parent.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::task;
use std::sync::Arc;

atomic_compute::register_shuffle_map!(String, i32);

#[task]
fn add_i32(a: i32, b: i32) -> i32 {
    a + b
}

fn ctx() -> Arc<Context> {
    Context::local().unwrap()
}

fn pairs(ctx: &Arc<Context>) -> atomic_compute::rdd::typed::TypedRdd<(String, i32)> {
    ctx.parallelize_typed(
        vec![
            ("a".to_string(), 1i32),
            ("b".to_string(), 2),
            ("a".to_string(), 3),
            ("b".to_string(), 4),
            ("c".to_string(), 5),
        ],
        3,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_empty_parts() {
    let sum = ctx()
        .parallelize_typed(vec![1i32, 2, 3], 6)
        .reduce_task(AddI32)
        .unwrap();
    assert_eq!(sum, Some(6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_all_empty() {
    let sum = ctx()
        .parallelize_typed(Vec::<i32>::new(), 3)
        .reduce_task(AddI32)
        .unwrap();
    assert_eq!(sum, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_coalesce_after_shuffle() {
    let mut rows = pairs(&ctx())
        .reduce_by_key_task(AddI32)
        .coalesce(1, false)
        .collect()
        .unwrap();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            ("a".to_string(), 4),
            ("b".to_string(), 6),
            ("c".to_string(), 5)
        ]
    );
}
