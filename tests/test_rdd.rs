// `task_fn!(|x| -> T { .. })` requires block bodies (return-typed closures);
// clippy's unused_braces is a false positive on these macro inputs.
#![allow(unused_braces)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::{context::Context, task, task_fn};
use std::sync::Arc;

fn ctx() -> Arc<Context> {
    Context::local().unwrap()
}

#[tokio::test]
async fn test_parallelize_and_collect() {
    let ctx = ctx();
    let data = vec![1i32, 2, 3, 4];
    let result = ctx.parallelize_typed(data.clone(), 2).collect().unwrap();
    assert_eq!(result, data);
}

/// Even split: each partition holds the half-open index range `[i*len/n, (i+1)*len/n)`.
#[tokio::test]
async fn test_slice_even() {
    let ctx = ctx();
    let parts = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4], 2)
        .collect_partitions()
        .unwrap();
    assert_eq!(parts, vec![vec![1, 2], vec![3, 4]]);
}

/// Uneven split: the remainder lands in the later partitions, sizes differ by at most one.
#[tokio::test]
async fn test_slice_uneven() {
    let ctx = ctx();
    let parts = ctx
        .parallelize_typed(vec![1i32, 2, 3], 2)
        .collect_partitions()
        .unwrap();
    assert_eq!(parts, vec![vec![1], vec![2, 3]]);
}

/// More partitions than elements: the requested count is honored with empty partitions,
/// matching the contiguous-slice layout of `parallelize`. `[4,5]` over 5 slices → `[[],[],[4],[],[5]]`.
#[tokio::test]
async fn test_slice_sparse_partitions() {
    let ctx = ctx();
    let parts = ctx
        .parallelize_typed(vec![4i32, 5], 5)
        .collect_partitions()
        .unwrap();
    assert_eq!(
        parts,
        vec![vec![], vec![], vec![4], vec![], vec![5]],
        "num_slices must be honored exactly, padding with empty partitions"
    );
    assert_eq!(parts.len(), 5);
}

/// A single slice keeps everything in one partition.
#[tokio::test]
async fn test_slice_single() {
    let ctx = ctx();
    let parts = ctx
        .parallelize_typed(vec![1i32, 2, 3], 1)
        .collect_partitions()
        .unwrap();
    assert_eq!(parts, vec![vec![1, 2, 3]]);
}

#[tokio::test]
async fn test_map_task() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4], 2)
        .map_task(task_fn!(|x: i32| -> i32 { x * 2 }))
        .collect()
        .unwrap();
    assert_eq!(result, vec![2, 4, 6, 8]);
}

#[tokio::test]
async fn test_filter_task() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4, 5], 2)
        .filter_task(task_fn!(|x: i32| -> bool { x % 2 == 0 }))
        .collect()
        .unwrap();
    assert_eq!(result, vec![2, 4]);
}

#[tokio::test]
async fn test_flat_map_task() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![1i32, 2, 3], 2)
        .flat_map_task(task_fn!(|x: i32| -> Vec<i32> { vec![x, x * 10] }))
        .collect()
        .unwrap();
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
}

#[tokio::test]
async fn test_fold_task() {
    let ctx = ctx();
    let sum = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4, 5], 2)
        .fold_task(0i32, task_fn!(|a: i32, b: i32| a + b))
        .unwrap();
    assert_eq!(sum, 15);
}

#[tokio::test]
async fn test_reduce_task() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4, 5], 2)
        .reduce_task(task_fn!(|a: i32, b: i32| a + b))
        .unwrap();
    assert_eq!(result, Some(15));
}

#[tokio::test]
async fn test_count() {
    let ctx = ctx();
    let n = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4, 5, 6], 3)
        .count()
        .unwrap();
    assert_eq!(n, 6);
}

#[tokio::test]
async fn test_take() {
    let ctx = ctx();
    let taken = ctx
        .parallelize_typed(vec![1i32, 2, 3, 4, 5, 6], 3)
        .take(3)
        .unwrap();
    assert_eq!(taken.len(), 3);
}

#[tokio::test]
async fn test_take_overflow() {
    let ctx = ctx();
    let taken = ctx.parallelize_typed(vec![1i32, 2, 3], 2).take(10).unwrap();
    assert_eq!(taken.len(), 3);
}

#[tokio::test]
async fn test_count_by_value() {
    let ctx = ctx();
    let counts = ctx
        .parallelize_typed(vec![1i32, 2, 1, 3, 2, 3, 3], 2)
        .count_by_value()
        .unwrap();
    assert_eq!(counts[&1], 2);
    assert_eq!(counts[&2], 2);
    assert_eq!(counts[&3], 3);
}

#[tokio::test]
async fn test_map_filter_fold() {
    // double → keep positives → sum, all via task pipeline
    #[task]
    fn double_i32(x: i32) -> i32 {
        x * 2
    }
    #[task]
    fn is_positive(x: i32) -> bool {
        x > 0
    }

    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![-2i32, -1, 0, 1, 2, 3], 2)
        .map_task(DoubleI32)
        .filter_task(IsPositive)
        .fold_task(0i32, task_fn!(|a: i32, b: i32| a + b))
        .unwrap();
    assert_eq!(result, 2 + 4 + 6);
}

#[tokio::test]
async fn test_empty_rdd() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(Vec::<i32>::new(), 2)
        .collect()
        .unwrap();
    assert!(result.is_empty());
}

#[tokio::test]
async fn test_single_partition() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![10i32, 20, 30], 1)
        .map_task(task_fn!(|x: i32| -> i32 { x + 1 }))
        .collect()
        .unwrap();
    assert_eq!(result, vec![11, 21, 31]);
}

#[tokio::test]
async fn test_sparse_partitions() {
    let ctx = ctx();
    let result = ctx
        .parallelize_typed(vec![1i32, 2], 8)
        .map_task(task_fn!(|x: i32| -> i32 { x * 3 }))
        .collect()
        .unwrap();
    let mut sorted = result;
    sorted.sort();
    assert_eq!(sorted, vec![3, 6]);
}
