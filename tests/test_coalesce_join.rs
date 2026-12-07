//! R9: adaptive shuffle coalescing must not misalign the two sides of a join.
//!
//! Coalescing sizes each shuffle on its own bytes, so a large and a small side coalesce to
//! different partition counts; `CoGroupedRdd` merges its parents by partition index and would
//! pair unrelated buckets.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::env::Config;

atomic_compute::register_shuffle_map!(i32, i64);
atomic_compute::register_shuffle_map!(i32, i32);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_join_sides_aligned() {
    let mut config = Config::local();
    config.coalesce_shuffle_threshold_bytes = 400_000;
    let ctx = Context::new_with_config(config).unwrap();

    let big: Vec<(i32, i64)> = (0..6000).map(|i| (i % 500, i64::from(i))).collect();
    let small: Vec<(i32, i32)> = (0..500).step_by(7).map(|k| (k, k * 10)).collect();
    let expected_matches = small.len() * (6000 / 500);

    let joined = ctx
        .parallelize_typed(big, 8)
        .join(ctx.parallelize_typed(small, 8));

    // `run_job` runs the shuffle-map stages inside the scheduler, which is where coalescing
    // is decided.
    let per_partition: Vec<usize> = ctx.run_job(joined.into_rdd(), |rows| rows.count()).unwrap();

    assert_eq!(per_partition.iter().sum::<usize>(), expected_matches);
}
