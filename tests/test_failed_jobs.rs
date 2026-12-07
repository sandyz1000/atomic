//! A transform that runs a job while it is built must not turn that job's failure into an
//! empty result: the first action over the returned RDD reports the error.
//!
//! Every input here is a checkpoint whose files do not exist, so any read of it fails.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use atomic_compute::rdd::checkpoint::{CheckpointRdd, CheckpointStore};
use std::sync::Arc;

type Pairs = TypedRdd<(i32, i32)>;

fn unreadable(ctx: &Arc<Context>) -> Pairs {
    let store = CheckpointStore::from_uri("/nonexistent/atomic-failed-jobs");
    let rdd = CheckpointRdd::<(i32, i32)>::new(ctx.new_rdd_id(), store, 2);
    TypedRdd::new(Arc::new(rdd), ctx.clone())
}

fn readable(ctx: &Arc<Context>) -> Pairs {
    ctx.parallelize_typed(vec![(1, 10), (2, 20)], 2)
}

#[test]
fn test_join_left() {
    let ctx = Context::local().unwrap();
    let joined = unreadable(&ctx).join_local(readable(&ctx));
    assert!(joined.collect().is_err());
}

#[test]
fn test_join_right() {
    let ctx = Context::local().unwrap();
    let joined = readable(&ctx).join_local(unreadable(&ctx));
    assert!(joined.collect().is_err());
}

#[test]
fn test_outer_left() {
    let ctx = Context::local().unwrap();
    let joined = unreadable(&ctx).left_outer_join_local(readable(&ctx));
    assert!(joined.collect().is_err());
}

#[test]
fn test_outer_right() {
    let ctx = Context::local().unwrap();
    let joined = readable(&ctx).left_outer_join_local(unreadable(&ctx));
    assert!(joined.collect().is_err());
}

#[test]
fn test_subtract_other() {
    let ctx = Context::local().unwrap();
    let rest = readable(&ctx).subtract_by_key(unreadable(&ctx));
    assert!(rest.collect().is_err());
}

#[test]
fn test_sort_source() {
    let ctx = Context::local().unwrap();
    let sorted = unreadable(&ctx).sort_by_key(true);
    assert!(sorted.collect().is_err());
}

#[test]
fn test_sort_range() {
    let ctx = Context::local().unwrap();
    let sorted = unreadable(&ctx).sort_by_key_range(2, true);
    assert!(sorted.collect().is_err());
}

#[test]
fn test_readable_still_works() {
    let ctx = Context::local().unwrap();
    let joined = readable(&ctx).join_local(readable(&ctx));
    let mut rows = joined.collect().unwrap();
    rows.sort();
    assert_eq!(rows, vec![(1, (10, 10)), (2, (20, 20))]);
}
