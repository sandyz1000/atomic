//! A `_task` step must not touch its source until an action runs it, and a source that
//! cannot be read must surface as an error from that action, not a panic at the call site.
//!
//! The context is a distributed driver talking to a scripted `FakeWorker`; no task ever
//! reaches the worker because the failure happens while the driver encodes the source.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::env::Config;
use atomic_compute::rdd::TypedRdd;
use atomic_compute::rdd::checkpoint::{CheckpointRdd, CheckpointStore};
use atomic_compute::task;
use atomic_simtest::{Behavior, FakeWorker};
use std::net::Ipv4Addr;
use std::sync::{Arc, OnceLock};

#[task]
fn double_it(x: i32) -> i32 {
    x * 2
}

#[task]
fn keep_even(x: i32) -> bool {
    x % 2 == 0
}

#[task]
fn mirror(x: i32) -> Vec<i32> {
    vec![x, x]
}

#[task]
fn reverse_all(rows: Vec<i32>) -> Vec<i32> {
    rows.into_iter().rev().collect()
}

struct Fixture {
    ctx: Arc<Context>,
    _worker: FakeWorker,
}

/// One driver context for the whole binary: a process holds a single set of shuffle state.
fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let worker = runtime
            .block_on(FakeWorker::spawn(Behavior::succeed()))
            .expect("fake worker");
        let mut config = Config::distributed_driver(Ipv4Addr::LOCALHOST, vec![worker.addr()]);
        // The scripted worker advertises no registry fingerprint; this test is about
        // encode-time errors, not fingerprint checks.
        config.allow_unversioned_workers = true;
        let ctx = Context::new_with_config(config).expect("driver context");
        // The worker's listener lives on this runtime, which must outlive every test.
        std::mem::forget(runtime);
        Fixture {
            ctx,
            _worker: worker,
        }
    })
}

/// An RDD whose partitions are checkpoint files that do not exist: every read fails.
fn unreadable(ctx: &Arc<Context>) -> TypedRdd<i32> {
    let store = CheckpointStore::from_uri("/nonexistent/atomic-staged-errors");
    let rdd = CheckpointRdd::<i32>::new(ctx.new_rdd_id(), store, 2);
    TypedRdd::new(Arc::new(rdd), ctx.clone())
}

#[test]
fn test_map_lazy() {
    let f = fixture();
    let staged = unreadable(&f.ctx).map_task(DoubleIt);
    assert!(staged.collect().is_err());
}

#[test]
fn test_filter_lazy() {
    let f = fixture();
    let staged = unreadable(&f.ctx).filter_task(KeepEven);
    assert!(staged.collect().is_err());
}

#[test]
fn test_flat_map_lazy() {
    let f = fixture();
    let staged = unreadable(&f.ctx).flat_map_task(Mirror);
    assert!(staged.count().is_err());
}

#[test]
fn test_partitions_lazy() {
    let f = fixture();
    let staged = unreadable(&f.ctx).map_partitions_task(ReverseAll);
    assert!(staged.collect().is_err());
}

#[test]
fn test_chain_lazy() {
    let f = fixture();
    let staged = unreadable(&f.ctx).map_task(DoubleIt).filter_task(KeepEven);
    assert!(staged.take(1).is_err());
}

#[test]
fn test_transform_error() {
    let f = fixture();
    let staged = unreadable(&f.ctx).map_task(DoubleIt);
    let keyed = staged.key_by(|x: &i32| *x);
    assert!(keyed.collect().is_err());
}
