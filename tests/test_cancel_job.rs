//! `Context::cancel_job`: a running job's caller gets a cancellation error, and the context
//! stays usable for the next job.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_compute::task;
use std::time::{Duration, Instant};

#[task]
fn slow_add(a: i32, b: i32) -> i32 {
    std::thread::sleep(Duration::from_millis(1500));
    a + b
}

#[task]
fn double(x: i32) -> i32 {
    x * 2
}

fn wait_for_job(ctx: &Context) -> usize {
    let started = Instant::now();
    loop {
        if let Some(run_id) = ctx.active_jobs().first().copied() {
            return run_id;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "no job became active"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cancel_running() {
    let ctx = Context::local().unwrap();
    let job_ctx = ctx.clone();
    let job = std::thread::spawn(move || {
        job_ctx
            .parallelize_typed(vec![1i32, 2, 3, 4, 5, 6, 7, 8], 4)
            .reduce_task(SlowAdd)
    });

    let run_id = wait_for_job(&ctx);
    let started = Instant::now();
    ctx.cancel_job(run_id).unwrap();

    let outcome = job.join().unwrap();
    let message = outcome
        .expect_err("a cancelled job must not return rows")
        .to_string();
    assert!(message.to_lowercase().contains("cancel"), "{message}");
    assert!(
        started.elapsed() < Duration::from_millis(1400),
        "cancel did not return before the tasks finished"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cancel_unknown() {
    let ctx = Context::local().unwrap();
    assert!(ctx.cancel_job(987_654).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_usable_after_cancel() {
    let ctx = Context::local().unwrap();
    let job_ctx = ctx.clone();
    let job = std::thread::spawn(move || {
        job_ctx
            .parallelize_typed(vec![1i32, 2, 3, 4], 2)
            .reduce_task(SlowAdd)
    });
    let run_id = wait_for_job(&ctx);
    ctx.cancel_job(run_id).unwrap();
    assert!(job.join().unwrap().is_err());

    let rows = ctx
        .parallelize_typed(vec![1i32, 2, 3], 2)
        .map_task(Double)
        .collect()
        .unwrap();
    assert_eq!(rows, vec![2, 4, 6]);
}
