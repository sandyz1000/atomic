//! Many local jobs from one long-lived caller must neither stall nor leak descriptors.
//!
//! The differential test runs thousands of generated pipelines from a single `#[tokio::test]`
//! body. Past roughly 850 of them it used to stall with a busy CPU and no progress: the
//! scheduler polls a job's event loop with `futures::executor::block_on` inside the test's
//! own Tokio `block_on`, and Tokio's per-poll operation budget, which only that outer
//! `block_on` refreshes, ran out, so every timer and join handle inside the loop answered
//! `Pending` and woke itself at once. A second failure showed at the same scale: each
//! shuffle fetch dialed a new connection and the ephemeral ports ran out.
//!
//! The job loop runs on a helper thread under a deadline, so a stall fails the test rather
//! than hanging the run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::mpsc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_compute::task;

atomic_compute::register_shuffle_map!(i64, i64);

#[task]
fn stall_add_one(x: i64) -> i64 {
    x + 1
}

#[task]
fn stall_sum(a: i64, b: i64) -> i64 {
    a.wrapping_add(b)
}

/// Descriptors this process has open, or `None` where they cannot be listed.
fn open_fds() -> Option<usize> {
    ["/proc/self/fd", "/dev/fd"]
        .iter()
        .find_map(|dir| std::fs::read_dir(dir).ok())
        .map(|entries| entries.count())
}

/// What a run of jobs observed.
struct Outcome {
    wrong: usize,
    /// Descriptors open after the first tenth of the jobs, once connections and servers
    /// have been set up, and after the last job.
    fds_warm: Option<usize>,
    fds_end: Option<usize>,
}

/// Runs `jobs` small jobs, one in four with a shuffle, from inside a single poll of a Tokio
/// `block_on`.
fn run_jobs(jobs: usize) -> Outcome {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let ctx = Context::local().expect("local context");
    runtime.block_on(async move {
        let mut wrong = 0;
        let mut fds_warm = None;
        for job in 0..jobs {
            if job == jobs / 10 {
                fds_warm = open_fds();
            }
            let base = job as i64;
            let rows: Vec<i64> = (0..6).map(|i| base + i).collect();
            let mut got = ctx
                .parallelize_typed(rows.clone(), 2)
                .map_task(StallAddOne)
                .collect()
                .expect("map job");
            got.sort_unstable();
            if got != rows.iter().map(|x| x + 1).collect::<Vec<_>>() {
                wrong += 1;
            }
            if job % 4 == 0 {
                let pairs: Vec<(i64, i64)> = (0..9).map(|i| (i % 3, base + i)).collect();
                let mut sums = ctx
                    .parallelize_typed(pairs.clone(), 3)
                    .reduce_by_key_task(StallSum)
                    .collect()
                    .expect("shuffle job");
                sums.sort_unstable();
                let expected: Vec<(i64, i64)> = (0..3)
                    .map(|key| {
                        let total = pairs.iter().filter(|p| p.0 == key).map(|p| p.1).sum();
                        (key, total)
                    })
                    .collect();
                if sums != expected {
                    wrong += 1;
                }
            }
        }
        Outcome {
            wrong,
            fds_warm,
            fds_end: open_fds(),
        }
    })
}

#[test]
fn test_jobs_no_stall() {
    const JOBS: usize = 2000;
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(run_jobs(JOBS));
    });
    let outcome = finished
        .recv_timeout(Duration::from_secs(90))
        .unwrap_or_else(|_| panic!("{JOBS} local jobs stalled: no result within 90 s"));
    assert_eq!(outcome.wrong, 0, "jobs returned wrong answers");

    if let (Some(warm), Some(end)) = (outcome.fds_warm, outcome.fds_end) {
        assert!(
            end <= warm + 16,
            "descriptors grew from {warm} to {end} over {JOBS} jobs"
        );
    }
}
