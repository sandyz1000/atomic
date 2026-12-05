//! Scenario: a tight loop of tiny jobs with no pacing.
//!
//! Every job opens connections to the workers (task dispatch, shuffle fetch, tracker
//! lookups), so an engine that dials per request leaves one socket in `TIME_WAIT` each and
//! eventually runs out of ephemeral ports. The driver checks every result and reports how
//! many workers it still dispatches to at the end.
//!
//! Expected output: `{"jobs":N,"wrong":0,"workers_before":W,"workers_after":W}`.

use atomic_compute::context::Context;
use atomic_compute::task;
use std::error::Error;
use std::sync::Arc;

/// Jobs to run; override with `ATOMIC_UNPACED_JOBS`.
const DEFAULT_JOBS: usize = 1500;

/// Every `SHUFFLE_EVERY`-th job also runs a shuffle, which fetches from every worker.
const SHUFFLE_EVERY: usize = 10;

#[task]
fn unpaced_add_one(x: i64) -> i64 {
    x + 1
}

#[task]
fn unpaced_sum(a: i64, b: i64) -> i64 {
    a + b
}

fn jobs() -> usize {
    std::env::var("ATOMIC_UNPACED_JOBS")
        .ok()
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(DEFAULT_JOBS)
}

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let jobs = jobs();
    let workers_before = ctx.registered_workers().len();
    let mut wrong = 0_usize;

    for job in 0..jobs {
        let base = job as i64;
        let rows: Vec<i64> = (0..8).map(|i| base + i).collect();
        let mut got = ctx
            .parallelize_typed(rows.clone(), 2)
            .map_task(UnpacedAddOne)
            .collect()?;
        got.sort_unstable();
        let expected: Vec<i64> = rows.iter().map(|x| x + 1).collect();
        if got != expected {
            wrong += 1;
        }

        if job % SHUFFLE_EVERY == 0 {
            let pairs: Vec<(i64, i64)> = (0..12).map(|i| (i % 3, base + i)).collect();
            let mut sums = ctx
                .parallelize_typed(pairs.clone(), 3)
                .reduce_by_key_task(UnpacedSum)
                .collect()?;
            sums.sort_unstable();
            let mut expected: Vec<(i64, i64)> = (0..3)
                .map(|key| {
                    let total = pairs.iter().filter(|p| p.0 == key).map(|p| p.1).sum();
                    (key, total)
                })
                .collect();
            expected.sort_unstable();
            if sums != expected {
                wrong += 1;
            }
        }
    }

    println!(
        "{}",
        serde_json::json!({
            "jobs": jobs,
            "wrong": wrong,
            "workers_before": workers_before,
            "workers_after": ctx.registered_workers().len(),
        })
    );
    Ok(())
}
