//! Scenario: four chained shuffles, one worker dies at a stage boundary the test picks.
//!
//! The pipeline carries a kill step after every stage. The driver is told the boundary
//! (`ATOMIC_CHAIN_KILL_AT`, 0 inside the first map stage up to 4 inside the final stage) and a
//! marker path (`ATOMIC_CHAIN_KILL_MARKER`); the first task to reach that boundary creates the
//! marker and aborts its worker process, which takes the map outputs the worker held with it.
//!
//! The driver prints `{rows, stats, lost_servers, decoded_bytes, encoded_bytes}`. `stats` is the
//! scheduler's per-shuffle count of map tasks, dispatches and recoveries; the test reads it to
//! check that only the lost map tasks reran.

use atomic_compute::context::Context;
use atomic_compute::task;
use atomic_compute::task_traits::UnaryTask;
use atomic_data::shuffle::traffic;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;

atomic_compute::register_shuffle_map!(u32, i64);

/// Rows and partitions of the scenario: four shuffles over twelve map partitions.
pub const KILL_ROWS: i64 = 2400;
pub const KILL_PARTITIONS: usize = 12;

/// The boundary a worker dies at: 0 inside the first map stage, 1 to 3 inside the map stage
/// that follows the first to third shuffle, 4 inside the final stage.
pub const KILL_AT_ENV: &str = "ATOMIC_CHAIN_KILL_AT";
/// Marker file the first task to reach the boundary creates before it takes its worker down.
pub const KILL_MARKER_ENV: &str = "ATOMIC_CHAIN_KILL_MARKER";

#[task]
fn kill_key_96(x: i64) -> (u32, i64) {
    ((x % 96) as u32, x)
}

#[task]
fn kill_regroup_48(kv: (u32, i64)) -> (u32, i64) {
    (kv.0 % 48, kv.1)
}

#[task]
fn kill_regroup_24(kv: (u32, i64)) -> (u32, i64) {
    (kv.0 % 24, kv.1)
}

#[task]
fn kill_regroup_12(kv: (u32, i64)) -> (u32, i64) {
    (kv.0 % 12, kv.1)
}

#[task]
fn kill_add(a: i64, b: i64) -> i64 {
    a + b
}

/// The identity, except at the boundary the driver chose: the first task to get there creates
/// the marker file and takes its worker down, as a crash would.
fn kill_here(boundary: u32, target: u32, marker: String) -> impl UnaryTask<(u32, i64), (u32, i64)> {
    atomic_compute::task_fn!([boundary: u32, target: u32, marker: String] |kv: (u32, i64)| -> (u32, i64) {
        if boundary == target
            && std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&marker)
                .is_ok()
        {
            std::process::abort();
        }
        kv
    })
}

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let target: u32 = std::env::var(KILL_AT_ENV)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(u32::MAX);
    let marker = std::env::var(KILL_MARKER_ENV).unwrap_or_default();
    let before = traffic::snapshot();
    let rows = ctx
        .parallelize_typed((0..KILL_ROWS).collect::<Vec<i64>>(), KILL_PARTITIONS)
        .map_task(KillKey96)
        .map_task(kill_here(0, target, marker.clone()))
        .reduce_by_key_task(KillAdd)
        .map_task(KillRegroup48)
        .map_task(kill_here(1, target, marker.clone()))
        .reduce_by_key_task(KillAdd)
        .map_task(KillRegroup24)
        .map_task(kill_here(2, target, marker.clone()))
        .reduce_by_key_task(KillAdd)
        .map_task(KillRegroup12)
        .map_task(kill_here(3, target, marker.clone()))
        .reduce_by_key_task(KillAdd)
        .map_task(kill_here(4, target, marker))
        .collect()?;
    let spent = traffic::snapshot().since(before);
    let sums: BTreeMap<String, i64> = rows.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    let stats: Vec<serde_json::Value> = ctx
        .map_stage_stats()
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "shuffle_id": s.shuffle_id,
                "map_tasks": s.map_tasks,
                "executions": s.executions,
                "recoveries": s.recoveries,
                "stage_retries": s.stage_retries,
            })
        })
        .collect();
    println!(
        "{}",
        serde_json::json!({
            "rows": sums,
            "stats": stats,
            "lost_servers": ctx.lost_map_servers(),
            "decoded_bytes": spent.decoded,
            "encoded_bytes": spent.encoded,
        })
    );
    Ok(())
}
