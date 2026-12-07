//! Scenario: `reduce_by_key_task` -> `map_task` -> `join` -> `map_task` -> `sort_by_task`,
//! then `collect`: four reduce kinds over five shuffles (the join reads two), with `_task`
//! steps between them.
//!
//! Every stage of the chain runs on workers. The driver prints the sorted rows and the bytes
//! of shuffle data it decoded and encoded while the job ran: a chain that bypasses the driver
//! leaves both at zero. `sampled_bytes` is the sampled keys that size the sort's partitions,
//! metadata that the counters leave out of the total.

use atomic_compute::context::Context;
use atomic_compute::task;
use atomic_data::shuffle::traffic;
use std::error::Error;
use std::sync::Arc;

atomic_compute::register_shuffle_map!(u32, i64);
atomic_compute::register_sort_shuffle_map!(i64, i64);
atomic_compute::register_join!(u32, i64, i64);

/// Rows of the left side and keys of both sides.
pub const MIXED_ROWS: i64 = 640;
pub const MIXED_KEYS: i64 = 16;

#[task]
fn mixed_key(x: i64) -> (u32, i64) {
    ((x % MIXED_KEYS) as u32, x)
}

#[task]
fn mixed_add(a: i64, b: i64) -> i64 {
    a + b
}

#[task]
fn mixed_bump(kv: (u32, i64)) -> (u32, i64) {
    (kv.0, kv.1 + 1)
}

#[task]
fn mixed_join_sum(row: (u32, (i64, i64))) -> i64 {
    row.1.0 + row.1.1
}

#[task]
fn mixed_self_key(x: i64) -> (i64, i64) {
    (x, x)
}

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let before = traffic::snapshot();
    let right = ctx.parallelize_typed(
        (0..MIXED_KEYS)
            .map(|k| (k as u32, 1000 * k))
            .collect::<Vec<(u32, i64)>>(),
        2,
    );
    let rows = ctx
        .parallelize_typed((0..MIXED_ROWS).collect::<Vec<i64>>(), 8)
        .map_task(MixedKey)
        .reduce_by_key_task(MixedAdd)
        .map_task(MixedBump)
        .join(right)
        .map_task(MixedJoinSum)
        .sort_by_task(MixedSelfKey, true)
        .collect()?;
    let spent = traffic::snapshot().since(before);
    println!(
        "{}",
        serde_json::json!({
            "rows": rows,
            "decoded_bytes": spent.decoded,
            "encoded_bytes": spent.encoded,
            "sampled_bytes": spent.sampled,
        })
    );
    Ok(())
}
