//! Scenarios for the worker-side reduce stage.
//!
//! - `wide_chain`: two chained shuffles over many more partitions than any worker has slots.
//! - `slow_reduce`: one shuffle whose reduce takes about a second per task, so a fault
//!   injected a moment after the map stage lands in the middle of the reduce.
//!
//! Both print one JSON object, `{key: sum}`; the oracle is `expected_sums`.

use atomic_compute::context::Context;
use atomic_compute::task;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

atomic_compute::register_shuffle_map!(u16, i64);

/// Rows of `slow_reduce`: 40 values for each of the 8 keys.
pub const SLOW_ROWS: i32 = 320;
/// Rows and partitions of `wide_chain`.
pub const WIDE_ROWS: i32 = 800;
pub const WIDE_PARTITIONS: usize = 96;

#[task]
fn key_mod_17(x: i32) -> (u16, i64) {
    ((x % 17) as u16, i64::from(x))
}

#[task]
fn key_mod_8(x: i32) -> (u16, i64) {
    ((x % 8) as u16, i64::from(x))
}

#[task]
fn regroup(kv: (u16, i64)) -> (u16, i64) {
    (kv.0 % 3, kv.1)
}

#[task]
fn add_values(a: i64, b: i64) -> i64 {
    a + b
}

#[task]
fn slow_add_values(a: i64, b: i64) -> i64 {
    std::thread::sleep(Duration::from_millis(25));
    a + b
}

#[task]
fn explode(x: i32) -> i32 {
    panic!("task {x} failed on purpose")
}

fn print_sums(rows: Vec<(u16, i64)>) {
    let sums: BTreeMap<String, i64> = rows.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    println!("{}", serde_json::json!(sums));
}

/// Two shuffles back to back: the first reduce feeds a `map_task`, which feeds the second.
pub fn run_wide_chain(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let rows = ctx
        .parallelize_typed((0..WIDE_ROWS).collect::<Vec<i32>>(), WIDE_PARTITIONS)
        .map_task(KeyMod17)
        .reduce_by_key_task(AddValues)
        .map_task(Regroup)
        .reduce_by_key_task(AddValues)
        .collect()?;
    print_sums(rows);
    Ok(())
}

/// One shuffle with a slow merge: the reduce tasks run for about a second each.
pub fn run_slow_reduce(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let rows = ctx
        .parallelize_typed((0..SLOW_ROWS).collect::<Vec<i32>>(), 4)
        .map_task(KeyMod8)
        .reduce_by_key_task(SlowAddValues)
        .collect()?;
    print_sums(rows);
    Ok(())
}

/// A task that panics on the worker: the job must fail with a typed error and leave the
/// workers serving.
pub fn run_panic_task(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let rows = ctx
        .parallelize_typed(vec![1i32, 2, 3], 2)
        .map_task(Explode)
        .collect()?;
    println!("{rows:?}");
    Ok(())
}
