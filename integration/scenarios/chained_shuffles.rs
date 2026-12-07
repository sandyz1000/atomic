//! Scenarios for chains of shuffles whose reduce tasks continue into the next shuffle.
//!
//! - `chain_traffic`: three `reduce_by_key_task` shuffles with `map_task` steps between them.
//!   It prints the rows and the bytes of shuffle data the driver process decoded and encoded
//!   while the job ran; a chain that stays on workers leaves both at zero.
//!
//! The rows are `{key: sum}`; `tests/test_chain_cluster.rs` holds the oracle.

use atomic_compute::context::Context;
use atomic_compute::task;
use atomic_data::shuffle::traffic;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;

atomic_compute::register_shuffle_map!(u32, i64);

/// Rows and partitions of the chain scenarios.
pub const CHAIN_ROWS: i64 = 960;
pub const CHAIN_PARTITIONS: usize = 6;

#[task]
fn chain_key_mod_64(x: i64) -> (u32, i64) {
    ((x % 64) as u32, x)
}

#[task]
fn chain_regroup_16(kv: (u32, i64)) -> (u32, i64) {
    (kv.0 % 16, kv.1)
}

#[task]
fn chain_regroup_4(kv: (u32, i64)) -> (u32, i64) {
    (kv.0 % 4, kv.1 + 1)
}

#[task]
fn chain_add(a: i64, b: i64) -> i64 {
    a + b
}

fn print_with_traffic(rows: Vec<(u32, i64)>, before: traffic::ShuffleTraffic) {
    let spent = traffic::snapshot().since(before);
    let sums: BTreeMap<String, i64> = rows.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    println!(
        "{}",
        serde_json::json!({
            "rows": sums,
            "decoded_bytes": spent.decoded,
            "encoded_bytes": spent.encoded,
        })
    );
}

pub fn run_chain_traffic(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let before = traffic::snapshot();
    let rows = ctx
        .parallelize_typed((0..CHAIN_ROWS).collect::<Vec<i64>>(), CHAIN_PARTITIONS)
        .map_task(ChainKeyMod64)
        .reduce_by_key_task(ChainAdd)
        .map_task(ChainRegroup16)
        .reduce_by_key_task(ChainAdd)
        .map_task(ChainRegroup4)
        .reduce_by_key_task(ChainAdd)
        .collect()?;
    print_with_traffic(rows, before);
    Ok(())
}
