//! Scenario: every non-shuffle transform applied after a staged `_task` step.
//!
//! In distributed mode `map_task` only records a step; the transforms below must still see
//! the mapped data. Each entry runs one transform on `parallelize(1..=6, 3).map_task(Inc)`
//! (elements 2..=7) and reports the result. The test compares the distributed output with
//! the same function run in local mode, where nothing is staged.
//!
//! Expected output: one JSON object keyed by transform name; array results are sorted
//! unless the transform defines an order.

// `task_fn!` needs block bodies for return-typed closures; the braces are not redundant to it.
#![allow(unused_braces)]

use atomic_compute::context::Context;
use atomic_compute::task;
use serde_json::{Value, json};
use std::error::Error;
use std::sync::Arc;

atomic_compute::register_shuffle_map!(i32, ());

#[task]
fn compose_inc(x: i32) -> i32 {
    x + 1
}

#[task]
fn compose_double(x: i32) -> i32 {
    x * 2
}

#[task]
fn compose_mod3(x: i32) -> i32 {
    x % 3
}

#[task]
fn compose_even(x: i32) -> bool {
    x % 2 == 0
}

#[task]
fn compose_pair_sum(p: (i32, i32)) -> i32 {
    p.0 + p.1
}

#[task]
fn compose_flatten(v: Vec<i32>) -> Vec<i32> {
    v
}

type Staged = atomic_compute::rdd::TypedRdd<i32>;

fn staged(ctx: &Arc<Context>) -> Staged {
    ctx.parallelize_typed((1..=6).collect::<Vec<i32>>(), 3)
        .map_task(ComposeInc)
}

fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
    v.sort();
    v
}

/// Runs one case. A panic or error becomes `{"failed": "<message>"}` so one broken
/// transform does not hide the others.
fn case(
    out: &mut serde_json::Map<String, Value>,
    only: Option<&str>,
    name: &str,
    run: impl FnOnce() -> Result<Value, Box<dyn Error>>,
) {
    if only.is_some_and(|wanted| wanted != name) {
        return;
    }
    let value = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(Ok(value)) => value,
        Ok(Err(e)) => json!({ "failed": e.to_string() }),
        Err(panic) => {
            let message = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "panic".to_string());
            json!({ "failed": message })
        }
    };
    out.insert(name.to_string(), value);
}

/// Runs every case, or only the one named `only`; the same code runs in local and
/// distributed mode.
pub fn results(ctx: &Arc<Context>, only: Option<&str>) -> Result<Value, Box<dyn Error>> {
    let mut out = serde_json::Map::new();
    let out = &mut out;

    case(out, only, "collect", || Ok(json!(staged(ctx).collect()?)));
    case(out, only, "clone", || {
        Ok(json!(staged(ctx).clone().collect()?))
    });
    case(out, only, "key_by", || {
        Ok(json!(sorted(
            staged(ctx).key_by(|x: &i32| x % 2).collect()?
        )))
    });
    case(out, only, "union_plain", || {
        let all = staged(ctx)
            .union(ctx.parallelize_typed(vec![100, 200], 2))
            .collect()?;
        Ok(json!(sorted(all)))
    });
    case(out, only, "union_self", || {
        let s = staged(ctx);
        Ok(json!(sorted(s.clone().union(s).collect()?)))
    });
    case(out, only, "distinct", || {
        let rows = staged(ctx).map_task(ComposeMod3).distinct().collect()?;
        Ok(json!(sorted(rows)))
    });
    case(out, only, "zip", || {
        let s = staged(ctx);
        Ok(json!(s.clone().zip(s.map_task(ComposeDouble)).collect()?))
    });
    case(out, only, "cartesian", || {
        let small = ctx.parallelize_typed(vec![10, 20], 1);
        Ok(json!(sorted(staged(ctx).cartesian(small).collect()?)))
    });
    case(out, only, "coalesce", || {
        Ok(json!(sorted(staged(ctx).coalesce(2, false).collect()?)))
    });
    case(out, only, "sample_all", || {
        Ok(json!(sorted(staged(ctx).sample(false, 1.0).collect()?)))
    });
    case(out, only, "glom", || {
        Ok(json!(staged(ctx).glom().collect()?))
    });
    case(out, only, "glom_flatten", || {
        Ok(json!(
            staged(ctx).glom().flat_map_task(ComposeFlatten).collect()?
        ))
    });
    case(out, only, "zip_with_index", || {
        Ok(json!(sorted(staged(ctx).zip_with_index()?.collect()?)))
    });
    case(out, only, "random_split", || {
        let mut all = Vec::new();
        for part in staged(ctx).random_split(&[0.5, 0.5], 7) {
            all.extend(part.collect()?);
        }
        Ok(json!(sorted(all)))
    });
    case(out, only, "map_partitions", || {
        let rows = staged(ctx)
            .map_partitions(|it| Box::new(it.map(|x| x * 10)))
            .collect()?;
        Ok(json!(rows))
    });
    case(out, only, "subtract_by_key", || {
        let left = staged(ctx).key_by(|x: &i32| *x);
        let right = ctx.parallelize_typed(vec![(2, ()), (5, ())], 1);
        Ok(json!(sorted(left.subtract_by_key(right).collect()?)))
    });
    case(out, only, "checkpoint", || {
        let dir =
            std::env::temp_dir().join(format!("atomic-staged-compose-{}", std::process::id()));
        let rows = staged(ctx).checkpoint(dir.to_string_lossy())?.collect();
        std::fs::remove_dir_all(&dir).ok();
        Ok(json!(rows?))
    });
    case(out, only, "capture_filter", || {
        let floor = 4i32;
        let keep = atomic_compute::task_fn!([floor: i32] |x: i32| -> bool { x > floor });
        Ok(json!(staged(ctx).filter_task(keep).collect()?))
    });
    case(out, only, "capture_flat_map", || {
        let times = 2i32;
        let repeat =
            atomic_compute::task_fn!([times: i32] |x: i32| -> Vec<i32> { vec![x; times as usize] });
        Ok(json!(sorted(staged(ctx).flat_map_task(repeat).collect()?)))
    });
    case(out, only, "task_after_key_by", || {
        let rows = staged(ctx)
            .key_by(|x: &i32| *x)
            .map_task(ComposePairSum)
            .filter_task(ComposeEven)
            .collect()?;
        Ok(json!(sorted(rows)))
    });

    Ok(Value::Object(std::mem::take(out)))
}

/// Set to a case name to run just that case, so a hang in one cannot hide the others.
pub const ONLY_ENV: &str = "ATOMIC_STAGED_COMPOSE_CASE";

pub fn run_driver(ctx: &Arc<Context>) -> Result<(), Box<dyn Error>> {
    let only = std::env::var(ONLY_ENV).ok();
    println!("{}", results(ctx, only.as_deref())?);
    Ok(())
}
