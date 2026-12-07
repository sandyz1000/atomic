//! Two different handlers under one op name are refused at registry build time (C13).
//!
//! The registry is a process-global `Lazy`, so this binary registers the conflict and nothing
//! else; the accepted-duplicate cases are covered in `registry::tests`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::__macro_support::{TaskAction, TaskEntry, inventory};
use atomic_compute::registry::TASK_REGISTRY;

fn first(_: &TaskAction, _: &[u8], _: &[u8]) -> Result<Vec<u8>, String> {
    Ok(vec![1])
}

fn second(_: &TaskAction, _: &[u8], _: &[u8]) -> Result<Vec<u8>, String> {
    Ok(vec![2])
}

inventory::submit! {
    TaskEntry { task_name: "dupes::same_name", body_hash: 0, handler: first }
}

inventory::submit! {
    TaskEntry { task_name: "dupes::same_name", body_hash: 0, handler: second }
}

#[test]
fn test_duplicate_rejected() {
    let outcome = std::panic::catch_unwind(|| TASK_REGISTRY.len());
    assert!(
        outcome.is_err(),
        "two unversioned handlers under one name must be a startup error"
    );
}
