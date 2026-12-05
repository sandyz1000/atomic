//! Every non-shuffle transform must see the data of a staged `_task` step.
//!
//! The cases live in `integration/scenarios/staged_compose.rs`. The local test pins what
//! each transform should return; the distributed test runs the same cases on real workers
//! and requires identical answers.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_simtest::LocalCluster;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

// The driver entry point is only used by the integration binary.
#[allow(dead_code)]
#[path = "../integration/scenarios/staged_compose.rs"]
mod staged_compose;

fn local_results() -> Value {
    let ctx = Context::local().expect("local context");
    staged_compose::results(&ctx, None).expect("local results")
}

#[test]
fn test_local_values() {
    let got = local_results();
    assert_eq!(got["collect"], json!([2, 3, 4, 5, 6, 7]));
    assert_eq!(got["glom"], json!([[2, 3], [4, 5], [6, 7]]));
    assert_eq!(got["key_by"][0], json!([0, 2]));
    assert_eq!(got["distinct"], json!([0, 1, 2]));
    assert_eq!(got["zip"][0], json!([2, 4]));
    assert_eq!(got["zip_with_index"][0], json!([2, 0]));
    assert_eq!(got["random_split"], json!([2, 3, 4, 5, 6, 7]));
    assert_eq!(got["subtract_by_key"].as_array().map(Vec::len), Some(4));
    assert_eq!(got["cartesian"].as_array().map(Vec::len), Some(12));
}

/// Runs one case on a fresh driver; `Err` describes a crash or a hang.
fn distributed_case(endpoints: &str, name: &str) -> Result<Value, String> {
    let binary = PathBuf::from(env!("CARGO_BIN_EXE_integration"));
    let mut child = Command::new(&binary)
        .args(["staged_compose", "--driver", "--workers", endpoints])
        .env("RUST_LOG", "warn")
        .env(staged_compose::ONLY_ENV, name)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn driver: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(40);
    while child.try_wait().map_err(|e| e.to_string())?.is_none() {
        if Instant::now() > deadline {
            child.kill().ok();
            return Err("hung for 40s".to_string());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let output = child.wait_with_output().map_err(|e| e.to_string())?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let tail: Vec<&str> = stderr.lines().rev().take(3).collect();
        return Err(format!("driver exited {:?}: {tail:?}", output.status));
    }
    let all: Value = serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())?;
    Ok(all[name].clone())
}

// Setup: `cargo build -p atomic-engine --bin integration`; runs with `-- --ignored`.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_distributed_match() {
    let expected = local_results();
    let binary = PathBuf::from(env!("CARGO_BIN_EXE_integration"));
    let cluster = LocalCluster::start(&binary, 2).expect("start workers");
    let endpoints = cluster
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mismatches: Vec<String> = expected
        .as_object()
        .expect("object")
        .iter()
        .filter_map(|(name, want)| match distributed_case(&endpoints, name) {
            Ok(got) if &got == want => None,
            Ok(got) => Some(format!("{name}: want {want}, got {got}")),
            Err(problem) => Some(format!("{name}: {problem}")),
        })
        .collect();
    assert!(
        mismatches.is_empty(),
        "transforms that disagree with local mode:\n{}",
        mismatches.join("\n")
    );
}
