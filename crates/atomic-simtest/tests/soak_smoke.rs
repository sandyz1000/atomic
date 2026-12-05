//! Runs the `soak` binary in smoke mode: one minute of random pipelines on two workers with
//! a few faults. The run must exit 0 and write its CSV and summary.
//!
//! Setup: `cargo build -p atomic-engine --bin integration` (or set `ATOMIC_INTEGRATION_BIN`),
//! then `cargo test -p atomic-simtest --test soak_smoke -- --ignored`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::process::Command;

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_smoke_passes() {
    let out = tempfile::tempdir().expect("temp dir");
    let output = Command::new(env!("CARGO_BIN_EXE_soak"))
        .args(["--smoke", "--seed", "20261204", "--out-dir"])
        .arg(out.path())
        .output()
        .expect("run soak");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "soak --smoke failed ({}):\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let summary: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(out.path().join("soak-summary.json")).expect("summary file"),
    )
    .expect("summary is JSON");
    assert_eq!(summary["passed"], true, "{summary}");
    assert_eq!(summary["jobs"]["wrong_results"], 0);
    assert!(
        summary["jobs"]["ok"].as_u64().unwrap_or(0) > 0,
        "no job finished"
    );
    assert!(out.path().join("soak-samples.csv").is_file());
}
