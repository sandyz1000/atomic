//! Real-process fault tests: worker processes from the integration binary are killed while
//! a driver process runs a shuffle job (T3-01, T3-03, T3-09, C6).
//!
//! The invariant is I1: the job prints the oracle result or exits with an error, and
//! never prints a different result.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use atomic_simtest::LocalCluster;

const SCENARIO: &str = "shuffle_wordcount";
const EXPECTED: &str = r#"{"hello":2,"of":1,"rust":2,"world":2}"#;

fn integration_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

fn spawn_driver(cluster: &LocalCluster) -> std::process::Child {
    spawn_scenario(cluster, SCENARIO)
}

fn spawn_scenario(cluster: &LocalCluster, scenario: &str) -> std::process::Child {
    let workers = cluster
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    Command::new(integration_bin())
        .args([scenario, "--driver", "--workers", &workers])
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn driver")
}

fn wait_with_deadline(child: std::process::Child, within: Duration) -> Output {
    let started = Instant::now();
    let pid = child.id();
    let handle = std::thread::spawn(move || child.wait_with_output().expect("driver output"));
    while !handle.is_finished() {
        assert!(
            started.elapsed() < within,
            "driver {pid} did not finish within {within:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    handle.join().expect("driver thread")
}

fn stdout_json(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_mid_job() {
    for delay_ms in [0u64, 30, 120, 400] {
        let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
        let driver = spawn_driver(&cluster);
        std::thread::sleep(Duration::from_millis(delay_ms));
        cluster.kill(0).expect("kill worker 0");

        let output = wait_with_deadline(driver, Duration::from_secs(120));

        if output.status.success() {
            assert_eq!(
                stdout_json(&output),
                EXPECTED,
                "kill after {delay_ms} ms produced a wrong result"
            );
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("driver error"),
                "kill after {delay_ms} ms failed without a typed error: {stderr}"
            );
        }
    }
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_all_killed() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    // The job is small enough to finish within milliseconds, so a kill after the driver
    // starts races with completion. Killing first makes "no live worker" deterministic;
    // the in-job kills are `test_kill_mid_job`.
    cluster.kill(0).expect("kill worker 0");
    cluster.kill(1).expect("kill worker 1");
    let driver = spawn_driver(&cluster);

    let output = wait_with_deadline(driver, Duration::from_secs(180));

    assert!(
        !output.status.success(),
        "a cluster with no live worker cannot produce a result"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("driver error"));
}

/// C6: the typed action reruns the lost map partition on the surviving worker and still
/// returns the oracle result. `slow_reduce` keeps the reduce running for about a second, so a
/// kill after the map stage loses map outputs that a running reduce task still has to read.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_typed_action_recovers() {
    let expected = {
        let mut sums = std::collections::BTreeMap::new();
        for x in 0..320i64 {
            *sums.entry((x % 8).to_string()).or_insert(0i64) += x;
        }
        serde_json::json!(sums).to_string()
    };
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let driver = spawn_scenario(&cluster, "slow_reduce");
    std::thread::sleep(Duration::from_millis(1100));
    cluster.kill(0).expect("kill worker 0");

    let output = wait_with_deadline(driver, Duration::from_secs(150));

    assert!(
        output.status.success(),
        "typed action did not recover from a lost map output: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(stdout_json(&output), expected);
}
