//! Real-process tests of chained shuffles: reduce tasks of shuffle `k` continue into the map
//! side of shuffle `k + 1` on the same worker, so the driver handles control messages and
//! the final result only (G4).
//!
//! The driver scenarios print one JSON object with the rows and the bytes of shuffle data
//! the driver process decoded and encoded while the job ran.
//!
//! ```text
//! cargo build --release -p atomic-engine --bin integration
//! cargo test --release -p atomic-engine --test test_chain_cluster -- --ignored --test-threads=1
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use atomic_simtest::LocalCluster;

fn integration_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

fn spawn_driver(cluster: &LocalCluster, scenario: &str) -> Child {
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

fn wait_with_deadline(child: Child, within: Duration) -> Output {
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

/// The JSON object a scenario printed, or a panic that shows its stderr.
fn reply(output: &Output) -> serde_json::Value {
    assert!(
        output.status.success(),
        "driver failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text
        .lines()
        .rev()
        .find(|l| l.trim_start().starts_with('{'))
        .unwrap_or_else(|| panic!("no JSON on stdout: {text}"));
    serde_json::from_str(line).expect("scenario JSON")
}

fn run_scenario(workers: usize, scenario: &str) -> serde_json::Value {
    let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
    let output = wait_with_deadline(spawn_driver(&cluster, scenario), Duration::from_secs(150));
    reply(&output)
}

fn rows_of(reply: &serde_json::Value) -> BTreeMap<String, i64> {
    serde_json::from_value(reply["rows"].clone()).expect("rows object")
}

/// `chain_traffic`: sums by `x % 64`, regrouped by `% 16` and summed, then regrouped by
/// `% 4` with one added to each of the 16 rows before the last sum.
fn chain_expected() -> BTreeMap<String, i64> {
    let mut first: BTreeMap<u32, i64> = BTreeMap::new();
    for x in 0..960i64 {
        *first.entry((x % 64) as u32).or_insert(0) += x;
    }
    let mut second: BTreeMap<u32, i64> = BTreeMap::new();
    for (k, v) in first {
        *second.entry(k % 16).or_insert(0) += v;
    }
    let mut third: BTreeMap<String, i64> = BTreeMap::new();
    for (k, v) in second {
        *third.entry((k % 4).to_string()).or_insert(0) += v + 1;
    }
    third
}

/// Three chained `reduce_by_key_task` shuffles: the intermediate stages never reach the
/// driver, so it decodes and encodes no shuffle data at all.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_chain_bypasses_driver() {
    for workers in [1, 3] {
        let reply = run_scenario(workers, "chain_traffic");
        assert_eq!(rows_of(&reply), chain_expected(), "{workers} worker(s)");
        assert_eq!(
            (&reply["decoded_bytes"], &reply["encoded_bytes"]),
            (&serde_json::json!(0), &serde_json::json!(0)),
            "{workers} worker(s): the driver handled intermediate shuffle data"
        );
    }
}

/// `chain_mixed`: sums by `x % 16`, plus one, joined with `1000 * key`, summed per key and
/// sorted ascending.
fn mixed_expected() -> Vec<i64> {
    let mut sums = [0i64; 16];
    for x in 0..640i64 {
        sums[(x % 16) as usize] += x;
    }
    let mut rows: Vec<i64> = sums
        .iter()
        .enumerate()
        .map(|(k, sum)| sum + 1 + 1000 * k as i64)
        .collect();
    rows.sort_unstable();
    rows
}

/// `reduce_by_key_task` -> `map_task` -> `join` -> `map_task` -> `sort_by_task` -> `collect`:
/// a merge, a two-input join and a range sort all run on workers, and the driver decodes and
/// encodes no shuffle data. The only bytes it reads from workers besides the final rows are
/// the sampled keys that size the sort's partitions.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_mixed_bypasses_driver() {
    for workers in [1, 2, 3] {
        let reply = run_scenario(workers, "chain_mixed");
        let rows: Vec<i64> = serde_json::from_value(reply["rows"].clone()).expect("rows");
        assert_eq!(rows, mixed_expected(), "{workers} worker(s): wrong rows");
        assert_eq!(
            (&reply["decoded_bytes"], &reply["encoded_bytes"]),
            (&serde_json::json!(0), &serde_json::json!(0)),
            "{workers} worker(s): the driver handled intermediate shuffle data"
        );
        let sampled = reply["sampled_bytes"].as_u64().expect("sampled bytes");
        assert!(
            sampled > 0 && sampled < 4096,
            "{workers} worker(s): sampled {sampled} bytes"
        );
    }
}

/// `chain_kill`: the sum of `x` by `x % 12` over 2400 rows.
fn kill_expected() -> BTreeMap<String, i64> {
    let mut sums: BTreeMap<String, i64> = BTreeMap::new();
    for x in 0..2400i64 {
        *sums.entry((x % 12).to_string()).or_insert(0) += x;
    }
    sums
}

/// Runs `chain_kill` on three workers with one of them aborting at `boundary`.
fn run_killed_chain(boundary: u32) -> serde_json::Value {
    let cluster = LocalCluster::start(&integration_bin(), 3).expect("cluster");
    let dir = tempfile::tempdir().expect("temp dir");
    let marker = dir.path().join("killed");
    let workers = cluster
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let driver = Command::new(integration_bin())
        .args(["chain_kill", "--driver", "--workers", &workers])
        .env("RUST_LOG", "warn")
        .env("ATOMIC_CHAIN_KILL_AT", boundary.to_string())
        .env("ATOMIC_CHAIN_KILL_MARKER", &marker)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn driver");
    let output = wait_with_deadline(driver, Duration::from_secs(240));
    assert!(
        marker.exists(),
        "boundary {boundary}: no task reached the kill step"
    );
    reply(&output)
}

fn stat(reply: &serde_json::Value, field: &str) -> Vec<(u64, u64)> {
    reply["stats"]
        .as_array()
        .expect("stats array")
        .iter()
        .map(|s| {
            (
                s["shuffle_id"].as_u64().expect("shuffle id"),
                s[field].as_u64().expect("counter"),
            )
        })
        .collect()
}

/// A worker dies at each stage boundary of a chain of four shuffles. The result equals the
/// oracle, no stage restarts as a whole, exactly one worker is reported lost, and every stage
/// recomputed fewer map outputs than it has: the lost ones, not all of them.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_each_boundary() {
    for boundary in 0..=4u32 {
        let reply = run_killed_chain(boundary);
        assert_eq!(
            rows_of(&reply),
            kill_expected(),
            "boundary {boundary}: wrong rows"
        );
        assert_eq!(
            (&reply["decoded_bytes"], &reply["encoded_bytes"]),
            (&serde_json::json!(0), &serde_json::json!(0)),
            "boundary {boundary}: the driver handled intermediate shuffle data"
        );
        assert!(
            stat(&reply, "stage_retries").iter().all(|(_, n)| *n == 0),
            "boundary {boundary}: a stage restarted as a whole: {}",
            reply["stats"]
        );
        let maps = stat(&reply, "map_tasks");
        let recovered = stat(&reply, "recoveries");
        for ((id, recoveries), (_, map_tasks)) in recovered.iter().zip(&maps) {
            assert!(
                recoveries < map_tasks,
                "boundary {boundary}: shuffle {id} reran {recoveries} of {map_tasks} map tasks"
            );
        }
        if boundary >= 1 {
            assert_eq!(
                reply["lost_servers"].as_array().map(Vec::len),
                Some(1),
                "boundary {boundary}: expected one lost worker: {}",
                reply["lost_servers"]
            );
            assert!(
                recovered.iter().map(|(_, n)| n).sum::<u64>() >= 1,
                "boundary {boundary}: no lost output was recomputed: {}",
                reply["stats"]
            );
        }
    }
}
