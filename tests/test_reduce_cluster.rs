//! Real-process tests of the worker-side reduce stage: worker processes from the integration
//! binary run `ShuffleReduce` tasks while a driver process collects, and faults hit the
//! workers mid-job (T3-03, T3-06, T3-16 to T3-19).
//!
//! Invariant I1: a driver prints the oracle result or exits with a typed `driver error`,
//! and never prints a different result.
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

fn json_of(sums: BTreeMap<i32, i64>) -> String {
    let sums: BTreeMap<String, i64> = sums.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    serde_json::json!(sums).to_string()
}

/// `slow_reduce`: the sum of 0..320 grouped by `x % 8`.
fn slow_expected() -> String {
    let mut sums = BTreeMap::new();
    for x in 0..320i64 {
        *sums.entry((x % 8) as i32).or_insert(0) += x;
    }
    json_of(sums)
}

/// `wide_chain`: the sum of 0..800 grouped by `(x % 17) % 3`.
fn wide_expected() -> String {
    let mut sums = BTreeMap::new();
    for x in 0..800i64 {
        *sums.entry(((x % 17) % 3) as i32).or_insert(0) += x;
    }
    json_of(sums)
}

fn stdout_json(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// I1: the oracle result, or a typed error and nothing on stdout.
fn assert_oracle_or_error(output: &Output, expected: &str, what: &str) {
    if output.status.success() {
        assert_eq!(stdout_json(output), expected, "{what}: wrong result");
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("driver error"),
            "{what}: failed without a typed error: {stderr}"
        );
    }
}

fn assert_recovers(output: &Output, expected: &str, what: &str) {
    assert!(
        output.status.success(),
        "{what}: the job did not recover: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(stdout_json(output), expected, "{what}: wrong result");
}

/// T3-06: more partitions than any worker has slots complete by queueing.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_wide_queueing() {
    for workers in [1, 2] {
        let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let output = wait_with_deadline(
            spawn_driver(&cluster, "wide_chain"),
            Duration::from_secs(150),
        );
        assert_recovers(&output, &wide_expected(), &format!("{workers} worker(s)"));
    }
}

/// T3-03 and C6: a worker killed while the reduce runs. The reduce tasks it held rerun on
/// the survivor, and the map outputs it served are rerun before the readers retry.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_mid_reduce() {
    for delay_ms in [700u64, 1100, 1600] {
        let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
        let driver = spawn_driver(&cluster, "slow_reduce");
        std::thread::sleep(Duration::from_millis(delay_ms));
        cluster.kill(0).expect("kill worker 0");

        let output = wait_with_deadline(driver, Duration::from_secs(150));

        assert_recovers(&output, &slow_expected(), &format!("kill at {delay_ms} ms"));
    }
}

/// T3-18: workers removed one after another while the driver collects never leave an
/// incomplete result: the job returns every row or a typed error.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_no_partial_collect() {
    for first_ms in [400u64, 900, 1400] {
        let mut cluster = LocalCluster::start(&integration_bin(), 3).expect("cluster");
        let driver = spawn_driver(&cluster, "slow_reduce");
        std::thread::sleep(Duration::from_millis(first_ms));
        cluster.kill(0).expect("kill worker 0");
        std::thread::sleep(Duration::from_millis(300));
        cluster.kill(1).expect("kill worker 1");

        let output = wait_with_deadline(driver, Duration::from_secs(150));

        assert_oracle_or_error(
            &output,
            &slow_expected(),
            &format!("kills from {first_ms} ms"),
        );
    }
}

/// T3-16: a worker restarted on its port with an empty cache is not read as live. Its old
/// map outputs are gone, so readers get a fetch failure and the maps rerun.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_restart_empty_cache() {
    for delay_ms in [900u64, 1300] {
        let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
        let driver = spawn_driver(&cluster, "slow_reduce");
        std::thread::sleep(Duration::from_millis(delay_ms));
        cluster.restart(0).expect("restart worker 0");

        let output = wait_with_deadline(driver, Duration::from_secs(150));

        assert_oracle_or_error(
            &output,
            &slow_expected(),
            &format!("restart at {delay_ms} ms"),
        );
    }
}

/// T3-17: a worker stopped with SIGSTOP for a few seconds. The job completes once it
/// resumes, or fails with a typed error; it never returns a wrong result.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_stopped_worker() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let driver = spawn_driver(&cluster, "slow_reduce");
    std::thread::sleep(Duration::from_millis(900));
    cluster.stop(0).expect("stop worker 0");
    std::thread::sleep(Duration::from_secs(4));
    cluster.cont(0).expect("continue worker 0");

    let output = wait_with_deadline(driver, Duration::from_secs(180));

    assert_oracle_or_error(&output, &slow_expected(), "SIGSTOP for 4 s");
}

/// T3-19: two jobs share the cluster and a task panics in one of them. The failing job gets
/// a typed error; the other still returns the oracle result.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_two_jobs_one_faulty() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let healthy = spawn_driver(&cluster, "slow_reduce");
    let faulty = spawn_driver(&cluster, "panic_task");

    let faulty_out = wait_with_deadline(faulty, Duration::from_secs(150));
    let healthy_out = wait_with_deadline(healthy, Duration::from_secs(150));

    assert!(
        !faulty_out.status.success()
            && String::from_utf8_lossy(&faulty_out.stderr).contains("driver error"),
        "the panicking job must fail with a typed error"
    );
    assert_recovers(&healthy_out, &slow_expected(), "the healthy job");
}
