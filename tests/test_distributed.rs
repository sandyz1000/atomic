//! Distributed integration tests: real TCP round-trips between driver and workers.
//!
//! Each test spawns integration binary processes — once as a worker, once as a
//! driver — and verifies that the driver's JSON output matches expected values.
//!
//! Run all distributed tests with:
//!
//!   cargo test distributed -- --nocapture
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

// ── Binary helpers ────────────────────────────────────────────────────────────

fn free_port() -> u16 {
    // Bind to port 0 to get an OS-assigned free port, then release it.
    // The worker process will bind the same port immediately after.
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("failed to bind to free port")
        .local_addr()
        .expect("failed to get local addr")
        .port()
}

/// All scenarios live in one binary (`integration/main.rs`); a scenario name
/// selects which `run_driver` runs. Worker mode is scenario-agnostic, so every
/// helper below takes the scenario only where it spawns a driver.
fn integration_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

/// Spawns the driver as a non-blocking child so the caller can interleave
/// actions (e.g. killing a worker) while the driver process is still running.
fn spawn_driver(scenario: &str, workers: &[u16]) -> Child {
    let worker_list = workers
        .iter()
        .map(|p| format!("127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    Command::new(integration_bin())
        .args([scenario, "--driver", "--workers", &worker_list])
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn driver ({scenario}): {e}"))
}

fn spawn_worker(port: u16) -> Child {
    Command::new(integration_bin())
        .args(["--worker", "--port", &port.to_string()])
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn worker on port {port}: {e}"))
}

fn wait_for_port(port: u16, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not come up on port {} within {:?}",
            port,
            timeout
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run_driver(scenario: &str, workers: &[u16]) -> std::process::Output {
    let worker_list = workers
        .iter()
        .map(|p| format!("127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    Command::new(integration_bin())
        .args([scenario, "--driver", "--workers", &worker_list])
        .env("RUST_LOG", "warn")
        .output()
        .unwrap_or_else(|e| panic!("failed to run driver ({scenario}): {e}"))
}

// ── Test 1: baseline map + fold ───────────────────────────────────────────────

// Distributed tests spawn real child processes over TCP.
// They are marked #[ignore] so `cargo test` skips them by default.
// Run them explicitly with: cargo test -p atomic -- --ignored
// CI runs them in a dedicated job after pre-building the integration binaries.

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_map_fold() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("map_fold", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "driver failed (exit {:?}):\nstderr: {}",
        driver_out.status,
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "driver output is not valid JSON: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(out["doubled"], serde_json::json!([2, 4, 6, 8]));
    assert_eq!(out["sum"], serde_json::json!(10));
}

// ── Test 2: distributed shuffle word-count ────────────────────────────────────

/// Validates distributed reduce_by_key: tokenize → shuffle-map → reduce.
/// Expected word counts for the corpus "hello world / hello rust / world of rust":
///   hello:2, of:1, rust:2, world:2
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_shuffle_wordcount() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("shuffle_wordcount", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "shuffle wordcount driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from shuffle_wordcount: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(out["hello"], serde_json::json!(2), "hello count mismatch");
    assert_eq!(out["world"], serde_json::json!(2), "world count mismatch");
    assert_eq!(out["rust"], serde_json::json!(2), "rust count mismatch");
    assert_eq!(out["of"], serde_json::json!(1), "of count mismatch");
}

// ── Test 2b: un-staged shuffle (no `_task`) followed by a non-collect action ──

/// Validates the local/distributed unification fix, in two layers: `.take()` (backed by
/// `collect()`) on an un-staged `group_by_key()` RDD used to hard-error in
/// distributed mode because the shuffle-map stage was never dispatched/registered before the
/// fetch; after that was fixed, it surfaced a second, deeper pre-existing bug — the generic
/// distributed shuffle-map write path writes raw `(K,V)` pairs but the reduce side assumed
/// pre-aggregated `C` had arrived, so `group_by_key`'s groups came back wrong (or failed to
/// deserialize). Both are fixed; this asserts actual group contents, not just a count, so a
/// regression in either layer fails loudly.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_unstaged_take() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("unstaged_shuffle", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "unstaged shuffle driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from unstaged_shuffle: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(
        out["a"],
        serde_json::json!([1, 3]),
        "group_by_key 'a' group mismatch"
    );
    assert_eq!(
        out["b"],
        serde_json::json!([2]),
        "group_by_key 'b' group mismatch"
    );
}

// ── Test 2c: staged shuffle followed by a terminal task-action (not `.collect()`) ─

/// Regression test: a terminal `_task` action (here `.fold_task`) after
/// `reduce_by_key_task`, where the shuffle was preceded by a staged `_task` pipeline
/// (`.flat_map_task`), used to create a second, wrongly-sized shuffle-map `Stage` — sized
/// from the shuffle dependency's 1-partition placeholder RDD instead of the real staged
/// partition count — and resubmit it, corrupting the already-correct `MapOutputTracker`
/// registration the real shuffle-map run had already produced. `.collect()` right after
/// `reduce_by_key_task` never reached this (an empty step pipeline short-circuits
/// `dispatch_pipeline` before any `Stage` is touched), which is why it went uncaught.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_staged_terminal() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("staged_shuffle_terminal_action", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "staged shuffle terminal-action driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from staged_shuffle_terminal_action: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(
        out["total"],
        serde_json::json!(7),
        "total word count mismatch"
    );
}

// ── Test 2d: opt-in map-side pre-combine, C == V (reduce_by_key_task) ──────────

/// Validates that `register_combine!(String, i64)` + a staged `_task` pipeline
/// inserts a `CombineByKey` step before the shuffle write and still produces correct word
/// counts (map-side pre-combine is transparent for `C == V`). Uses `(String, i64)` so it can
/// never affect the `(String, i32)` fallback-path wordcount scenarios in the same binary.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_combine_reduce() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("combine_reduce_by_key", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "combine reduce_by_key driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from combine_reduce_by_key: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(out["hello"], serde_json::json!(2), "hello count mismatch");
    assert_eq!(out["world"], serde_json::json!(2), "world count mismatch");
    assert_eq!(out["rust"], serde_json::json!(2), "rust count mismatch");
    assert_eq!(out["of"], serde_json::json!(1), "of count mismatch");
}

// ── Test 2e: opt-in map-side pre-combine, C != V (aggregate_by_key_task) ───────

/// Validates the `map_side_combined` reduce-side-branching path: a staged pipeline feeds
/// `aggregate_by_key_task`, `register_combine_lift!(String, f64, (f64, u64))` inserts a
/// `CombineByKey`-lift step, so the shuffle carries pre-combined `(K, C)` pairs and the reduce
/// side merges them via `merge_combiners`. Asserts the correct mean rating per movie.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_combine_aggregate() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("combine_aggregate_by_key", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "combine aggregate_by_key driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from combine_aggregate_by_key: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    assert_eq!(out["a"], serde_json::json!(5.0), "movie 'a' mean mismatch");
    assert_eq!(out["b"], serde_json::json!(2.0), "movie 'b' mean mismatch");
}

// ── Test 3: multi-stage pipeline ──────────────────────────────────────────────

/// Validates a multi-stage pipeline: tokenize → reduce_by_key → sort-by-count.
/// The output must list words ordered by count descending.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_multi_stage() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("multi_stage", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "multi-stage driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from multi_stage: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    let sorted = out["sorted_words"]
        .as_array()
        .expect("sorted_words must be array");

    // The first element must have count >= last element (descending by count).
    let first_count = sorted.first().and_then(|v| v[1].as_i64()).unwrap_or(0);
    let last_count = sorted
        .last()
        .and_then(|v| v[1].as_i64())
        .unwrap_or(i64::MAX);
    assert!(
        first_count >= last_count,
        "sorted_words must be in descending count order; first={first_count}, last={last_count}"
    );

    // Total word occurrences: "hello world" + "hello rust" + "world of rust" = 7 tokens.
    let total: i64 = sorted.iter().map(|v| v[1].as_i64().unwrap_or(0)).sum();
    assert_eq!(total, 7, "total word occurrences must be 7");
}

// ── Test 4: fault tolerance ───────────────────────────────────────────────────

/// Validates that the driver completes a job even when one worker is unavailable.
/// Starts one healthy worker and attempts the job with a second (dead) worker
/// listed. The driver should fall back to the healthy worker after retries.
///
/// Bug B8: the driver currently fails during the initial handshake rather than
/// retrying with surviving workers. Error: "timed out waiting for worker (Connection refused)".
/// Fix: skip unreachable workers during handshake and proceed with healthy subset.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_dead_worker() {
    let healthy_port = free_port();
    let dead_port = free_port();
    // Worker 1: healthy
    let mut worker1 = spawn_worker(healthy_port);
    wait_for_port(healthy_port, Duration::from_secs(10));
    // Worker 2 (dead_port): NOT started — simulates a dead/unreachable worker.

    let driver_out = run_driver("fault_tolerance", &[healthy_port, dead_port]);
    worker1.kill().ok();
    worker1.wait().ok();

    assert!(
        driver_out.status.success(),
        "fault-tolerance driver failed with one dead worker:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from fault_tolerance: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    // sum(1..=10) = 55
    assert_eq!(out["sum"], serde_json::json!(55), "sum mismatch");

    // doubled elements must each be an even number and the set must have size 10.
    let doubled = out["doubled"].as_array().expect("doubled must be array");
    assert_eq!(doubled.len(), 10, "must have 10 doubled values");
    for v in doubled {
        let n = v.as_i64().unwrap();
        assert!(n % 2 == 0, "doubled value {n} is not even");
    }
}

// ── Test 5: distributed cache locality ────────────────────────────────────────

/// Builds a `value -> call_id` map from the `[[value, call_id], ...]` JSON array
/// produced by the `cache_locality` scenario.
fn call_id_map(arr: &[serde_json::Value]) -> std::collections::HashMap<i64, i64> {
    arr.iter()
        .map(|pair| (pair[0].as_i64().unwrap(), pair[1].as_i64().unwrap()))
        .collect()
}

/// With no worker failures, a cached RDD's second action must be served
/// entirely from the holding workers' caches — every call id is unchanged.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_no_recompute() {
    let port_a = free_port();
    let port_b = free_port();
    let mut worker_a = spawn_worker(port_a);
    let mut worker_b = spawn_worker(port_b);
    wait_for_port(port_a, Duration::from_secs(10));
    wait_for_port(port_b, Duration::from_secs(10));

    let driver_out = run_driver("cache_locality", &[port_a, port_b]);
    worker_a.kill().ok();
    worker_a.wait().ok();
    worker_b.kill().ok();
    worker_b.wait().ok();

    assert!(
        driver_out.status.success(),
        "cache_locality driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from cache_locality: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    let first = call_id_map(out["first"].as_array().expect("first must be array"));
    let second = call_id_map(out["second"].as_array().expect("second must be array"));
    assert_eq!(first.len(), 4);
    assert_eq!(
        second, first,
        "no worker died — every value must keep its call id (cache hit, no recompute)"
    );
}

/// Killing a worker between the two actions must invalidate only the
/// partitions it held: those get a new call id (recomputed on a survivor)
/// while the surviving worker's own partitions keep their call id (cache hit).
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_cache_recompute() {
    let port_a = free_port();
    let port_b = free_port();
    let mut worker_a = spawn_worker(port_a);
    let mut worker_b = spawn_worker(port_b);
    wait_for_port(port_a, Duration::from_secs(10));
    wait_for_port(port_b, Duration::from_secs(10));

    let driver = spawn_driver("cache_locality", &[port_a, port_b]);

    // Let the first collect complete, then kill worker B mid-sleep so the
    // second collect must recompute B's partitions on the survivor.
    std::thread::sleep(Duration::from_millis(700));
    worker_b.kill().ok();
    worker_b.wait().ok();

    let output = driver
        .wait_with_output()
        .expect("driver process did not exit");
    worker_a.kill().ok();
    worker_a.wait().ok();

    assert!(
        output.status.success(),
        "cache_locality driver failed after worker death:\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from cache_locality: {e}\nstdout: {}",
            String::from_utf8_lossy(&output.stdout)
        )
    });

    let first = call_id_map(out["first"].as_array().expect("first must be array"));
    let second = call_id_map(out["second"].as_array().expect("second must be array"));
    assert_eq!(first.len(), 4);
    assert_eq!(
        second.len(),
        4,
        "result must still be correct despite the dead worker"
    );

    let mut unchanged = 0;
    let mut changed = 0;
    for (k, v1) in &first {
        let v2 = second
            .get(k)
            .unwrap_or_else(|| panic!("value {k} missing from second collect"));
        if v1 == v2 {
            unchanged += 1;
        } else {
            changed += 1;
        }
    }
    assert!(
        unchanged > 0,
        "expected at least one partition served from cache on the surviving worker"
    );
    assert!(
        changed > 0,
        "expected at least one partition recomputed after its holder died"
    );
}

// ── Test 6: distributed named partitioner ─────────────────────────────────────

/// A `NamedPartitioner` must ship to the worker by name and be honored exactly:
/// 3 output partitions, each containing only keys congruent to its index mod 3.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_named_partitioner() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("named_partitioner", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "named_partitioner driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from named_partitioner: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    let parts = out["partitions"]
        .as_array()
        .expect("partitions must be array");
    assert_eq!(
        parts.len(),
        3,
        "expected 3 output partitions — named partitioner must ship to the worker, not degrade to hash"
    );
    for (p, bucket) in parts.iter().enumerate() {
        for pair in bucket.as_array().expect("bucket must be array") {
            let k = pair[0].as_i64().unwrap();
            assert_eq!(
                k.rem_euclid(3) as usize,
                p,
                "key {k} landed in partition {p}, expected {}",
                k.rem_euclid(3)
            );
        }
    }
}

// ── Test 7: distributed sort_by_task ──────────────────────────────────────────

/// `sort_by_task` on a non-pair RDD must produce globally-ordered, non-overlapping
/// partitions across real worker processes with no client-side re-sort.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_sort_ordered() {
    let port = free_port();
    let mut worker = spawn_worker(port);
    wait_for_port(port, Duration::from_secs(10));

    let driver_out = run_driver("sort_by_task", &[port]);
    worker.kill().ok();
    worker.wait().ok();

    assert!(
        driver_out.status.success(),
        "sort_by_task driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from sort_by_task: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    let parts = out["partitions"]
        .as_array()
        .expect("partitions must be array");
    let mut prev_max: Option<i64> = None;
    let mut total = 0usize;
    for part in parts {
        let vals: Vec<i64> = part
            .as_array()
            .expect("partition must be array")
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        total += vals.len();
        for w in vals.windows(2) {
            assert!(w[0] <= w[1], "partition not internally sorted: {vals:?}");
        }
        if let (Some(pm), Some(&first)) = (prev_max, vals.first()) {
            assert!(
                pm <= first,
                "partition boundaries overlap: prev_max={pm} first={first}"
            );
        }
        if let Some(&last) = vals.last() {
            prev_max = Some(last);
        }
    }
    assert_eq!(
        total, 10,
        "expected all 10 elements present across partitions"
    );
}

// ── Test: distributed stateful-streaming state-shard routing (two workers) ──────

/// A windowed aggregation with `.distributed(2)` over two real workers, fed two
/// micro-batches. The keyed state is sharded and merged into each worker's
/// resident `WORKER_STATE_STORE` via `MergeState` tasks. window-0/user-`a` appears
/// in both batches, so its running count only reaches 2 if the shard routes back
/// to the worker holding its first-batch state on the second batch
/// (`pin_state_shard` report-back affinity, wired into the `PipelineTask` dispatch
/// path). Without per-shard routing the second batch could land on a cold worker
/// and the count would come back 1 — the regression this guards.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_state_shard_routing() {
    let port_a = free_port();
    let port_b = free_port();
    let mut worker_a = spawn_worker(port_a);
    let mut worker_b = spawn_worker(port_b);
    wait_for_port(port_a, Duration::from_secs(10));
    wait_for_port(port_b, Duration::from_secs(10));

    let driver_out = run_driver("distributed_state", &[port_a, port_b]);
    worker_a.kill().ok();
    worker_a.wait().ok();
    worker_b.kill().ok();
    worker_b.wait().ok();

    assert!(
        driver_out.status.success(),
        "distributed_state driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );

    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from distributed_state: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });

    // window-0/a cnt=2 (ts 100 then 200, state carried across batches on one worker),
    // window-1000/b cnt=1 (ts 1500, second batch only).
    assert_eq!(
        out["cells"],
        serde_json::json!([[0, "a", 2], [1000, "b", 1]]),
        "state-shard routing mismatch — a shard's second batch did not merge into its \
         first-batch worker state"
    );
}

/// An unpaced loop of tiny jobs must not exhaust local ports or lose a worker.
///
/// The engine used to open a connection per task dispatch and per shuffle fetch, so a
/// tight loop left tens of thousands of sockets in `TIME_WAIT`; after three failed connects
/// the driver counted a healthy worker as dead and later jobs failed with "no live
/// workers". Connections are now reused, and a failure to get a local port never counts
/// against a worker. 1500 jobs are 3000 map tasks plus a shuffle every tenth job.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_unpaced_load() {
    let port_a = free_port();
    let port_b = free_port();
    let mut worker_a = spawn_worker(port_a);
    let mut worker_b = spawn_worker(port_b);
    wait_for_port(port_a, Duration::from_secs(10));
    wait_for_port(port_b, Duration::from_secs(10));

    let driver_out = run_driver("unpaced_load", &[port_a, port_b]);
    worker_a.kill().ok();
    worker_a.wait().ok();
    worker_b.kill().ok();
    worker_b.wait().ok();

    assert!(
        driver_out.status.success(),
        "unpaced_load driver failed:\nstderr: {}",
        String::from_utf8_lossy(&driver_out.stderr)
    );
    let out: serde_json::Value = serde_json::from_slice(&driver_out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from unpaced_load: {e}\nstdout: {}",
            String::from_utf8_lossy(&driver_out.stdout)
        )
    });
    assert_eq!(out["wrong"], serde_json::json!(0), "wrong results: {out}");
    assert_eq!(out["workers_before"], serde_json::json!(2));
    assert_eq!(
        out["workers_after"],
        serde_json::json!(2),
        "a worker was removed from the pool during the run: {out}"
    );
}
