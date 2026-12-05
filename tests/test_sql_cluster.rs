//! Real-process tests of distributed SQL: worker processes from the integration binary run SQL
//! stage tasks over Parquet files on a shared directory, and a driver process (scenario
//! `sql_cluster`) compares every result with plain DataFusion.
//!
//! Fault tests act between stages through the scenario's pause hook, so the fault lands at a
//! known point of the query. Invariant: a driver prints the oracle result or a typed error,
//! never a different result.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use atomic_simtest::LocalCluster;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use serde_json::Value;

// Shared with the atomic-sql differential tests, which use items this file does not.
#[allow(dead_code)]
#[path = "../crates/atomic-sql/tests/differential/data.rs"]
mod data;

fn integration_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

/// The TPC-H-shaped Parquet tables, written once per test process into a directory every worker
/// can open. Each table is four files.
fn data_dir() -> &'static Path {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().expect("data dir");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let ctx = SessionContext::new();
            data::register_tpch(&ctx, data::scale_factor(), 4);
            for table in [
                "region", "nation", "supplier", "customer", "part", "partsupp", "orders",
                "lineitem",
            ] {
                let path = dir.path().join(table);
                ctx.table(table)
                    .await
                    .expect("table")
                    .write_parquet(
                        path.to_str().expect("utf8 path"),
                        DataFrameWriteOptions::new(),
                        None,
                    )
                    .await
                    .expect("write parquet");
            }
        });
        dir
    })
    .path()
}

/// What a driver process printed.
struct DriverRun {
    success: bool,
    results: Vec<Value>,
    stderr: String,
}

impl DriverRun {
    fn result(&self, name: &str) -> &Value {
        self.results
            .iter()
            .find(|r| r["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {:#?}\n{}", self.results, self.stderr))
    }
}

struct Driver {
    child: Child,
}

fn spawn_driver(cluster: &LocalCluster, env: &[(&str, String)]) -> Driver {
    spawn_driver_from(&integration_bin(), cluster, env)
}

fn spawn_driver_from(binary: &Path, cluster: &LocalCluster, env: &[(&str, String)]) -> Driver {
    let workers = cluster
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut command = Command::new(binary);
    command
        .args(["sql_cluster", "--driver", "--workers", &workers])
        .env("RUST_LOG", "warn")
        .env("ATOMIC_SQL_DATA", data_dir())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (key, value) in env {
        command.env(key, value);
    }
    Driver {
        child: command.spawn().expect("spawn driver"),
    }
}

impl Driver {
    /// Read the driver's output to the end, calling `on_event` for every `EVENT` line, and
    /// fail the test if it does not finish within `within`.
    fn finish(mut self, within: Duration, mut on_event: impl FnMut(&str)) -> DriverRun {
        let stdout = self.child.stdout.take().expect("stdout");
        let stderr = self.child.stderr.take().expect("stderr");
        let stderr_reader = std::thread::spawn(move || {
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut { stderr }, &mut text);
            text
        });
        let pid = self.child.id();
        let deadline = Instant::now() + within;
        let watchdog = std::thread::spawn(move || {
            while Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(100));
                if !process_alive(pid) {
                    return false;
                }
            }
            let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
            true
        });

        let mut results = Vec::new();
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some(event) = line.strip_prefix("EVENT ") {
                on_event(event);
            } else if let Some(result) = line.strip_prefix("RESULT ") {
                results.push(serde_json::from_str(result).expect("result json"));
            }
        }
        let status = self.child.wait().expect("driver exit");
        let timed_out = watchdog.join().expect("watchdog");
        assert!(!timed_out, "driver did not finish within {within:?}");
        DriverRun {
            success: status.success(),
            results,
            stderr: stderr_reader.join().expect("stderr reader"),
        }
    }
}

fn process_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn run(cluster: &LocalCluster, env: &[(&str, String)], within: Duration) -> DriverRun {
    spawn_driver(cluster, env).finish(within, |_| {})
}

fn queries(names: &str) -> (&'static str, String) {
    ("ATOMIC_SQL_QUERIES", names.to_string())
}

fn worker_name(cluster: &LocalCluster, index: usize) -> String {
    format!("worker-{}", cluster.endpoint(index).port())
}

const WITHIN: Duration = Duration::from_secs(240);

/// Every stage of every result ran on workers, nothing but the final stage returned bytes to
/// the driver, and the answer matches plain DataFusion.
fn assert_correct_on_workers(run: &DriverRun, cluster: &LocalCluster, names: &[&str]) {
    assert!(run.success, "driver failed: {}", run.stderr);
    let known: Vec<String> = (0..cluster.len())
        .map(|i| worker_name(cluster, i))
        .collect();
    for name in names {
        let result = run.result(name);
        assert_eq!(result["ok"], true, "{name}: {}", result["diff"]);
        assert_eq!(result["placement"], "Workers", "{name}");
        let stages = result["stages"].as_array().expect("stages");
        assert!(!stages.is_empty(), "{name}: no stages");
        for (position, stage) in stages.iter().enumerate() {
            let tasks = stage["tasks"].as_u64().expect("tasks");
            let ran: u64 = stage["workers"]
                .as_object()
                .expect("workers")
                .iter()
                .map(|(worker, count)| {
                    assert!(known.contains(worker), "{name}: ran on {worker}");
                    count.as_u64().expect("count")
                })
                .sum();
            assert_eq!(
                ran, tasks,
                "{name}: stage {position} tasks not all on workers"
            );
            if position + 1 < stages.len() {
                assert_eq!(
                    stage["bytes_to_driver"], 0,
                    "{name}: a non-final stage returned data to the driver"
                );
            }
        }
    }
}

/// The whole TPC-H-shaped corpus (62 queries: joins, aggregates, windows, set operations,
/// subqueries) with 1, 2 and 3 workers, each result compared with plain DataFusion.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_corpus_workers() {
    for workers in [1, 2, 3] {
        let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let started = Instant::now();
        let run = run(&cluster, &[], WITHIN);
        let ms = |key: &str| -> u64 {
            run.results
                .iter()
                .filter_map(|r| r[key].as_u64())
                .sum::<u64>()
        };
        println!(
            "{workers} worker(s): {} queries in {:?}; summed query time: plain DataFusion on the \
             driver {} ms, distributed {} ms",
            run.results.len(),
            started.elapsed(),
            ms("oracle_ms"),
            ms("distributed_ms")
        );
        let names: Vec<&str> = run
            .results
            .iter()
            .map(|r| r["name"].as_str().expect("name"))
            .collect();
        assert!(names.len() >= 60, "only {} results", names.len());
        assert_correct_on_workers(&run, &cluster, &names);
    }
}

/// Placement: the scan and the partial aggregate of an aggregate query run in the first
/// stage, on workers, as one task per file group; that stage returns nothing to the driver,
/// and the final stage returns only the few result rows.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_placement_workers() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[queries("q1_pricing_summary,scan_filter_project")],
        WITHIN,
    );
    assert!(run.success, "{}", run.stderr);

    let q1 = run.result("q1_pricing_summary");
    let plan = q1["plan"].as_str().expect("plan");
    let first_stage = plan.split("Stage 2").next().expect("first stage");
    assert!(first_stage.contains("DataSourceExec"), "{plan}");
    assert!(first_stage.contains("mode=Partial"), "{plan}");
    let stages = q1["stages"].as_array().expect("stages");
    assert!(
        stages[0]["tasks"].as_u64().expect("tasks") >= 2,
        "scan not split"
    );
    assert_eq!(
        stages[0]["workers"].as_object().expect("workers").len(),
        2,
        "scan tasks did not spread over both workers"
    );
    assert_eq!(stages[0]["bytes_to_driver"], 0);
    let final_bytes = stages.last().expect("stages")["bytes_to_driver"]
        .as_u64()
        .expect("bytes");
    assert!(final_bytes > 0 && final_bytes < 100_000, "{final_bytes}");

    // A plain scan returns its rows through the final stage only: no scan partition is
    // pulled to the driver ahead of it.
    let scan = run.result("scan_filter_project");
    for stage in scan["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .rev()
        .skip(1)
    {
        assert_eq!(stage["bytes_to_driver"], 0);
    }
}

/// A stage-finished event: `finished <stage> <json stats>`.
fn finished_stats(event: &str) -> Option<(u32, Value)> {
    let rest = event.strip_prefix("finished ")?;
    let (stage, stats) = rest.split_once(' ')?;
    Some((stage.parse().ok()?, serde_json::from_str(stats).ok()?))
}

/// The worker that ran the most tasks of a finished stage, as `(index, tasks)`.
fn busiest_worker(cluster: &LocalCluster, stats: &Value) -> (usize, u64) {
    (0..cluster.len())
        .map(|i| {
            let ran = stats["workers"][worker_name(cluster, i)]
                .as_u64()
                .unwrap_or(0);
            (i, ran)
        })
        .max_by_key(|(_, ran)| *ran)
        .expect("workers")
}

fn stage_of(result: &Value, stage: u32) -> &Value {
    result["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .find(|s| s["stage"] == stage)
        .unwrap_or_else(|| panic!("no stage {stage}: {result}"))
}

/// Pause between the first and second stage of q1 and run `fault` on the cluster then.
/// Returns the run and the number of stage-1 map outputs the busiest worker held.
fn run_with_fault_after_map(
    cluster: &mut LocalCluster,
    fault: impl Fn(&mut LocalCluster, usize),
    within: Duration,
    extra: &[(&str, String)],
) -> (DriverRun, u64) {
    let mut env = vec![
        queries("q1_pricing_summary"),
        ("ATOMIC_SQL_PAUSE_STAGE", "1".to_string()),
        ("ATOMIC_SQL_PAUSE_MS", "2500".to_string()),
    ];
    env.extend(extra.iter().cloned());
    let mut lost = 0;
    let driver = spawn_driver(cluster, &env);
    let run = driver.finish(within, |event| {
        if let Some((1, stats)) = finished_stats(event) {
            let (victim, ran) = busiest_worker(cluster, &stats);
            lost = ran;
            fault(cluster, victim);
        }
    });
    (run, lost)
}

/// T12-04: a worker killed after the map stage. Only the map tasks it held rerun.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_after_map() {
    for workers in [2, 3] {
        let mut cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let (run, lost) = run_with_fault_after_map(
            &mut cluster,
            |cluster, victim| cluster.kill(victim).expect("kill"),
            WITHIN,
            &[],
        );
        assert!(run.success, "{}", run.stderr);
        let result = run.result("q1_pricing_summary");
        assert_eq!(result["ok"], true, "{workers} workers: {result}");
        assert!(lost > 0, "the victim held no map output");
        let map = stage_of(result, 1);
        assert_eq!(map["reruns"], lost, "{workers} workers: {map}");
        assert_eq!(
            map["dispatched"].as_u64().expect("dispatched"),
            map["tasks"].as_u64().expect("tasks") + lost,
            "only the lost tasks are dispatched again: {map}"
        );
        assert_eq!(stage_of(result, 3)["reruns"], 0);
    }
}

/// T12-08: a worker that restarts empty on its old port. Its outputs are gone, and the
/// scheduler must not read the empty store as live.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_restart_empty() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let (run, lost) = run_with_fault_after_map(
        &mut cluster,
        |cluster, victim| cluster.restart(victim).expect("restart"),
        WITHIN,
        &[],
    );
    assert!(run.success, "{}", run.stderr);
    let result = run.result("q1_pricing_summary");
    assert_eq!(result["ok"], true, "{result}");
    assert!(lost > 0, "the victim held no map output");
    assert_eq!(stage_of(result, 1)["reruns"], lost, "{result}");
}

/// T12-09: every worker gone between stages. The driver reports a typed error well within
/// its query timeout, and prints no result.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_all() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let started = Instant::now();
    let (run, _) = run_with_fault_after_map(
        &mut cluster,
        |cluster, _| {
            for index in 0..cluster.len() {
                cluster.kill(index).expect("kill");
            }
        },
        Duration::from_secs(90),
        &[("ATOMIC_SQL_TIMEOUT_MS", "60000".to_string())],
    );
    let result = run.result("q1_pricing_summary");
    assert!(
        result.get("ok").is_none(),
        "a result without workers: {result}"
    );
    assert!(
        ["distributed", "timeout"].contains(&result["error_kind"].as_str().expect("kind")),
        "{result}"
    );
    assert!(started.elapsed() < Duration::from_secs(80));
}

/// T12-05, T12-06 and T12-07: a worker killed while a later stage runs, at several offsets
/// from the stage's start (the first moments are the fetch of its inputs). The job returns
/// the oracle's answer, rerunning what was lost, or a typed error.
fn kill_during(stage: &str, delays_ms: &[u64]) {
    for delay_ms in delays_ms {
        let mut cluster = LocalCluster::start(&integration_bin(), 3).expect("cluster");
        let trigger = format!("started {stage}");
        let mut killed = false;
        let driver = spawn_driver(&cluster, &[queries("q3_shipping_priority")]);
        let run = driver.finish(WITHIN, |event| {
            if event == trigger && !killed {
                killed = true;
                std::thread::sleep(Duration::from_millis(*delay_ms));
                cluster.kill(0).expect("kill");
            }
        });
        assert!(killed, "stage {stage} never started");
        assert!(run.success, "{}", run.stderr);
        let result = run.result("q3_shipping_priority");
        if result.get("ok").is_some() {
            assert_eq!(result["ok"], true, "kill at +{delay_ms} ms: {result}");
        } else {
            assert!(result["error_kind"] == "distributed", "{result}");
        }
    }
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_mid_reduce() {
    kill_during("3", &[0, 150, 500]);
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_kill_in_fetch() {
    kill_during("5", &[0, 20, 80]);
}

/// CPU seconds the worker processes have used so far.
fn cpu_seconds(cluster: &LocalCluster) -> f64 {
    (0..cluster.len())
        .filter_map(|i| cluster.pid(i))
        .map(|pid| {
            let output = Command::new("ps")
                .args(["-o", "cputime=", "-p", &pid.to_string()])
                .output()
                .expect("ps");
            parse_cputime(String::from_utf8_lossy(&output.stdout).trim())
        })
        .sum()
}

/// `ps` prints `H:MM:SS`, `M:SS.cc` or `D-HH:MM:SS`.
fn parse_cputime(text: &str) -> f64 {
    text.rsplit(['-', ':'])
        .zip([1.0, 60.0, 3600.0, 86400.0])
        .map(|(part, unit)| part.parse::<f64>().unwrap_or(0.0) * unit)
        .sum()
}

/// Workers burn no CPU: the running tasks stopped.
fn assert_workers_idle(cluster: &LocalCluster, what: &str) {
    std::thread::sleep(Duration::from_secs(2));
    let before = cpu_seconds(cluster);
    std::thread::sleep(Duration::from_secs(4));
    let burned = cpu_seconds(cluster) - before;
    assert!(
        burned < 1.5,
        "{what}: workers still burned {burned:.1}s of CPU"
    );
}

/// A query no cluster finishes in a test's lifetime: one partition of 400 billion values.
const FOREVER: &str = "SELECT SUM(value) FROM generate_series(1, 400000000000)";

/// T12-11: cancelling the job stops the tasks on the workers, not only on the driver.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_cancel_workers() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            ("ATOMIC_SQL_SQL", FOREVER.to_string()),
            ("ATOMIC_SQL_CANCEL_MS", "2500".to_string()),
        ],
        Duration::from_secs(60),
    );
    assert_eq!(
        run.result("literal")["error_kind"],
        "cancelled",
        "{}",
        run.stderr
    );
    assert_workers_idle(&cluster, "after cancel");
}

/// The same, when the driver dies instead of cancelling: workers notice the closed connection.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_driver_killed() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let mut driver = spawn_driver(&cluster, &[("ATOMIC_SQL_SQL", FOREVER.to_string())]);
    std::thread::sleep(Duration::from_secs(4));
    assert!(cpu_seconds(&cluster) > 1.0, "the query never started");
    driver.child.kill().expect("kill driver");
    driver.child.wait().expect("reap driver");
    assert_workers_idle(&cluster, "after the driver died");
}

/// The query timeout stops worker tasks too.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_timeout_workers() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            ("ATOMIC_SQL_SQL", FOREVER.to_string()),
            ("ATOMIC_SQL_TIMEOUT_MS", "2500".to_string()),
        ],
        Duration::from_secs(60),
    );
    assert_eq!(
        run.result("literal")["error_kind"],
        "timeout",
        "{}",
        run.stderr
    );
    assert_workers_idle(&cluster, "after timeout");
}

fn assert_cluster_serves(cluster: &LocalCluster) {
    let run = run(cluster, &[queries("q6_forecast_revenue")], WITHIN);
    assert_correct_on_workers(&run, cluster, &["q6_forecast_revenue"]);
}

/// T12-10: a query that needs far more memory than its budget fails with a typed error, and
/// the workers keep running and serve the next query.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_memory_bomb() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            (
                "ATOMIC_SQL_SQL",
                "SELECT array_agg(value) FROM generate_series(1, 100000000)".to_string(),
            ),
            ("ATOMIC_SQL_MEMORY_BYTES", (8 << 20).to_string()),
        ],
        Duration::from_secs(120),
    );
    assert_eq!(
        run.result("literal")["error_kind"],
        "memory",
        "{}",
        run.stderr
    );
    for index in 0..cluster.len() {
        assert!(
            cluster.is_running(index).expect("status"),
            "worker {index} died"
        );
    }
    assert_cluster_serves(&cluster);
}

/// T12-12: a result over the row cap is a typed error, never a truncated result.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_row_cap() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            (
                "ATOMIC_SQL_SQL",
                "SELECT l_orderkey FROM lineitem".to_string(),
            ),
            ("ATOMIC_SQL_MAX_ROWS", "10".to_string()),
        ],
        WITHIN,
    );
    assert_eq!(
        run.result("literal")["error_kind"],
        "rows",
        "{}",
        run.stderr
    );
    assert_cluster_serves(&cluster);
}

/// A scalar UDF registered with `register_scalar_udf!` in the shared binary runs on both
/// workers: the plan names it, each worker builds it from its own registry, and the rows match
/// plain DataFusion running the same function.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_udf_workers() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            (
                "ATOMIC_SQL_SQL",
                "SELECT l_returnflag, SUM(double_it(l_orderkey)) AS s, COUNT(*) AS n \
                 FROM lineitem GROUP BY l_returnflag"
                    .to_string(),
            ),
            ("ATOMIC_SQL_ORACLE", "1".to_string()),
        ],
        WITHIN,
    );
    assert!(run.success, "driver failed: {}", run.stderr);
    let result = run.result("literal");
    assert_eq!(result["ok"], true, "{}: {}", result["diff"], run.stderr);
    assert_eq!(result["placement"], "Workers");
    assert!(
        result["rows"].as_u64().expect("rows") >= 2,
        "no grouped rows came back: {result}"
    );
    let first = &result["stages"].as_array().expect("stages")[0];
    assert_eq!(
        first["workers"].as_object().expect("workers").len(),
        2,
        "the scan did not use both workers"
    );
}

/// A plan that names a UDF the workers do not know fails with a typed stage error instead of
/// running something else. The driver registers `ghost` in its own session only.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_udf_unknown() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let run = run(
        &cluster,
        &[
            (
                "ATOMIC_SQL_SQL",
                "SELECT ghost(l_orderkey) FROM lineitem".to_string(),
            ),
            ("ATOMIC_SQL_GHOST", "1".to_string()),
        ],
        WITHIN,
    );
    let result = run.result("literal");
    assert_eq!(result["error_kind"], "stage", "{result} {}", run.stderr);
    assert!(
        result["error"].as_str().expect("error").contains("ghost"),
        "{result}"
    );
}

/// A build of the integration binary for another CPU architecture, named by `variable`. On an
/// arm64 Mac, `cargo build --release -p atomic-engine --bin integration --target
/// x86_64-apple-darwin` makes one that runs under Rosetta. Unset means there is no second
/// architecture to test with.
fn foreign_bin(variable: &str) -> Option<PathBuf> {
    let path = PathBuf::from(std::env::var_os(variable)?);
    assert!(path.is_file(), "{variable} does not name a file");
    Some(path)
}

/// Workers built for another architecture than the driver run the whole corpus and agree with
/// plain DataFusion: a hash join or aggregate buckets rows the same way on both sides.
/// Set `ATOMIC_TEST_WORKER_BIN` to the other-architecture binary.
#[test]
#[ignore = "requires pre-built integration binaries for two architectures"]
fn test_mixed_workers() {
    let Some(worker_bin) = foreign_bin("ATOMIC_TEST_WORKER_BIN") else {
        eprintln!("ATOMIC_TEST_WORKER_BIN is not set; skipping");
        return;
    };
    for workers in [1, 2, 3] {
        let cluster = LocalCluster::start(&worker_bin, workers).expect("cluster");
        let run = spawn_driver_from(&integration_bin(), &cluster, &[]).finish(WITHIN, |_| {});
        let names: Vec<&str> = run
            .results
            .iter()
            .map(|r| r["name"].as_str().expect("name"))
            .collect();
        assert!(names.len() >= 60, "only {} results", names.len());
        assert_correct_on_workers(&run, &cluster, &names);
    }
}

/// The reverse: a driver built for another architecture than its workers.
/// Set `ATOMIC_TEST_DRIVER_BIN` to the other-architecture binary.
#[test]
#[ignore = "requires pre-built integration binaries for two architectures"]
fn test_mixed_driver() {
    let Some(driver_bin) = foreign_bin("ATOMIC_TEST_DRIVER_BIN") else {
        eprintln!("ATOMIC_TEST_DRIVER_BIN is not set; skipping");
        return;
    };
    for workers in [1, 2, 3] {
        let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let run = spawn_driver_from(&driver_bin, &cluster, &[]).finish(WITHIN, |_| {});
        let names: Vec<&str> = run
            .results
            .iter()
            .map(|r| r["name"].as_str().expect("name"))
            .collect();
        assert!(names.len() >= 60, "only {} results", names.len());
        assert_correct_on_workers(&run, &cluster, &names);
    }
}

const GROUPED_UDAF: &str = "SELECT l_returnflag, l_linestatus, \
     weighted_avg(l_extendedprice, l_quantity) AS wa, pop_var(l_extendedprice) AS v, \
     COUNT(*) AS n FROM lineitem GROUP BY l_returnflag, l_linestatus";

const GLOBAL_UDAF: &str = "SELECT weighted_avg(l_extendedprice, l_discount + 1) AS wa, pop_var(l_quantity) AS v FROM lineitem";

/// An aggregate UDF with multi-field state runs as partial aggregates on both workers; the
/// final stage merges the state columns that crossed the shuffle, and the answer equals the
/// same UDAF in one plain DataFusion session.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_udaf_workers() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    for query in [GROUPED_UDAF, GLOBAL_UDAF] {
        let run = run(
            &cluster,
            &[
                ("ATOMIC_SQL_SQL", query.to_string()),
                ("ATOMIC_SQL_ORACLE", "1".to_string()),
            ],
            WITHIN,
        );
        assert!(run.success, "driver failed: {}", run.stderr);
        let result = run.result("literal");
        assert_eq!(
            result["ok"], true,
            "{query}: {} {}",
            result["diff"], run.stderr
        );
        assert_eq!(result["placement"], "Workers", "{query}");
        let plan = result["plan"].as_str().expect("plan");
        assert!(plan.contains("mode=Partial"), "{plan}");
        assert!(plan.contains("weighted_avg"), "{plan}");
        let first = &result["stages"].as_array().expect("stages")[0];
        assert_eq!(
            first["workers"].as_object().expect("workers").len(),
            2,
            "{query}: the scan did not use both workers"
        );
    }
}

const TOKEN: &str = "script-udf-cluster-token";

/// A JavaScript and a Python UDF, declared the way the scenario reads them.
fn script_udfs() -> String {
    serde_json::json!([
        {
            "name": "net_js",
            "language": "js",
            "source": "(price, discount) => price * (1 - discount)",
            "arg_types": ["float64", "float64"],
            "return_type": "float64"
        },
        {
            "name": "net_py",
            "language": "python",
            "source": "lambda price, discount: price * (1 - discount)",
            "arg_types": ["float64", "float64"],
            "return_type": "float64"
        },
        {
            "name": "key_js",
            "language": "js",
            "source": "(order, line) => order * 100 + line",
            "arg_types": ["int64", "int64"],
            "return_type": "int64"
        },
        {
            "name": "flag_py",
            "language": "python",
            "source": "lambda flag, line: None if line is None else flag + '-' + str(line)",
            "arg_types": ["utf8", "int64"],
            "return_type": "utf8"
        }
    ])
    .to_string()
}

const SCRIPT_AGG: &str = "SELECT l_returnflag, SUM(net_js(l_extendedprice, l_discount)) AS js, \
     SUM(net_py(l_extendedprice, l_discount)) AS py FROM lineitem GROUP BY l_returnflag";

const SCRIPT_ROWS: &str = "SELECT l_orderkey, key_js(l_orderkey, l_linenumber) AS k, \
     flag_py(l_returnflag, l_linenumber) AS f FROM lineitem WHERE l_orderkey < 300";

/// Both languages run on the workers (opted in with the gate and a token), and the results
/// equal the same functions evaluated in one local session.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_script_workers() {
    let cluster = LocalCluster::start_with_env(
        &integration_bin(),
        2,
        &[
            ("ATOMIC_ALLOW_CODE_SHIPPING", "1"),
            ("ATOMIC_AUTH_TOKEN", TOKEN),
        ],
    )
    .expect("cluster");
    for query in [SCRIPT_AGG, SCRIPT_ROWS] {
        let run = run(
            &cluster,
            &[
                ("ATOMIC_SQL_SQL", query.to_string()),
                ("ATOMIC_SQL_ORACLE", "1".to_string()),
                ("ATOMIC_SQL_SCRIPT_UDFS", script_udfs()),
                ("ATOMIC_AUTH_TOKEN", TOKEN.to_string()),
            ],
            WITHIN,
        );
        assert!(run.success, "driver failed: {}", run.stderr);
        let result = run.result("literal");
        assert_eq!(
            result["ok"], true,
            "{query}: {} {}",
            result["diff"], run.stderr
        );
        assert_eq!(result["placement"], "Workers", "{query}");
        assert!(
            result["rows"].as_u64().expect("rows") > 0,
            "{query}: no rows"
        );
        let stages = result["stages"].as_array().expect("stages");
        assert!(
            stages
                .iter()
                .any(|stage| stage["workers"].as_object().expect("workers").len() == 2),
            "{query}: no stage used both workers"
        );
    }
}

/// Without the gate a worker refuses the plan with a typed error, never a silent skip, and
/// keeps serving: a plan without scripts runs on the same cluster right after.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_script_gate_off() {
    for (workers_env, kind) in [
        (vec![], "code_shipping_disabled"),
        (
            vec![("ATOMIC_ALLOW_CODE_SHIPPING", "1")],
            "code_shipping_no_token",
        ),
    ] {
        let cluster =
            LocalCluster::start_with_env(&integration_bin(), 2, &workers_env).expect("cluster");
        let run = run(
            &cluster,
            &[
                ("ATOMIC_SQL_SQL", SCRIPT_AGG.to_string()),
                ("ATOMIC_SQL_SCRIPT_UDFS", script_udfs()),
            ],
            WITHIN,
        );
        let result = run.result("literal");
        assert_eq!(
            result["error_kind"], "code_shipping_disabled",
            "{result} {}",
            run.stderr
        );
        assert!(
            result["error"].as_str().expect("error").contains(kind),
            "{kind}: {result}"
        );

        let after = run_plain(&cluster);
        assert_eq!(after["ok"], true, "{after}");
    }
}

fn run_plain(cluster: &LocalCluster) -> Value {
    let run = run(
        cluster,
        &[
            (
                "ATOMIC_SQL_SQL",
                "SELECT COUNT(*) FROM lineitem".to_string(),
            ),
            ("ATOMIC_SQL_ORACLE", "1".to_string()),
        ],
        WITHIN,
    );
    run.result("literal").clone()
}
