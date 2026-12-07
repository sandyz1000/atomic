//! Real-process tests of SQL tables that live on the workers: RDD tables, cached query
//! results and object stores. Worker processes from the integration binary hold the table
//! partitions; a driver process (scenario `sql_cluster`, scripted through `ATOMIC_SQL_SCRIPT`)
//! registers tables, queries them, and compares every answer with plain DataFusion.
//!
//! Fault tests act between steps: the driver prints `EVENT wait <label>` and blocks until the
//! test has killed or restarted a worker and answers on its stdin. Invariant: a driver prints
//! the oracle's answer or a typed error, never a different answer.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use atomic_simtest::LocalCluster;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::execution::context::SessionContext;
use serde_json::{Value, json};

// Shared with the atomic-sql differential tests, which use items this file does not.
#[allow(dead_code)]
#[path = "../crates/atomic-sql/tests/differential/data.rs"]
mod data;

const WITHIN: Duration = Duration::from_secs(240);

fn integration_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

/// The TPC-H-shaped Parquet tables, written once per test process into a directory every
/// worker can open.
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

    fn all(&self, name: &str) -> Vec<&Value> {
        self.results.iter().filter(|r| r["name"] == name).collect()
    }
}

struct Driver {
    child: Child,
    stdin: ChildStdin,
}

fn spawn_driver(cluster: &LocalCluster, script: &Value, env: &[(&str, String)]) -> Driver {
    let workers = cluster
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut command = Command::new(integration_bin());
    command
        .args(["sql_cluster", "--driver", "--workers", &workers])
        .env("RUST_LOG", "warn")
        .env("ATOMIC_SQL_DATA", data_dir())
        .env("ATOMIC_SQL_SCRIPT", script.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (key, value) in env {
        command.env(key, value);
    }
    let mut child = command.spawn().expect("spawn driver");
    let stdin = child.stdin.take().expect("stdin");
    Driver { child, stdin }
}

impl Driver {
    /// Read the driver's output to the end. `on_event` sees every `EVENT` line and may answer
    /// a `wait` through the driver's stdin. Fails the test if the driver outlives `within`.
    fn finish(
        mut self,
        within: Duration,
        mut on_event: impl FnMut(&str, &mut ChildStdin),
    ) -> DriverRun {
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
                on_event(event, &mut self.stdin);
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

fn answer(stdin: &mut ChildStdin) {
    writeln!(stdin, "go").expect("answer the driver");
    stdin.flush().expect("flush");
}

/// Run a script that never waits.
fn run(cluster: &LocalCluster, script: &Value, env: &[(&str, String)]) -> DriverRun {
    spawn_driver(cluster, script, env).finish(WITHIN, |_, _| {})
}

fn worker_name(cluster: &LocalCluster, index: usize) -> String {
    format!("worker-{}", cluster.endpoint(index).port())
}

/// Partitions per worker, from a `locations` array. A `null` entry fails the test.
fn holders(locations: &Value) -> BTreeMap<String, u64> {
    let mut held = BTreeMap::new();
    for location in locations.as_array().expect("locations") {
        let worker = location["worker"]
            .as_str()
            .unwrap_or_else(|| panic!("a partition has no holder: {locations}"));
        *held.entry(worker.to_string()).or_default() += 1;
    }
    held
}

fn stage_of(result: &Value, stage: u32) -> &Value {
    result["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .find(|s| s["stage"] == stage)
        .unwrap_or_else(|| panic!("no stage {stage}: {result}"))
}

/// Tasks per worker of one stage.
fn ran_on(result: &Value, stage: u32) -> BTreeMap<String, u64> {
    stage_of(result, stage)["workers"]
        .as_object()
        .expect("workers")
        .iter()
        .map(|(worker, count)| (worker.clone(), count.as_u64().expect("count")))
        .collect()
}

/// The answer matches the oracle, ran on workers, and no stage but the last returned data.
fn assert_correct(result: &Value, name: &str) {
    assert_eq!(result["ok"], true, "{name}: {}", result["diff"]);
    assert_eq!(result["placement"], "Workers", "{name}");
    let stages = result["stages"].as_array().expect("stages");
    for stage in &stages[..stages.len() - 1] {
        assert_eq!(
            stage["bytes_to_driver"], 0,
            "{name}: a non-final stage returned data to the driver"
        );
    }
}

fn rdd_tables() -> Value {
    json!({"op": "rdd", "tables": ["lineitem", "orders"], "partitions": 4})
}

fn query(name: &str) -> Value {
    json!({"op": "query", "name": name})
}

/// The scan stage of a query over an RDD table ran exactly where the table's partitions live,
/// and the data did not pass through the driver.
fn assert_scan_on_holders(result: &Value, held: &BTreeMap<String, u64>) {
    let plan = result["plan"].as_str().expect("plan");
    let first_stage = plan.split("Stage 2").next().expect("first stage");
    assert!(first_stage.contains("TableScanExec"), "{plan}");
    assert!(!plan.contains("RddScanExec"), "{plan}");
    assert_eq!(
        &ran_on(result, 1),
        held,
        "scan tasks did not run on holders"
    );
    // Unless the scan is the whole query, its rows stay on the workers.
    if result["stages"].as_array().expect("stages").len() > 1 {
        assert_eq!(stage_of(result, 1)["bytes_to_driver"], 0);
    }
}

/// An RDD table is registered on 1, 2 and 3 workers, scanned where its partitions live, and
/// every answer matches plain DataFusion.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_rdd_workers() {
    for workers in [1, 2, 3] {
        let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let script = json!([
            rdd_tables(),
            query("scan_filter_project"),
            query("q1_pricing_summary"),
            query("q3_shipping_priority"),
            query("q12_shipping_modes"),
            {"op": "sql", "name": "rdd_file_join", "sql":
                "SELECT c_mktsegment, count(*) AS n, sum(o_totalprice) AS total \
                 FROM orders JOIN customer ON o_custkey = c_custkey GROUP BY c_mktsegment"},
        ]);
        let run = run(&cluster, &script, &[]);
        assert!(run.success, "{workers} worker(s): {}", run.stderr);
        let held = holders(&run.result("rdd:lineitem")["locations"]);
        assert_eq!(held.values().sum::<u64>(), 4, "{held:?}");
        assert_eq!(
            held.len(),
            workers.min(4),
            "partitions did not spread: {held:?}"
        );
        for name in [
            "scan_filter_project",
            "q1_pricing_summary",
            "q3_shipping_priority",
            "q12_shipping_modes",
            "rdd_file_join",
        ] {
            assert_correct(run.result(name), &format!("{workers} workers: {name}"));
        }
        assert_scan_on_holders(run.result("scan_filter_project"), &held);
        assert_scan_on_holders(run.result("q1_pricing_summary"), &held);
    }
}

/// The worker holding some partitions is killed. The next query recomputes them from the RDD
/// lineage, retries the scans, and returns the oracle's rows.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_rdd_kill() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let script = json!([
        rdd_tables(),
        query("q6_forecast_revenue"),
        {"op": "wait", "label": "kill"},
        query("q1_pricing_summary"),
        {"op": "locations", "table": "lineitem"},
    ]);
    let driver = spawn_driver(&cluster, &script, &[]);
    let victim = worker_name(&cluster, 0);
    let run = driver.finish(WITHIN, |event, stdin| {
        if event == "wait kill" {
            cluster.kill(0).expect("kill");
            answer(stdin);
        }
    });
    assert!(run.success, "{}", run.stderr);
    let lost = holders(&run.result("rdd:lineitem")["locations"])
        .get(&victim)
        .copied()
        .expect("the victim held no partition");
    let result = run.result("q1_pricing_summary");
    assert_eq!(result["ok"], true, "{result}");
    let scan = stage_of(result, 1);
    assert!(
        scan["dispatched"].as_u64().expect("dispatched")
            >= scan["tasks"].as_u64().expect("tasks") + lost,
        "lost partitions were not retried: {scan}"
    );
    let after = holders(&run.result("locations:lineitem")["locations"]);
    assert!(!after.contains_key(&victim), "{after:?}");
    assert_eq!(after.values().sum::<u64>(), 4);
}

/// A worker restarts empty on its old port. Its partitions are gone, and the scheduler must
/// not read the empty cache as live: the answer is the oracle's, after a recompute.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_rdd_restart() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let script = json!([
        rdd_tables(),
        {"op": "wait", "label": "restart"},
        query("q1_pricing_summary"),
        query("scan_filter_project"),
    ]);
    let driver = spawn_driver(&cluster, &script, &[]);
    let run = driver.finish(WITHIN, |event, stdin| {
        if event == "wait restart" {
            cluster.restart(1).expect("restart");
            answer(stdin);
        }
    });
    assert!(run.success, "{}", run.stderr);
    for name in ["q1_pricing_summary", "scan_filter_project"] {
        assert_eq!(run.result(name)["ok"], true, "{}", run.result(name));
    }
    let scan = stage_of(run.result("q1_pricing_summary"), 1);
    assert!(
        scan["dispatched"].as_u64().expect("dispatched") > scan["tasks"].as_u64().expect("tasks"),
        "the empty worker's partitions were not rebuilt: {scan}"
    );
}

const REVENUE: &str = "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue \
                       FROM lineitem GROUP BY l_orderkey";

const REVENUE_BY_PRIORITY: &str = "SELECT o_orderpriority, count(*) AS n, sum(revenue) AS r \
     FROM revenue JOIN orders ON l_orderkey = o_orderkey GROUP BY o_orderpriority";

const REVENUE_BY_SEGMENT: &str = "SELECT c_mktsegment, count(*) AS n, sum(revenue) AS r \
     FROM revenue JOIN orders ON l_orderkey = o_orderkey \
     JOIN customer ON o_custkey = c_custkey GROUP BY c_mktsegment";

/// A query result is stored on the workers by its final stage, returns nothing to the driver,
/// is queried by two later queries (one joins it to an RDD table and a Parquet file), and the
/// scan of the cached table runs where its partitions are.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_cached_workers() {
    for workers in [1, 2, 3] {
        let cluster = LocalCluster::start(&integration_bin(), workers).expect("cluster");
        let script = json!([
            rdd_tables(),
            {"op": "cache", "table": "revenue", "sql": REVENUE},
            {"op": "sql", "name": "by_priority", "sql": REVENUE_BY_PRIORITY},
            {"op": "sql", "name": "by_segment", "sql": REVENUE_BY_SEGMENT},
            {"op": "sql", "name": "scan_cached", "sql":
                "SELECT l_orderkey, revenue FROM revenue WHERE revenue > 1000"},
        ]);
        let run = run(&cluster, &script, &[]);
        assert!(run.success, "{workers} worker(s): {}", run.stderr);
        let cached = run.result("cache:revenue");
        assert_eq!(cached["placement"], "Workers", "{cached}");
        for stage in cached["stages"].as_array().expect("stages") {
            assert_eq!(
                stage["bytes_to_driver"], 0,
                "the table creation returned data to the driver: {cached}"
            );
        }
        let held = holders(&cached["locations"]);
        assert_eq!(
            held.values().sum::<u64>(),
            cached["partitions"].as_u64().expect("partitions")
        );
        for name in ["by_priority", "by_segment", "scan_cached"] {
            assert_correct(run.result(name), &format!("{workers} workers: {name}"));
        }
        let scan = run.result("scan_cached");
        assert!(
            scan["plan"]
                .as_str()
                .expect("plan")
                .contains("stage_output")
        );
        assert_eq!(
            &ran_on(scan, 1),
            &held,
            "cached scan did not run on holders"
        );
    }
}

/// Dropping a cached table frees the worker storage: the shuffle servers that served its
/// partitions no longer have them, and the table is gone from the catalog.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_cached_drop() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let script = json!([
        rdd_tables(),
        {"op": "cache", "table": "revenue", "sql": REVENUE},
        {"op": "probe", "table": "revenue"},
        {"op": "drop", "table": "revenue"},
        {"op": "probe", "table": "revenue"},
        {"op": "sql", "name": "after_drop", "sql": "SELECT count(*) FROM revenue"},
    ]);
    let run = run(&cluster, &script, &[]);
    assert!(run.success, "{}", run.stderr);
    let probes = run.all("probe:revenue");
    assert_eq!(probes.len(), 2);
    assert_eq!(probes[0]["stored"], true, "the table was not stored");
    assert_eq!(
        probes[1]["stored"], false,
        "the drop left data on the workers"
    );
    assert_eq!(run.result("drop:revenue")["dropped"], "revenue");
    assert!(run.result("after_drop").get("error_kind").is_some());
}

/// Cached partitions die with their worker. The next query reruns only their producing tasks
/// from the stored plan and returns the oracle's rows.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_cached_kill() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let script = json!([
        rdd_tables(),
        {"op": "cache", "table": "revenue", "sql": REVENUE},
        {"op": "wait", "label": "kill"},
        {"op": "sql", "name": "by_priority", "sql": REVENUE_BY_PRIORITY},
        {"op": "locations", "table": "revenue"},
    ]);
    let driver = spawn_driver(&cluster, &script, &[]);
    let victim = worker_name(&cluster, 0);
    let run = driver.finish(WITHIN, |event, stdin| {
        if event == "wait kill" {
            cluster.kill(0).expect("kill");
            answer(stdin);
        }
    });
    assert!(run.success, "{}", run.stderr);
    let held = holders(&run.result("cache:revenue")["locations"]);
    assert!(held.contains_key(&victim), "the victim held no partition");
    let result = run.result("by_priority");
    assert_eq!(result["ok"], true, "{result}");
    let after = holders(&run.result("locations:revenue")["locations"]);
    assert!(!after.contains_key(&victim), "{after:?}");
}

/// A worker restarted empty: the cached table's partitions on it are rebuilt, not read as
/// empty. The answer is the oracle's or a typed error, here the oracle's.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_cached_restart() {
    let mut cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let script = json!([
        rdd_tables(),
        {"op": "cache", "table": "revenue", "sql": REVENUE},
        {"op": "wait", "label": "restart"},
        {"op": "sql", "name": "by_priority", "sql": REVENUE_BY_PRIORITY},
        {"op": "sql", "name": "scan_cached", "sql":
            "SELECT l_orderkey, revenue FROM revenue WHERE revenue > 1000"},
    ]);
    let driver = spawn_driver(&cluster, &script, &[]);
    let run = driver.finish(WITHIN, |event, stdin| {
        if event == "wait restart" {
            cluster.restart(0).expect("restart");
            answer(stdin);
        }
    });
    assert!(run.success, "{}", run.stderr);
    for name in ["by_priority", "scan_cached"] {
        assert_eq!(run.result(name)["ok"], true, "{}", run.result(name));
    }
}

/// Start `count` workers with `vars` in their environment. The test process's own environment
/// is restored before this returns, so a later test does not inherit them.
fn start_with_env(count: usize, vars: &[(&str, &str)]) -> LocalCluster {
    // SAFETY: the cluster tests run one at a time (`--test-threads=1`), so nothing else reads
    // or writes the environment while the workers inherit it.
    unsafe {
        for (key, value) in vars {
            std::env::set_var(key, value);
        }
    }
    let cluster = LocalCluster::start(&integration_bin(), count).expect("cluster");
    unsafe {
        for (key, _) in vars {
            std::env::remove_var(key);
        }
    }
    cluster
}

const LOCAL_STORE_QUERIES: [&str; 2] = [
    "SELECT l_returnflag, sum(l_quantity) AS q, count(*) AS n FROM li_store GROUP BY l_returnflag",
    "SELECT l_orderkey, l_extendedprice FROM li_store WHERE l_quantity > 45",
];

fn store_script() -> Value {
    json!([
        {"op": "store", "url": "local://warehouse", "kind": "local"},
        {"op": "parquet", "table": "li_store", "path": "local://warehouse/lineitem/",
         "local": "lineitem"},
        {"op": "sql", "name": "aggregate", "sql": LOCAL_STORE_QUERIES[0]},
        {"op": "sql", "name": "scan", "sql": LOCAL_STORE_QUERIES[1]},
    ])
}

/// Workers build the store from the spec in the plan and read Parquet files through it. The
/// `local` kind stands in for S3; both go through the same worker code.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_store_local() {
    let cluster = start_with_env(2, &[("ATOMIC_ALLOW_LOCAL_STORE_SPEC", "1")]);
    let env = [("ATOMIC_ALLOW_LOCAL_STORE_SPEC", "1".to_string())];
    let run = run(&cluster, &store_script(), &env);
    assert!(run.success, "{}", run.stderr);
    for name in ["aggregate", "scan"] {
        let result = run.result(name);
        assert_correct(result, name);
        assert!(
            result["plan"]
                .as_str()
                .expect("plan")
                .contains("DataSourceExec"),
            "{result}"
        );
        assert_eq!(
            ran_on(result, 1).len(),
            2,
            "the scan did not use both workers: {result}"
        );
    }
}

/// A worker that does not allow local specs refuses the plan with a typed error instead of
/// reading a path the driver chose.
#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_store_refused() {
    let cluster = LocalCluster::start(&integration_bin(), 2).expect("cluster");
    let env = [("ATOMIC_ALLOW_LOCAL_STORE_SPEC", "1".to_string())];
    let run = run(&cluster, &store_script(), &env);
    assert!(run.success, "{}", run.stderr);
    let result = run.result("aggregate");
    assert_eq!(result["error_kind"], "unsupported", "{result}");
}

/// RustFS (or any S3-compatible endpoint): `ATOMIC_TEST_S3_ENDPOINT`, `ATOMIC_TEST_S3_BUCKET`,
/// `ATOMIC_TEST_S3_ACCESS_KEY`, `ATOMIC_TEST_S3_SECRET_KEY` and `ATOMIC_TEST_S3_REGION`. The
/// bucket must exist. Credentials reach the driver and each worker through their own
/// environment; the plan carries only the endpoint, region and bucket name.
#[test]
#[ignore = "requires pre-built integration binary, free TCP ports and an S3-compatible endpoint"]
fn test_s3_rustfs() {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let (Some(endpoint), Some(bucket), Some(access), Some(secret), Some(region)) = (
        var("ATOMIC_TEST_S3_ENDPOINT"),
        var("ATOMIC_TEST_S3_BUCKET"),
        var("ATOMIC_TEST_S3_ACCESS_KEY"),
        var("ATOMIC_TEST_S3_SECRET_KEY"),
        var("ATOMIC_TEST_S3_REGION"),
    ) else {
        eprintln!(
            "skipping test_s3_rustfs: set ATOMIC_TEST_S3_ENDPOINT, ATOMIC_TEST_S3_BUCKET, \
             ATOMIC_TEST_S3_ACCESS_KEY, ATOMIC_TEST_S3_SECRET_KEY and ATOMIC_TEST_S3_REGION"
        );
        return;
    };
    let credentials = [
        ("AWS_ACCESS_KEY_ID", access.as_str()),
        ("AWS_SECRET_ACCESS_KEY", secret.as_str()),
        ("AWS_REGION", region.as_str()),
    ];
    let cluster = start_with_env(2, &credentials);
    let env: Vec<(&str, String)> = credentials
        .iter()
        .map(|(key, value)| (*key, (*value).to_string()))
        .collect();
    let url = format!("s3://{bucket}");
    let prefix = format!(
        "atomic-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    );
    let script = json!([
        {"op": "store", "url": url, "kind": "s3"},
        {"op": "s3_put", "url": url, "table": "lineitem", "prefix": prefix},
        {"op": "s3_put", "url": url, "table": "customer", "prefix": prefix},
        {"op": "parquet", "table": "lineitem", "path": format!("{url}/{prefix}/lineitem/")},
        {"op": "parquet", "table": "customer", "path": format!("{url}/{prefix}/customer/")},
        query("q1_pricing_summary"),
        {"op": "sql", "name": "s3_join", "sql":
            "SELECT c_mktsegment, count(*) AS n FROM lineitem JOIN customer \
             ON l_suppkey = c_custkey GROUP BY c_mktsegment"},
    ]);
    let mut env = env;
    env.push(("ATOMIC_TEST_S3_ENDPOINT", endpoint));
    env.push(("ATOMIC_TEST_S3_REGION", region));
    let run = run(&cluster, &script, &env);
    assert!(run.success, "{}", run.stderr);
    for name in ["q1_pricing_summary", "s3_join"] {
        assert_correct(run.result(name), name);
        assert_eq!(
            ran_on(run.result(name), 1).len(),
            2,
            "the scan did not use both workers"
        );
    }
}
