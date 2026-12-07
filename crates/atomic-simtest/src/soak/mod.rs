//! Long-running chaos run: random pipelines against a real cluster while faults land.
//!
//! The `soak` binary (`src/bin/soak.rs`) is a thin command line over this module.
//!
//! A run starts a [`LocalCluster`], then keeps one driver process busy with generated
//! pipelines ([`jobs::CaseSource`]) and compares every result with the oracle (invariant
//! I1). A chaos thread applies the seeded schedule from [`chaos::plan`]. A sampler thread
//! records resident memory, open files and threads of the driver and every worker, and
//! checks that no worker died unexpectedly. When the time is up, [`monitor::analyze`] looks
//! for steady growth and [`report::SoakSummary`] is written as JSON.
//!
//! The run fails on any of: a wrong result, a job past `job_timeout`, an error with no fault
//! in effect, a worker that stays dead, a worker that crashed on its own, or steady growth of
//! rss, fds or threads. An error while a fault is in effect, or within `fault_grace` after
//! it, is allowed.

pub mod chaos;
pub mod duration;
pub mod jobs;
pub mod monitor;
pub mod report;
pub mod sampler;
pub mod state;
pub mod trend;

use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use crate::cluster::{ClusterError, LocalCluster};
use crate::driver::{DriverError, DriverProcess};
use crate::fault_script::SimSeed;
use crate::oracle::Oracle;
use crate::pipeline_gen::{Case, Outcome};

use chaos::{ChaosSettings, PlannedFault};
use jobs::{CaseSource, ReplayFile};
use report::{JobCounts, Latency, SoakSummary};
use state::{FailureKind, Shared};

/// The scenario every soak job runs in the integration binary.
pub const SCENARIO: &str = "pipeline_diff";

/// Everything a soak run needs to know.
#[derive(Debug, Clone)]
pub struct SoakConfig {
    pub integration_bin: PathBuf,
    pub workers: usize,
    pub duration: Duration,
    pub job_timeout: Duration,
    pub seed: SimSeed,
    pub out_dir: PathBuf,
    pub sample_interval: Duration,
    /// Per process lifetime: samples in this window after the process starts are not judged.
    pub warmup: Duration,
    pub fault_gap_min: Duration,
    pub fault_gap_max: Duration,
    /// An error this soon after a fault ends still counts as caused by it.
    pub fault_grace: Duration,
    /// Allowed growth over a series' post-warm-up span, as a fraction of its baseline.
    pub max_growth: f64,
    /// Start a new driver after each fault ends. A driver drops a worker from its pool when
    /// the worker stops answering and does not take it back after a restart, so without this
    /// the pool shrinks over a long run. With it, a driver's lifetime is one fault interval.
    pub recycle_driver: bool,
    /// Least time one job takes, including its wait. The engine opens a connection per task
    /// and per shuffle fetch, so an unpaced loop leaves tens of thousands of sockets in
    /// TIME_WAIT and runs the machine out of local ports. That is an operating-system limit,
    /// not a fault to test, so the loop is paced.
    pub job_interval: Duration,
    /// Replay files beyond this many are not written (the failures are still recorded).
    pub max_replay_files: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum SoakError {
    #[error(transparent)]
    Cluster(#[from] ClusterError),
    #[error("soak output: {0}")]
    Io(#[from] std::io::Error),
    #[error("could not write the summary: {0}")]
    Summary(#[from] serde_json::Error),
    #[error(transparent)]
    Replay(#[from] jobs::ReplayError),
}

/// File names written into the output directory.
pub const SAMPLES_CSV: &str = "soak-samples.csv";
pub const SUMMARY_JSON: &str = "soak-summary.json";

/// Runs a soak and returns its summary. `passed` is false when any failure condition held.
///
/// # Errors
///
/// [`SoakError`] when the cluster cannot start or the output cannot be written. A failing
/// run is not an error: it returns a summary with `passed == false`.
pub fn run(config: &SoakConfig) -> Result<SoakSummary, SoakError> {
    std::fs::create_dir_all(&config.out_dir)?;
    let seed = config.seed;
    println!("{}", seed.replay_line());
    let settings = ChaosSettings {
        workers: config.workers,
        duration: config.duration,
        min_gap: config.fault_gap_min,
        max_gap: config.fault_gap_max,
    };
    let schedule = chaos::plan(seed, settings);
    println!(
        "soak: {} workers, {:?}, {} faults planned, job timeout {:?}, output in {}",
        config.workers,
        config.duration,
        schedule.len(),
        config.job_timeout,
        config.out_dir.display()
    );
    if !sampler::supported() {
        eprintln!("soak: resource sampling is not supported on this platform; no growth check");
    }

    let cluster = Mutex::new(LocalCluster::start(
        &config.integration_bin,
        config.workers,
    )?);
    let shared = Shared::new(config.workers);
    let csv_path = config.out_dir.join(SAMPLES_CSV);

    let (stats, series) = std::thread::scope(|scope| {
        let sampler = scope.spawn(|| {
            monitor::run_sampler(
                &cluster,
                &shared,
                config.workers,
                config.sample_interval,
                &csv_path,
            )
        });
        scope.spawn(|| chaos::run(&schedule, &cluster, &shared));
        let stats = job_loop(config, &cluster, &shared);
        shared.request_stop();
        let series = sampler
            .join()
            .unwrap_or_else(|_| Err(std::io::Error::other("the sampler thread panicked")));
        (stats, series)
    });
    let series = series?;

    check_workers_alive(&cluster, &shared);
    drop(cluster);

    let resources = monitor::analyze(&series, config.warmup, config.max_growth);
    for grown in monitor::growing(&resources) {
        shared.fail(
            FailureKind::ResourceGrowth,
            format!(
                "{} (pid {}) {} grows {:+.1} per hour: {:.1} over the span, {:.0}% of baseline {:.0}",
                grown.process,
                grown.pid,
                grown.metric,
                grown.report.slope_per_hour,
                grown.report.growth,
                grown.report.growth_fraction * 100.0,
                grown.report.baseline,
            ),
            None,
        );
    }

    let failures = shared.failures();
    let faults = shared.fault_log();
    let mut faults_by_kind = std::collections::BTreeMap::new();
    for fault in &faults {
        *faults_by_kind
            .entry(format!("{:?}", fault.kind))
            .or_insert(0) += 1;
    }
    let summary = SoakSummary {
        passed: failures.is_empty(),
        seed: seed.value(),
        replay_with: seed.replay_line(),
        requested_secs: config.duration.as_secs_f64(),
        elapsed_secs: shared.now_secs(),
        workers: config.workers,
        job_timeout_secs: config.job_timeout.as_secs_f64(),
        jobs: stats.counts,
        latency_of_ok_jobs: Latency::of(stats.latencies_ms),
        faults_applied: faults.len(),
        faults_by_kind,
        faults,
        resources,
        failures,
        samples_csv: csv_path,
    };
    std::fs::write(
        config.out_dir.join(SUMMARY_JSON),
        serde_json::to_string_pretty(&summary)?,
    )?;
    Ok(summary)
}

/// A run that finishes no job for this many job timeouts is stuck.
const STALL_FACTOR: u32 = 3;
/// The stall limit never drops below this, so a short `--job-timeout` still allows a worker
/// restart to complete.
const MIN_STALL_LIMIT: Duration = Duration::from_secs(300);

struct JobStats {
    counts: JobCounts,
    latencies_ms: Vec<f64>,
}

fn job_loop(config: &SoakConfig, cluster: &Mutex<LocalCluster>, shared: &Shared) -> JobStats {
    let source = CaseSource::new(config.seed.value());
    let mut stats = JobStats {
        counts: JobCounts::default(),
        latencies_ms: Vec::new(),
    };
    let mut driver: Option<DriverProcess> = None;
    let mut dumps = 0usize;
    let mut driver_faults_ended = 0u64;
    let mut next_report = 60.0;
    let mut index = 0u64;
    // The last time a job finished. If nothing finishes for several job timeouts the loop is
    // stuck outside a job (for example with no live worker to start a driver on), which the
    // per-job timeout cannot see.
    let mut last_progress = std::time::Instant::now();

    while !shared.stopped() && shared.now_secs() < config.duration.as_secs_f64() {
        let stall_limit = (config.job_timeout * STALL_FACTOR).max(MIN_STALL_LIMIT);
        if last_progress.elapsed() > stall_limit {
            stats.counts.hangs += 1;
            let message = format!(
                "no job finished for {:?} (limit {stall_limit:?}); {} of {} workers run, driver {}",
                last_progress.elapsed(),
                live_endpoints(cluster).len(),
                config.workers,
                if driver.is_some() {
                    "present"
                } else {
                    "absent"
                },
            );
            shared.fail(FailureKind::Hang, message, None);
            break;
        }
        if shared.now_secs() >= next_report {
            next_report += 60.0;
            eprintln!(
                "[soak {:8.1}s] jobs {} (ok {}, fault-window errors {}, unexplained {}, wrong {}, hangs {}), faults {}",
                shared.now_secs(),
                stats.counts.total,
                stats.counts.ok,
                stats.counts.typed_errors_in_fault_window,
                stats.counts.unexplained_errors,
                stats.counts.wrong_results,
                stats.counts.hangs,
                shared.fault_log().len()
            );
        }
        let case = source.case(index);
        let expected = match Oracle.evaluate_case(&case) {
            Ok(expected) => expected,
            Err(error) => {
                eprintln!("[soak] job {index}: generator built an ill-typed case: {error}");
                index += 1;
                continue;
            }
        };
        if config.recycle_driver
            && driver.is_some()
            && shared.faults_ended() != driver_faults_ended
            && !shared.fault_overlaps(shared.now_secs(), shared.now_secs(), 0.0)
        {
            driver = None;
            shared.set_driver_pid(None);
        }
        if driver.is_none() {
            driver_faults_ended = shared.faults_ended();
            let endpoints = live_endpoints(cluster);
            if endpoints.is_empty() {
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
            match DriverProcess::spawn(&config.integration_bin, SCENARIO, &endpoints) {
                Ok(process) => {
                    shared.set_driver_pid(Some(process.pid()));
                    driver = Some(process);
                }
                Err(error) => {
                    eprintln!("[soak] {error}");
                    std::thread::sleep(Duration::from_secs(1));
                    continue;
                }
            }
        }
        let Some(process) = driver.as_mut() else {
            continue;
        };

        let started = shared.now_secs();
        shared.set_job_in_flight(true);
        let result = process.run(&case, config.job_timeout);
        shared.set_job_in_flight(false);
        let finished = shared.now_secs();
        shared.job_finished();
        last_progress = std::time::Instant::now();
        stats.counts.total += 1;

        let mut dump = |kind: FailureKind, message: &str, actual: Option<Outcome>| {
            if dumps >= config.max_replay_files {
                return None;
            }
            dumps += 1;
            write_replay(
                config,
                shared,
                index,
                kind,
                message,
                &case,
                &format!("{expected:?}"),
                actual,
                (started, finished),
            )
        };

        match result {
            Ok(outcome) => match expected.verify(&outcome) {
                Ok(()) => {
                    stats.counts.ok += 1;
                    stats.latencies_ms.push((finished - started) * 1000.0);
                }
                Err(reason) => {
                    stats.counts.wrong_results += 1;
                    let replay = dump(FailureKind::WrongResult, &reason, Some(outcome));
                    shared.fail(
                        FailureKind::WrongResult,
                        format!("job {index} differs from the oracle: {reason}"),
                        replay,
                    );
                }
            },
            Err(DriverError::Timeout(limit)) => {
                stats.counts.hangs += 1;
                let message = format!("job {index} gave no answer within {limit:?}");
                let replay = dump(FailureKind::Hang, &message, None);
                shared.fail(FailureKind::Hang, message, replay);
                driver = None;
                shared.set_driver_pid(None);
            }
            Err(error) => {
                let is_panic =
                    matches!(&error, DriverError::Failed(f) if f.0.starts_with("panic:"));
                let unreadable = matches!(error, DriverError::BadReply { .. });
                let explained = !unreadable
                    && shared.fault_overlaps(started, finished, config.fault_grace.as_secs_f64());
                if explained {
                    stats.counts.typed_errors_in_fault_window += 1;
                    stats.counts.engine_panics_in_fault_window += u64::from(is_panic);
                } else {
                    stats.counts.unexplained_errors += 1;
                    let message = format!("job {index} failed with no fault in effect: {error}");
                    let replay = dump(FailureKind::UnexplainedError, &message, None);
                    shared.fail(FailureKind::UnexplainedError, message, replay);
                }
                driver = None;
                shared.set_driver_pid(None);
                // A driver that cannot start (workers still coming back) should not spin.
                std::thread::sleep(Duration::from_secs(1));
            }
        }
        index += 1;
        let spent = Duration::from_secs_f64((shared.now_secs() - started).max(0.0));
        if let Some(wait) = config.job_interval.checked_sub(spent) {
            std::thread::sleep(wait);
        }
    }
    shared.set_driver_pid(None);
    stats
}

#[expect(
    clippy::too_many_arguments,
    reason = "one record built from one failure site"
)]
fn write_replay(
    config: &SoakConfig,
    shared: &Shared,
    job_index: u64,
    kind: FailureKind,
    message: &str,
    case: &Case,
    expected: &str,
    actual: Option<Outcome>,
    window: (f64, f64),
) -> Option<PathBuf> {
    let faults = shared
        .fault_log()
        .iter()
        .filter(|f| {
            let end = f.end_secs.unwrap_or(f64::INFINITY) + config.fault_grace.as_secs_f64();
            f.start_secs <= window.1 && end >= window.0
        })
        .map(|f| {
            format!(
                "{:?} workers {:?} at {:.1}s",
                f.kind, f.workers, f.start_secs
            )
        })
        .collect();
    let file = ReplayFile {
        soak_seed: config.seed.value(),
        job_index,
        failure: format!("{kind:?}").to_lowercase(),
        message: message.to_string(),
        workers: config.workers,
        elapsed_secs: window.1,
        faults,
        case: case.clone(),
        expected: expected.to_string(),
        actual,
    };
    match file.write(&config.out_dir) {
        Ok(path) => Some(path),
        Err(error) => {
            eprintln!("[soak] could not write the replay file: {error}");
            None
        }
    }
}

fn live_endpoints(cluster: &Mutex<LocalCluster>) -> Vec<SocketAddrV4> {
    let mut cluster = cluster
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut live = Vec::new();
    for index in 0..cluster.len() {
        if cluster.is_running(index).unwrap_or(false) {
            live.push(cluster.endpoint(index));
        }
    }
    live
}

/// At the end of the run every worker must be running: a worker still dead here is one the
/// chaos driver or the sampler could not bring back.
fn check_workers_alive(cluster: &Mutex<LocalCluster>, shared: &Shared) {
    let mut cluster = cluster
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for index in 0..cluster.len() {
        if !cluster.is_running(index).unwrap_or(false) {
            shared.fail(
                FailureKind::WorkerDead,
                format!("worker {index} is not running at the end of the run"),
                None,
            );
        }
    }
}

/// Reruns the case in a replay file `repeat` times on a fresh cluster, without faults.
/// Returns how many runs did not give the oracle's result.
///
/// # Errors
///
/// [`SoakError`] when the file cannot be read or the cluster cannot start.
pub fn replay(
    integration_bin: &Path,
    file: &Path,
    workers: Option<usize>,
    repeat: u32,
    job_timeout: Duration,
) -> Result<u32, SoakError> {
    let replay = ReplayFile::read(file)?;
    let workers = workers.unwrap_or(replay.workers).max(1);
    println!(
        "replaying {} job {} (soak seed {}, {} workers, {}x): {}",
        replay.failure, replay.job_index, replay.soak_seed, workers, repeat, replay.message
    );
    let expected = Oracle
        .evaluate_case(&replay.case)
        .map_err(|e| std::io::Error::other(format!("replay case is ill-typed: {e}")))?;
    let cluster = LocalCluster::start(integration_bin, workers)?;
    let mut bad = 0;
    let mut driver: Option<DriverProcess> = None;
    for attempt in 1..=repeat {
        if driver.is_none() {
            driver = Some(
                DriverProcess::spawn(integration_bin, SCENARIO, &cluster.endpoints())
                    .map_err(|e| std::io::Error::other(e.to_string()))?,
            );
        }
        let Some(process) = driver.as_mut() else {
            continue;
        };
        match process.run(&replay.case, job_timeout) {
            Ok(outcome) => match expected.verify(&outcome) {
                Ok(()) => println!("run {attempt}: ok"),
                Err(reason) => {
                    bad += 1;
                    println!("run {attempt}: WRONG RESULT: {reason}");
                }
            },
            Err(error) => {
                bad += 1;
                println!("run {attempt}: FAILED: {error}");
                driver = None;
            }
        }
    }
    Ok(bad)
}

/// A schedule for inspection (`soak --print-plan`).
pub fn print_plan(plan: &[PlannedFault]) -> String {
    plan.iter()
        .map(|f| {
            format!(
                "{:8.1}s {:?} workers {:?} hold {:.1}s",
                f.at_secs, f.kind, f.workers, f.hold_secs
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}
