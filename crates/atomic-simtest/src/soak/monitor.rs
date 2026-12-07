//! Resource sampling during a soak, the CSV it writes, and the growth analysis.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::cluster::LocalCluster;

use super::chaos::restart_with_retry;
use super::sampler::{ProcStats, sample};
use super::state::{FailureKind, Shared};
use super::trend::{GrowthPolicy, GrowthReport, Verdict, assess};

/// Absolute growth below which a series never fails: 50 MiB of RSS, 16 descriptors,
/// 8 threads. They keep small baselines from turning noise into failures.
const MIN_RSS_GROWTH_KB: f64 = 50.0 * 1024.0;
const MIN_FD_GROWTH: f64 = 16.0;
const MIN_THREAD_GROWTH: f64 = 8.0;
const MIN_SAMPLES: usize = 12;
const MIN_R2: f64 = 0.5;

/// One reading of one process at one time.
#[derive(Debug, Clone, Copy)]
pub struct SamplePoint {
    pub t_secs: f64,
    pub pid: u32,
    pub stats: ProcStats,
}

/// Samples per process slot: index 0 is the driver, index `i + 1` is worker `i`.
pub type Series = Vec<Vec<SamplePoint>>;

/// Samples every `interval` until the run stops, appending a CSV row each time and checking
/// that every worker that should be running is.
///
/// A worker that exited without the chaos driver killing it is a failure
/// ([`FailureKind::WorkerCrashed`]); it is restarted so the run can continue.
pub fn run_sampler(
    cluster: &Mutex<LocalCluster>,
    shared: &Shared,
    workers: usize,
    interval: Duration,
    csv_path: &Path,
) -> std::io::Result<Series> {
    let mut csv = BufWriter::new(File::create(csv_path)?);
    writeln!(csv, "{}", csv_header(workers))?;
    let mut series: Series = vec![Vec::new(); workers + 1];
    let mut next = Instant::now();
    while !shared.stopped() {
        let now = shared.now_secs();
        let pids = collect_pids(cluster, shared, workers);
        let mut row = format!(
            "{now:.1},{},{}",
            shared.jobs_finished(),
            shared.fault_log().len()
        );
        for (slot, pid) in pids.iter().enumerate() {
            let reading = pid.and_then(|pid| sample(pid).map(|stats| (pid, stats)));
            match reading {
                Some((pid, stats)) => {
                    series[slot].push(SamplePoint {
                        t_secs: now,
                        pid,
                        stats,
                    });
                    row.push_str(&format!(
                        ",{pid},{},{},{}",
                        stats.rss_kb, stats.fds, stats.threads
                    ));
                }
                None => row.push_str(",,,,"),
            }
        }
        writeln!(csv, "{row}")?;
        csv.flush()?;

        next += interval;
        while Instant::now() < next && !shared.stopped() {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(series)
}

fn csv_header(workers: usize) -> String {
    let mut header = "t_secs,jobs_done,faults_applied".to_string();
    let mut columns = |name: &str| {
        for metric in ["pid", "rss_kb", "fds", "threads"] {
            header.push_str(&format!(",{name}_{metric}"));
        }
    };
    columns("driver");
    for worker in 0..workers {
        columns(&format!("worker{worker}"));
    }
    header
}

/// Process ids of the driver and every worker, `None` for one that is not running. Restarts
/// a worker that died on its own.
fn collect_pids(
    cluster: &Mutex<LocalCluster>,
    shared: &Shared,
    workers: usize,
) -> Vec<Option<u32>> {
    let mut pids = vec![shared.driver_pid()];
    let mut crashed = Vec::new();
    {
        let mut cluster = cluster
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for worker in 0..workers {
            let running = cluster.is_running(worker).unwrap_or(false);
            if !running && !shared.is_down(worker) {
                crashed.push(worker);
            }
            pids.push(cluster.pid(worker).filter(|_| running));
        }
    }
    for worker in crashed {
        shared.fail(
            FailureKind::WorkerCrashed,
            format!("worker {worker} exited without being killed by the chaos driver"),
            None,
        );
        shared.set_down(worker, true);
        if let Err(error) = restart_with_retry(cluster, worker) {
            shared.fail(
                FailureKind::WorkerDead,
                format!("worker {worker} did not restart after crashing: {error}"),
                None,
            );
        }
        shared.set_down(worker, false);
    }
    pids
}

struct Metric {
    name: &'static str,
    min_growth: f64,
    read: fn(&ProcStats) -> u64,
}

/// Growth verdict for one metric of one process lifetime.
#[derive(Debug, Clone, Serialize)]
pub struct ResourceReport {
    pub process: String,
    pub pid: u32,
    pub metric: &'static str,
    #[serde(flatten)]
    pub report: GrowthReport,
}

/// Splits each slot into process lifetimes (a new pid starts a new one) and judges rss, fds
/// and threads of each. `max_growth` is the allowed fraction of the baseline.
pub fn analyze(series: &Series, warmup: Duration, max_growth: f64) -> Vec<ResourceReport> {
    let policy = |min_growth| GrowthPolicy {
        warmup_secs: warmup.as_secs_f64(),
        min_samples: MIN_SAMPLES,
        max_growth_fraction: max_growth,
        min_growth,
        min_r2: MIN_R2,
    };
    let metrics = [
        Metric {
            name: "rss_kb",
            min_growth: MIN_RSS_GROWTH_KB,
            read: |s| s.rss_kb,
        },
        Metric {
            name: "fds",
            min_growth: MIN_FD_GROWTH,
            read: |s| s.fds,
        },
        Metric {
            name: "threads",
            min_growth: MIN_THREAD_GROWTH,
            read: |s| s.threads,
        },
    ];
    let mut reports = Vec::new();
    for (slot, points) in series.iter().enumerate() {
        let process = if slot == 0 {
            "driver".to_string()
        } else {
            format!("worker{}", slot - 1)
        };
        for lifetime in points.chunk_by(|a, b| a.pid == b.pid) {
            for metric in &metrics {
                let values: Vec<(f64, f64)> = lifetime
                    .iter()
                    .map(|p| (p.t_secs, (metric.read)(&p.stats) as f64))
                    .collect();
                reports.push(ResourceReport {
                    process: process.clone(),
                    pid: lifetime[0].pid,
                    metric: metric.name,
                    report: assess(&values, policy(metric.min_growth)),
                });
            }
        }
    }
    reports
}

/// The reports that found steady growth.
pub fn growing(reports: &[ResourceReport]) -> Vec<&ResourceReport> {
    reports
        .iter()
        .filter(|r| r.report.verdict == Verdict::Grows)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn point(t: f64, pid: u32, rss_kb: u64) -> SamplePoint {
        SamplePoint {
            t_secs: t,
            pid,
            stats: ProcStats {
                rss_kb,
                fds: 20,
                threads: 10,
            },
        }
    }

    #[test]
    fn test_header_columns() {
        assert_eq!(
            csv_header(1),
            "t_secs,jobs_done,faults_applied,driver_pid,driver_rss_kb,driver_fds,driver_threads,\
             worker0_pid,worker0_rss_kb,worker0_fds,worker0_threads"
        );
    }

    #[test]
    fn test_leak_found_per_pid() {
        let series: Series = vec![
            (0..40)
                .map(|i| point(i as f64 * 10.0, 7, 200_000 + i * 20_000))
                .collect(),
        ];
        let reports = analyze(&series, Duration::from_secs(30), 0.5);
        let grown = growing(&reports);
        assert_eq!(grown.len(), 1);
        assert_eq!(
            (grown[0].process.as_str(), grown[0].metric),
            ("driver", "rss_kb")
        );
    }

    #[test]
    fn test_restart_resets_lifetime() {
        // Memory climbs, then the process is replaced and climbs again from the start. Each
        // lifetime is 8 samples, too short to judge, so nothing fails and nothing is joined.
        let mut points = Vec::new();
        for i in 0..8 {
            points.push(point(i as f64 * 10.0, 1, 100_000 + i * 50_000));
        }
        for i in 0..8 {
            points.push(point(80.0 + i as f64 * 10.0, 2, 100_000 + i * 50_000));
        }
        let reports = analyze(&vec![points], Duration::ZERO, 0.5);
        assert!(growing(&reports).is_empty());
        assert!(
            reports
                .iter()
                .all(|r| r.report.verdict == Verdict::TooFewSamples)
        );
        assert_eq!(
            reports
                .iter()
                .map(|r| r.pid)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            2
        );
    }

    #[test]
    fn test_steady_process_ok() {
        let series: Series = vec![
            (0..40)
                .map(|i| point(i as f64 * 10.0, 3, 300_000 + (i % 3) * 1000))
                .collect(),
        ];
        assert!(growing(&analyze(&series, Duration::from_secs(30), 0.5)).is_empty());
    }
}
