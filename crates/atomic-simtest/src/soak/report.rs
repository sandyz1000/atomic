//! The summary a soak writes at the end.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Serialize;

use super::monitor::ResourceReport;
use super::state::{Failure, FaultRecord};

/// Job outcomes by class.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct JobCounts {
    pub total: u64,
    /// Returned the oracle's result.
    pub ok: u64,
    /// Failed with an error while a fault was in effect or just ended; allowed.
    pub typed_errors_in_fault_window: u64,
    /// Of those, how many were engine panics caught by the driver.
    pub engine_panics_in_fault_window: u64,
    /// Failed with an error and no fault in effect.
    pub unexplained_errors: u64,
    pub wrong_results: u64,
    pub hangs: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Serialize)]
pub struct Latency {
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

/// `p` in `0.0..=1.0` of a sorted slice, by nearest rank. Empty input gives 0.
pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

impl Latency {
    /// Percentiles of the latencies in milliseconds, in any order.
    pub fn of(mut millis: Vec<f64>) -> Self {
        millis.sort_by(f64::total_cmp);
        Self {
            p50_ms: percentile(&millis, 0.50),
            p95_ms: percentile(&millis, 0.95),
            p99_ms: percentile(&millis, 0.99),
            max_ms: millis.last().copied().unwrap_or(0.0),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SoakSummary {
    pub passed: bool,
    pub seed: u64,
    pub replay_with: String,
    pub requested_secs: f64,
    pub elapsed_secs: f64,
    pub workers: usize,
    pub job_timeout_secs: f64,
    pub jobs: JobCounts,
    pub latency_of_ok_jobs: Latency,
    pub faults_applied: usize,
    pub faults_by_kind: BTreeMap<String, usize>,
    pub faults: Vec<FaultRecord>,
    /// Growth analysis per process lifetime and metric.
    pub resources: Vec<ResourceReport>,
    pub failures: Vec<Failure>,
    pub samples_csv: PathBuf,
}

impl SoakSummary {
    /// A short text for the end of a run.
    pub fn render(&self) -> String {
        let jobs = &self.jobs;
        let mut text = format!(
            "soak {} after {:.0}s ({} workers, {})\n\
             jobs: {} total, {} ok, {} typed errors in fault windows ({} engine panics), \
             {} unexplained errors, {} wrong results, {} hangs\n\
             latency of ok jobs: p50 {:.0} ms, p95 {:.0} ms, p99 {:.0} ms, max {:.0} ms\n\
             faults applied: {} {:?}\n",
            if self.passed { "PASSED" } else { "FAILED" },
            self.elapsed_secs,
            self.workers,
            self.replay_with,
            jobs.total,
            jobs.ok,
            jobs.typed_errors_in_fault_window,
            jobs.engine_panics_in_fault_window,
            jobs.unexplained_errors,
            jobs.wrong_results,
            jobs.hangs,
            self.latency_of_ok_jobs.p50_ms,
            self.latency_of_ok_jobs.p95_ms,
            self.latency_of_ok_jobs.p99_ms,
            self.latency_of_ok_jobs.max_ms,
            self.faults_applied,
            self.faults_by_kind,
        );
        for report in &self.resources {
            use super::trend::Verdict;
            if report.report.verdict == Verdict::TooFewSamples {
                continue;
            }
            text.push_str(&format!(
                "  {} pid {} {}: {:+.1}/h, growth {:.1} over {:.0}% of baseline {:.0} (r2 {:.2}) {:?}\n",
                report.process,
                report.pid,
                report.metric,
                report.report.slope_per_hour,
                report.report.growth,
                report.report.growth_fraction * 100.0,
                report.report.baseline,
                report.report.r2,
                report.report.verdict,
            ));
        }
        for failure in &self.failures {
            text.push_str(&format!(
                "  failure at {:.0}s {:?}: {}{}\n",
                failure.at_secs,
                failure.kind,
                failure.message,
                failure
                    .replay_file
                    .as_ref()
                    .map_or(String::new(), |p| format!(" (replay: {})", p.display())),
            ));
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percentile_rank() {
        let values: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&values, 0.50), 50.0);
        assert_eq!(percentile(&values, 0.99), 99.0);
        assert_eq!(percentile(&values, 1.0), 100.0);
        assert_eq!(percentile(&[], 0.5), 0.0);
        assert_eq!(percentile(&[7.0], 0.01), 7.0);
    }

    #[test]
    fn test_latency_unsorted() {
        let latency = Latency::of(vec![30.0, 10.0, 20.0]);
        assert_eq!(latency.p50_ms, 20.0);
        assert_eq!(latency.max_ms, 30.0);
    }
}
