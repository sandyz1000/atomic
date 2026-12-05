//! State shared by the job loop, the chaos driver and the sampler.

use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use serde::Serialize;

use super::chaos::FaultKind;

/// A fault the chaos driver applied.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FaultRecord {
    pub kind: FaultKind,
    pub workers: Vec<usize>,
    pub start_secs: f64,
    /// `None` while the fault is still in effect.
    pub end_secs: Option<f64>,
    /// Why the fault or its recovery did not complete, if it did not.
    pub error: Option<String>,
}

/// What made the run fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    /// A job returned a result that differs from the oracle (invariant I1).
    WrongResult,
    /// A job did not finish within `--job-timeout` (invariant I2).
    Hang,
    /// A job failed with no fault active, or the driver gave an unreadable reply.
    UnexplainedError,
    /// A worker did not come back after a restart.
    WorkerDead,
    /// A worker exited that the chaos driver had not killed.
    WorkerCrashed,
    /// RSS, open files or threads grew steadily after warm-up.
    ResourceGrowth,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Failure {
    pub kind: FailureKind,
    pub at_secs: f64,
    pub message: String,
    /// Replay file written for this failure, if it has a pipeline.
    pub replay_file: Option<PathBuf>,
}

/// Set by SIGINT or SIGTERM once [`install_interrupt_handler`] has run.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_interrupt(_signal: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

/// Makes Ctrl-C and SIGTERM end the run early, with a summary, instead of killing the
/// process before it can stop its workers.
pub fn install_interrupt_handler() {
    for signal in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: the handler only stores to an atomic, which is async-signal-safe.
        unsafe {
            libc::signal(signal, on_interrupt as *const () as libc::sighandler_t);
        }
    }
}

pub struct Shared {
    started: Instant,
    stop: AtomicBool,
    job_in_flight: AtomicBool,
    driver_pid: AtomicU32,
    jobs_finished: AtomicU64,
    faults_ended: AtomicU64,
    /// Workers the chaos driver is holding down on purpose.
    deliberately_down: Vec<AtomicBool>,
    faults: Mutex<Vec<FaultRecord>>,
    failures: Mutex<Vec<Failure>>,
}

impl Shared {
    pub fn new(workers: usize) -> Self {
        Self {
            started: Instant::now(),
            stop: AtomicBool::new(false),
            job_in_flight: AtomicBool::new(false),
            driver_pid: AtomicU32::new(0),
            jobs_finished: AtomicU64::new(0),
            faults_ended: AtomicU64::new(0),
            deliberately_down: (0..workers).map(|_| AtomicBool::new(false)).collect(),
            faults: Mutex::new(Vec::new()),
            failures: Mutex::new(Vec::new()),
        }
    }

    pub fn now_secs(&self) -> f64 {
        self.started.elapsed().as_secs_f64()
    }

    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst) || INTERRUPTED.load(Ordering::SeqCst)
    }

    pub fn job_finished(&self) {
        self.jobs_finished.fetch_add(1, Ordering::SeqCst);
    }

    pub fn jobs_finished(&self) -> u64 {
        self.jobs_finished.load(Ordering::SeqCst)
    }

    pub fn set_job_in_flight(&self, running: bool) {
        self.job_in_flight.store(running, Ordering::SeqCst);
    }

    pub fn job_in_flight(&self) -> bool {
        self.job_in_flight.load(Ordering::SeqCst)
    }

    /// Process id of the current driver, or `None` between drivers.
    pub fn driver_pid(&self) -> Option<u32> {
        Some(self.driver_pid.load(Ordering::SeqCst)).filter(|pid| *pid != 0)
    }

    pub fn set_driver_pid(&self, pid: Option<u32>) {
        self.driver_pid.store(pid.unwrap_or(0), Ordering::SeqCst);
    }

    pub fn set_down(&self, worker: usize, down: bool) {
        if let Some(flag) = self.deliberately_down.get(worker) {
            flag.store(down, Ordering::SeqCst);
        }
    }

    pub fn is_down(&self, worker: usize) -> bool {
        self.deliberately_down
            .get(worker)
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }

    /// Records the start of a fault and returns its index for [`end_fault`](Self::end_fault).
    pub fn begin_fault(&self, kind: FaultKind, workers: Vec<usize>) -> usize {
        let mut faults = lock(&self.faults);
        faults.push(FaultRecord {
            kind,
            workers,
            start_secs: self.now_secs(),
            end_secs: None,
            error: None,
        });
        faults.len() - 1
    }

    pub fn end_fault(&self, index: usize, error: Option<String>) {
        let end = self.now_secs();
        if let Some(record) = lock(&self.faults).get_mut(index) {
            record.end_secs = Some(end);
            record.error = error;
        }
        self.faults_ended.fetch_add(1, Ordering::SeqCst);
    }

    /// How many faults have ended. A driver started before the latest one may have dropped a
    /// worker from its pool that is back now.
    pub fn faults_ended(&self) -> u64 {
        self.faults_ended.load(Ordering::SeqCst)
    }

    /// Whether any fault was in effect, or ended less than `grace_secs` before the end, at
    /// some point in `from_secs..=to_secs`.
    pub fn fault_overlaps(&self, from_secs: f64, to_secs: f64, grace_secs: f64) -> bool {
        lock(&self.faults).iter().any(|fault| {
            let end = fault.end_secs.map_or(f64::INFINITY, |end| end + grace_secs);
            fault.start_secs <= to_secs && end >= from_secs
        })
    }

    pub fn fault_log(&self) -> Vec<FaultRecord> {
        lock(&self.faults).clone()
    }

    pub fn fail(&self, kind: FailureKind, message: String, replay_file: Option<PathBuf>) {
        let at_secs = self.now_secs();
        eprintln!("[soak {at_secs:8.1}s] FAILURE {kind:?}: {message}");
        lock(&self.failures).push(Failure {
            kind,
            at_secs,
            message,
            replay_file,
        });
    }

    pub fn failures(&self) -> Vec<Failure> {
        lock(&self.failures).clone()
    }
}

/// A poisoned lock only means a thread panicked while logging; the data is still usable.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_overlap_open_fault() {
        let shared = Shared::new(2);
        shared.begin_fault(FaultKind::KillRestart, vec![0]);
        assert!(
            shared.fault_overlaps(0.0, 1.0, 0.0),
            "an open fault overlaps"
        );
    }

    #[test]
    fn test_overlap_grace() {
        let shared = Shared::new(2);
        let idx = shared.begin_fault(FaultKind::Freeze, vec![1]);
        shared.end_fault(idx, None);
        let end = shared.fault_log()[0].end_secs.expect("ended");
        assert!(shared.fault_overlaps(end + 1.0, end + 2.0, 5.0));
        assert!(!shared.fault_overlaps(end + 6.0, end + 7.0, 5.0));
    }

    #[test]
    fn test_no_faults() {
        assert!(!Shared::new(1).fault_overlaps(0.0, 1e9, 1e9));
    }

    #[test]
    fn test_driver_pid_none() {
        let shared = Shared::new(1);
        assert_eq!(shared.driver_pid(), None);
        shared.set_driver_pid(Some(42));
        assert_eq!(shared.driver_pid(), Some(42));
    }
}
