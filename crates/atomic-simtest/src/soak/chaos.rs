//! The chaos driver: a seeded schedule of process-level faults against a [`LocalCluster`].
//!
//! [`plan`] derives the whole schedule from the seed, so a run's faults are known up front
//! and printed. [`run`] then applies them at their offsets. Faults are:
//!
//! - `kill_restart`: `SIGKILL` one worker, keep it down briefly, start it again on its port;
//! - `freeze`: `SIGSTOP` one worker for a few seconds, then `SIGCONT`;
//! - `kill_mid_job`: wait until a job is running, then kill and restart a worker. The harness
//!   cannot see which worker holds a given map output, so the victim is chosen at random;
//! - `kill_two`: kill two workers at once (when there are at least three), then restart both.
//!
//! Frame-level faults (delay, drop, truncate, duplicate, corrupt) are not applied here: a
//! `ChaosProxy` script is fixed when the proxy is built, and the T3 tests cover those faults.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::cluster::{ClusterError, LocalCluster};
use crate::fault_script::{SimSeed, splitmix64};

use super::state::{FailureKind, Shared};

const KILL_HOLD: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(4));
const FREEZE_HOLD: (Duration, Duration) = (Duration::from_secs(2), Duration::from_secs(12));
const WAIT_FOR_JOB: Duration = Duration::from_secs(30);
const RESTART_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    KillRestart,
    Freeze,
    KillMidJob,
    KillTwo,
}

/// One scheduled fault.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PlannedFault {
    /// Offset from the start of the run.
    pub at_secs: f64,
    pub kind: FaultKind,
    pub workers: Vec<usize>,
    /// How long the worker stays killed or frozen.
    pub hold_secs: f64,
    /// For `kill_mid_job`: how long after a job starts the kill lands.
    pub mid_job_delay_ms: u64,
}

/// When and how often to inject faults.
#[derive(Debug, Clone, Copy)]
pub struct ChaosSettings {
    pub workers: usize,
    pub duration: Duration,
    pub min_gap: Duration,
    pub max_gap: Duration,
}

/// A small deterministic stream of random numbers (SplitMix64).
#[derive(Debug, Clone)]
pub struct SeededRng(u64);

impl SeededRng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = splitmix64(self.0);
        self.0
    }

    /// Uniform in `0..bound`; `bound` of zero gives zero.
    pub fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next_u64() % bound
        }
    }

    /// Uniform in `lo..=hi`.
    pub fn between(&mut self, lo: Duration, hi: Duration) -> Duration {
        let span = hi.saturating_sub(lo).as_millis() as u64;
        lo + Duration::from_millis(self.below(span + 1))
    }
}

/// The fault schedule for one run. The same seed and settings give the same plan.
pub fn plan(seed: SimSeed, settings: ChaosSettings) -> Vec<PlannedFault> {
    if settings.workers == 0 {
        return Vec::new();
    }
    let mut rng = SeededRng::new(seed.value() ^ 0xC4A0_5C4A_05C4_A05C);
    let longest_hold = FREEZE_HOLD.1.max(KILL_HOLD.1);
    let mut faults = Vec::new();
    let mut at = Duration::ZERO;
    loop {
        at += rng.between(settings.min_gap, settings.max_gap);
        // Leave room for the last fault to recover before the run ends.
        if at + longest_hold + Duration::from_secs(1) > settings.duration {
            break;
        }
        faults.push(plan_one(&mut rng, at, settings.workers));
    }
    faults
}

fn plan_one(rng: &mut SeededRng, at: Duration, workers: usize) -> PlannedFault {
    let kind = match rng.below(100) {
        0..40 => FaultKind::KillRestart,
        40..65 => FaultKind::Freeze,
        65..90 => FaultKind::KillMidJob,
        _ if workers >= 3 => FaultKind::KillTwo,
        _ => FaultKind::KillRestart,
    };
    let first = rng.below(workers as u64) as usize;
    let victims = match kind {
        FaultKind::KillTwo => {
            let second = (first + 1 + rng.below(workers as u64 - 1) as usize) % workers;
            vec![first, second]
        }
        _ => vec![first],
    };
    let hold = match kind {
        FaultKind::Freeze => rng.between(FREEZE_HOLD.0, FREEZE_HOLD.1),
        _ => rng.between(KILL_HOLD.0, KILL_HOLD.1),
    };
    PlannedFault {
        at_secs: at.as_secs_f64(),
        kind,
        workers: victims,
        hold_secs: hold.as_secs_f64(),
        mid_job_delay_ms: rng.below(800),
    }
}

/// Applies `faults` at their offsets until the run stops. Blocks the calling thread.
pub fn run(faults: &[PlannedFault], cluster: &Mutex<LocalCluster>, shared: &Shared) {
    for fault in faults {
        if !sleep_until(shared, fault.at_secs) {
            return;
        }
        apply(fault, cluster, shared);
    }
}

fn apply(fault: &PlannedFault, cluster: &Mutex<LocalCluster>, shared: &Shared) {
    let index = shared.begin_fault(fault.kind, fault.workers.clone());
    eprintln!(
        "[soak {:8.1}s] fault {:?} workers {:?} hold {:.1}s",
        shared.now_secs(),
        fault.kind,
        fault.workers,
        fault.hold_secs
    );
    let hold = Duration::from_secs_f64(fault.hold_secs);
    let result = match fault.kind {
        FaultKind::Freeze => freeze(cluster, shared, fault.workers[0], hold),
        FaultKind::KillRestart | FaultKind::KillTwo => {
            kill_restart(cluster, shared, &fault.workers, hold)
        }
        FaultKind::KillMidJob => {
            wait_for_job(shared);
            interruptible_sleep(shared, Duration::from_millis(fault.mid_job_delay_ms));
            kill_restart(cluster, shared, &fault.workers, hold)
        }
    };
    shared.end_fault(index, result.err().map(|e| e.to_string()));
}

fn freeze(
    cluster: &Mutex<LocalCluster>,
    shared: &Shared,
    worker: usize,
    hold: Duration,
) -> Result<(), ClusterError> {
    lock(cluster).stop(worker)?;
    interruptible_sleep(shared, hold);
    // Thaw even when the run is stopping, so the worker is not left frozen.
    lock(cluster).cont(worker)
}

fn kill_restart(
    cluster: &Mutex<LocalCluster>,
    shared: &Shared,
    workers: &[usize],
    hold: Duration,
) -> Result<(), ClusterError> {
    for &worker in workers {
        shared.set_down(worker, true);
        match lock(cluster).kill(worker) {
            Ok(()) | Err(ClusterError::NotRunning(_)) => {}
            Err(error) => {
                shared.set_down(worker, false);
                return Err(error);
            }
        }
    }
    interruptible_sleep(shared, hold);
    let mut outcome = Ok(());
    for &worker in workers {
        if let Err(error) = restart_with_retry(cluster, worker) {
            shared.fail(
                FailureKind::WorkerDead,
                format!(
                    "worker {worker} did not come back after {RESTART_ATTEMPTS} restarts: {error}"
                ),
                None,
            );
            outcome = Err(error);
        }
        shared.set_down(worker, false);
    }
    outcome
}

/// Starts `worker` again, retrying a few times: a port can stay busy briefly after a kill.
pub(crate) fn restart_with_retry(
    cluster: &Mutex<LocalCluster>,
    worker: usize,
) -> Result<(), ClusterError> {
    let mut last = None;
    for attempt in 0..RESTART_ATTEMPTS {
        if attempt > 0 {
            std::thread::sleep(Duration::from_secs(2));
        }
        let mut cluster = lock(cluster);
        match cluster.restart(worker) {
            Ok(()) if cluster.is_running(worker)? => return Ok(()),
            Ok(()) => last = Some(ClusterError::NotRunning(worker)),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or(ClusterError::NotRunning(worker)))
}

fn wait_for_job(shared: &Shared) {
    let deadline = Instant::now() + WAIT_FOR_JOB;
    while !shared.job_in_flight() && !shared.stopped() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until `at_secs` into the run. Returns `false` if the run stopped first.
fn sleep_until(shared: &Shared, at_secs: f64) -> bool {
    while shared.now_secs() < at_secs {
        if shared.stopped() {
            return false;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    !shared.stopped()
}

fn interruptible_sleep(shared: &Shared, total: Duration) {
    let end = Instant::now() + total;
    while Instant::now() < end && !shared.stopped() {
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn lock(cluster: &Mutex<LocalCluster>) -> std::sync::MutexGuard<'_, LocalCluster> {
    cluster
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(workers: usize, minutes: u64) -> ChaosSettings {
        ChaosSettings {
            workers,
            duration: Duration::from_secs(minutes * 60),
            min_gap: Duration::from_secs(30),
            max_gap: Duration::from_secs(120),
        }
    }

    #[test]
    fn test_plan_deterministic() {
        let seed = SimSeed::new(99);
        assert_eq!(plan(seed, settings(4, 60)), plan(seed, settings(4, 60)));
        assert_ne!(
            plan(seed, settings(4, 60)),
            plan(SimSeed::new(100), settings(4, 60))
        );
    }

    #[test]
    fn test_gaps_in_range() {
        let faults = plan(SimSeed::new(7), settings(4, 360));
        assert!(
            faults.len() > 50,
            "6 hours at 30-120 s gaps: {}",
            faults.len()
        );
        let mut previous = 0.0;
        for fault in &faults {
            let gap = fault.at_secs - previous;
            assert!((29.99..=120.01).contains(&gap), "gap {gap}");
            previous = fault.at_secs;
        }
    }

    #[test]
    fn test_ends_before_run() {
        let faults = plan(SimSeed::new(3), settings(3, 10));
        let last = faults.last().expect("some faults in 10 minutes");
        assert!(last.at_secs + last.hold_secs < 600.0);
    }

    #[test]
    fn test_workers_valid() {
        for seed in 0..20 {
            for fault in plan(SimSeed::new(seed), settings(3, 120)) {
                assert!(fault.workers.iter().all(|w| *w < 3));
                if fault.kind == FaultKind::KillTwo {
                    assert_eq!(fault.workers.len(), 2);
                    assert_ne!(fault.workers[0], fault.workers[1]);
                } else {
                    assert_eq!(fault.workers.len(), 1);
                }
            }
        }
    }

    #[test]
    fn test_two_workers_no_double_kill() {
        for seed in 0..20 {
            assert!(
                plan(SimSeed::new(seed), settings(2, 120))
                    .iter()
                    .all(|f| f.kind != FaultKind::KillTwo)
            );
        }
    }

    #[test]
    fn test_no_workers() {
        assert!(plan(SimSeed::new(1), settings(0, 60)).is_empty());
    }

    #[test]
    fn test_all_kinds_appear() {
        let kinds: std::collections::HashSet<_> = plan(SimSeed::new(5), settings(4, 600))
            .iter()
            .map(|f| format!("{:?}", f.kind))
            .collect();
        assert_eq!(kinds.len(), 4, "{kinds:?}");
    }
}
