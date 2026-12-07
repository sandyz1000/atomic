//! Scheduler fault simulation over scripted fake workers (T3-04 to T3-13).
//!
//! Each test builds a `DistributedScheduler`, points it at `FakeWorker`s that answer
//! according to a script, runs a real pipeline job through `Schedulers::run_pipeline_job`
//! on its own thread (as `Context::dispatch_pipeline` does) and asserts that the job
//! returns the right result or a typed error within a bound. A job that never returns is
//! reported as a hang rather than blocking the suite.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use atomic_compute::env::Env;
use atomic_compute::rdd::ParallelCollection;
use atomic_data::data::Data;
use atomic_data::distributed::WorkerCapabilities;
use atomic_data::rdd::Rdd;
use atomic_data::task::TaskOption;
use atomic_data::task::result::ResultTask;
use atomic_data::task_context::TaskContext;
use atomic_scheduler::dag::{CompletionEvent, TaskEndReason};
use atomic_scheduler::error::SchedulerError;
use atomic_scheduler::job::JobTracker;
use atomic_scheduler::listener::NoOpListener;
use atomic_scheduler::{
    DistributedScheduler, LibResult, LocalScheduler, NativeScheduler, PipelineJobData, Schedulers,
};
use atomic_simtest::{
    Behavior, ChaosProxy, EventKind, FailureKind, FakeWorker, Fault, FaultScript, noop_steps,
};
use tokio::runtime::Runtime;

static NEXT_RDD_ID: AtomicUsize = AtomicUsize::new(7000);

type JobOutcome = LibResult<Vec<Vec<u8>>>;

struct Sim {
    rt: Runtime,
}

impl Sim {
    fn new() -> Self {
        Self {
            rt: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("runtime"),
        }
    }

    fn worker(&self, behavior: Behavior) -> FakeWorker {
        self.rt
            .block_on(FakeWorker::spawn(behavior))
            .expect("fake worker")
    }

    fn scripted(&self, builder: atomic_simtest::FakeWorkerBuilder) -> FakeWorker {
        self.rt.block_on(builder.spawn()).expect("fake worker")
    }
}

fn caps(id: &str, max_tasks: u16) -> WorkerCapabilities {
    WorkerCapabilities::new(id.to_string(), max_tasks, vec![])
}

fn quick(max_task_failures: usize) -> DistributedScheduler {
    DistributedScheduler::new(1)
        .with_max_task_failures(max_task_failures)
        .with_resubmit_timeout(Duration::from_millis(40))
}

fn register(sched: &DistributedScheduler, worker: &FakeWorker, max_tasks: u16) {
    sched
        .register_worker(worker.addr(), caps("w", max_tasks))
        .expect("worker accepted");
}

/// Starts a no-op pipeline job over `partitions` partitions on its own thread.
fn start_job(sched: &Arc<DistributedScheduler>, partitions: usize) -> mpsc::Receiver<JobOutcome> {
    let rdd: Arc<dyn Rdd<Item = i32>> = Arc::new(ParallelCollection::new(
        NEXT_RDD_ID.fetch_add(1, Ordering::SeqCst),
        (0..partitions as i32).collect::<Vec<i32>>(),
        partitions,
    ));
    let data = PipelineJobData {
        result_steps: noop_steps(),
        source_partitions: vec![Vec::new(); partitions],
        broadcasts: Vec::new(),
    };
    let scheduler = Schedulers::Distributed(Arc::clone(sched));
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let outcome = Env::run_in_async_rt(|| {
            scheduler.run_pipeline_job(rdd, data, (0..partitions).collect())
        })
        .expect("async runtime available");
        let _ = tx.send(outcome);
    });
    rx
}

/// The job's outcome, or `None` when it did not finish within `within`.
fn finish(rx: &mpsc::Receiver<JobOutcome>, within: Duration) -> Option<JobOutcome> {
    rx.recv_timeout(within).ok()
}

fn run_job(sched: &Arc<DistributedScheduler>, partitions: usize, within: Duration) -> JobOutcome {
    finish(&start_job(sched, partitions), within).expect("job did not terminate")
}

fn wait_until(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn test_always_fails() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::fail(FailureKind::Retryable, "boom"));
    let sched = Arc::new(quick(3));
    register(&sched, &worker, 4);

    let outcome = run_job(&sched, 1, Duration::from_secs(20));

    assert!(
        matches!(outcome, Err(SchedulerError::MaxTaskFailures(_))),
        "got {outcome:?}"
    );
    assert_eq!(worker.task_count(), 3, "one attempt per allowed failure");
}

#[test]
fn test_failures_per_partition() {
    let sim = Sim::new();
    let worker = sim.scripted(
        FakeWorker::builder()
            .partition_script(0, vec![Behavior::fail(FailureKind::Retryable, "boom")]),
    );
    let sched = Arc::new(quick(3));
    register(&sched, &worker, 4);

    let outcome = run_job(&sched, 2, Duration::from_secs(20));

    assert!(matches!(outcome, Err(SchedulerError::MaxTaskFailures(_))));
    let attempts = |partition: usize| {
        worker
            .received()
            .iter()
            .filter(|t| t.partition_id == partition)
            .count()
    };
    assert_eq!(attempts(0), 3, "the failing partition is capped");
    assert_eq!(attempts(1), 1, "a finished partition is not rerun");
}

#[test]
fn test_stage_resubmit() {
    let sim = Sim::new();
    let worker = sim.scripted(FakeWorker::builder().partition_script(
        1,
        vec![
            Behavior::fail(FailureKind::Retryable, "first attempt"),
            Behavior::succeed(),
        ],
    ));
    let sched = Arc::new(quick(4));
    register(&sched, &worker, 4);

    let outcome = run_job(&sched, 2, Duration::from_secs(20));

    let results = outcome.expect("one retry is within budget");
    assert_eq!(results.len(), 2);
    let ran_p0 = worker
        .received()
        .iter()
        .filter(|t| t.partition_id == 0)
        .count();
    assert_eq!(
        ran_p0, 1,
        "a completed partition must not be dispatched again"
    );
}

#[test]
fn test_queued_partitions() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::Slow {
        delay: Duration::from_millis(20),
    });
    let sched = Arc::new(quick(4));
    register(&sched, &worker, 2);

    let peak = Arc::new(AtomicUsize::new(0));
    let watcher = {
        let sched = Arc::clone(&sched);
        let peak = Arc::clone(&peak);
        sim.rt.spawn(async move {
            loop {
                peak.fetch_max(sched.total_inflight() as usize, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };

    let outcome = run_job(&sched, 12, Duration::from_secs(30));
    watcher.abort();

    assert_eq!(outcome.expect("queued, not failed").len(), 12);
    assert_eq!(worker.task_count(), 12, "no partition ran twice");
    assert!(
        peak.load(Ordering::SeqCst) <= 2,
        "in-flight exceeded capacity"
    );
}

#[test]
fn test_wrong_fingerprint() {
    let sim = Sim::new();
    let good = sim.worker(Behavior::succeed());
    let stale = sim.worker(Behavior::succeed());
    let unversioned = sim.worker(Behavior::succeed());
    let sched = Arc::new(quick(4).with_driver_fingerprint(42));

    assert!(
        sched
            .register_worker(good.addr(), caps("good", 4).with_registry_fingerprint(42))
            .is_ok()
    );
    assert!(matches!(
        sched.register_worker(stale.addr(), caps("stale", 4).with_registry_fingerprint(7)),
        Err(SchedulerError::WorkerRejected { .. })
    ));
    assert!(matches!(
        sched.register_worker(unversioned.addr(), caps("old", 4)),
        Err(SchedulerError::WorkerRejected { .. })
    ));

    let results = run_job(&sched, 6, Duration::from_secs(20)).expect("good worker runs all");

    assert_eq!(results.len(), 6);
    assert_eq!(good.task_count(), 6);
    assert_eq!(stale.task_count(), 0);
    assert_eq!(unversioned.task_count(), 0);
}

#[test]
fn test_all_workers_dead() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::succeed());
    let sched = Arc::new(quick(1000).with_job_timeout(Some(Duration::from_secs(2))));
    register(&sched, &worker, 4);
    sim.rt.block_on(worker.shutdown());

    let started = Instant::now();
    let outcome = run_job(&sched, 2, Duration::from_secs(20));

    assert!(
        matches!(outcome, Err(SchedulerError::JobTimeout { .. })),
        "got {outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn test_dead_cluster_errors() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::succeed());
    let sched = Arc::new(quick(3).with_job_timeout(Some(Duration::from_secs(15))));
    register(&sched, &worker, 4);
    sim.rt.block_on(worker.shutdown());

    let outcome = run_job(&sched, 2, Duration::from_secs(30));

    assert!(
        outcome.is_err(),
        "a cluster with no live worker cannot succeed"
    );
}

#[test]
fn test_deadline_frees_slots() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::Hang);
    let sched = Arc::new(quick(4).with_job_timeout(Some(Duration::from_millis(500))));
    register(&sched, &worker, 2);

    let outcome = run_job(&sched, 2, Duration::from_secs(10));

    assert!(matches!(outcome, Err(SchedulerError::JobTimeout { .. })));
    wait_until("in-flight slots to drain", Duration::from_secs(5), || {
        sched.total_inflight() == 0
    });
    assert!(sched.active_jobs().is_empty(), "job state was not released");
}

#[test]
fn test_cancel_job() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::Hang);
    let sched = Arc::new(quick(4));
    register(&sched, &worker, 2);

    let job = start_job(&sched, 2);
    wait_until("the job to register", Duration::from_secs(5), || {
        !sched.active_jobs().is_empty()
    });
    wait_until("tasks to reach the worker", Duration::from_secs(5), || {
        worker.task_count() == 2
    });
    let run_id = sched.active_jobs()[0];
    sched
        .cancel_job(run_id)
        .expect("a running job can be cancelled");

    let outcome = finish(&job, Duration::from_secs(10)).expect("cancel must end the job");
    assert!(
        matches!(outcome, Err(SchedulerError::Cancelled(id)) if id == run_id),
        "got {outcome:?}"
    );
    wait_until("in-flight slots to drain", Duration::from_secs(5), || {
        sched.total_inflight() == 0
    });
    assert!(sched.active_jobs().is_empty());
    assert!(
        sched.cancel_job(run_id).is_err(),
        "a finished job cannot be cancelled again"
    );
}

#[test]
fn test_dropped_connection() {
    let sim = Sim::new();
    let worker = sim.scripted(
        FakeWorker::builder().script(vec![Behavior::CloseMidResponse, Behavior::succeed()]),
    );
    let sched = Arc::new(quick(4));
    register(&sched, &worker, 4);

    let results = run_job(&sched, 1, Duration::from_secs(20)).expect("retry succeeds");

    assert_eq!(results.len(), 1, "the result is applied once");
    assert_eq!(worker.task_count(), 2, "one dropped attempt, one retry");
}

type SumFn = fn((TaskContext, Box<dyn Iterator<Item = i32>>)) -> i32;

fn sum_partition((_ctx, iter): (TaskContext, Box<dyn Iterator<Item = i32>>)) -> i32 {
    iter.sum()
}

/// A second success for an output that already has its result must not count again, or
/// the job ends with another partition's slot empty.
#[test]
fn test_duplicate_event() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let sched = LocalScheduler::new(3);
        let rdd: Arc<dyn Rdd<Item = i32>> = Arc::new(ParallelCollection::new(
            NEXT_RDD_ID.fetch_add(1, Ordering::SeqCst),
            vec![1, 2, 3, 4],
            2,
        ));
        let func = Arc::new(sum_partition as SumFn);
        let jt = JobTracker::from_scheduler(
            &sched,
            Arc::clone(&func),
            Arc::clone(&rdd),
            vec![0, 1],
            NoOpListener,
        )
        .await
        .expect("job tracker");
        let success = || CompletionEvent {
            task: TaskOption::ResultTask(
                ResultTask::new(
                    1,
                    jt.run_id,
                    jt.final_stage.id,
                    Arc::clone(&rdd),
                    Arc::clone(&func),
                    0,
                    vec![],
                    0,
                )
                .into(),
            ),
            reason: TaskEndReason::Success,
            result: Some(Box::new(3i32) as Box<dyn Data>),
        };

        let mut results: Vec<Option<i32>> = vec![None, None];
        let mut num_finished = 0;
        for _ in 0..2 {
            sched
                .on_event_success(success(), &mut results, &mut num_finished, Arc::clone(&jt))
                .await
                .expect("event");
        }

        assert_eq!(num_finished, 1, "a duplicate result was counted twice");
        assert_eq!(results, vec![Some(3), None]);
    });
}

fn through_proxy(sim: &Sim, worker: &FakeWorker, script: FaultScript) -> ChaosProxy {
    sim.rt
        .block_on(ChaosProxy::spawn(worker.addr(), script))
        .expect("proxy")
}

#[test]
fn test_delayed_frames() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::succeed());
    let mut script = FaultScript::none();
    for index in 0..8 {
        for kind in [EventKind::Request, EventKind::Response] {
            let delay = Duration::from_millis(20 + 40 * (index % 3));
            script = script.with_fault_at(kind, index, Fault::Delay(delay));
        }
    }
    let proxy = through_proxy(&sim, &worker, script);
    let sched = Arc::new(quick(4));
    sched
        .register_worker(proxy.addr(), caps("via-proxy", 4))
        .expect("accepted");

    let results = run_job(&sched, 4, Duration::from_secs(20)).expect("delays only slow it down");

    assert_eq!(results.len(), 4);
    assert_eq!(worker.task_count(), 4);
}

#[test]
fn test_duplicate_result() {
    let sim = Sim::new();
    let worker = sim.worker(Behavior::succeed());
    let mut script = FaultScript::none();
    for index in 0..4 {
        script = script.with_fault_at(EventKind::Response, index, Fault::Duplicate);
    }
    let proxy = through_proxy(&sim, &worker, script);
    let sched = Arc::new(quick(4));
    sched
        .register_worker(proxy.addr(), caps("via-proxy", 4))
        .expect("accepted");

    let results = run_job(&sched, 4, Duration::from_secs(20)).expect("duplicates are ignored");

    assert_eq!(results.len(), 4);
    assert_eq!(worker.task_count(), 4, "no task ran twice");
}

/// T3-14: results that arrive out of partition order are returned in partition order, each
/// carrying its own partition's bytes.
#[test]
fn test_reordered_results() {
    let sim = Sim::new();
    let worker = sim.scripted(
        FakeWorker::builder()
            .partition_script(
                0,
                vec![Behavior::Slow {
                    delay: Duration::from_millis(400),
                }],
            )
            .partition_script(
                1,
                vec![Behavior::Slow {
                    delay: Duration::from_millis(150),
                }],
            )
            .max_tasks(8),
    );
    let sched = Arc::new(quick(4));
    register(&sched, &worker, 8);

    let results = run_job(&sched, 4, Duration::from_secs(20)).expect("job completes");

    let partitions: Vec<u64> = results
        .iter()
        .map(|bytes| u64::from_le_bytes(bytes.as_slice().try_into().expect("8 bytes")))
        .collect();
    assert_eq!(partitions, vec![0, 1, 2, 3]);
}

/// T3-15: a result frame that is truncated or corrupted fails that task, which is retried
/// on the same worker; the worker stays alive and the job returns every partition.
#[test]
fn test_damaged_frames() {
    for fault in [
        Fault::Truncate { keep: 12 },
        Fault::Corrupt {
            offset: 40,
            xor: 0xff,
        },
    ] {
        let sim = Sim::new();
        let worker = sim.worker(Behavior::succeed());
        let script = FaultScript::none().with_fault_at(EventKind::Response, 0, fault);
        let proxy = through_proxy(&sim, &worker, script);
        let sched = Arc::new(quick(4));
        sched
            .register_worker(proxy.addr(), caps("via-proxy", 4))
            .expect("accepted");

        let results = run_job(&sched, 3, Duration::from_secs(30));

        let rows =
            results.unwrap_or_else(|e| panic!("{fault:?}: damaged frame was not retried: {e}"));
        assert_eq!(rows.len(), 3, "{fault:?}");
        assert!(
            worker.task_count() >= 3,
            "{fault:?}: worker stopped serving"
        );
    }
}
