//! The SQL stage scheduler against scripted workers: dependency order, late-bound input
//! locations, fetch-failure rollback, typed failures, cancellation, timeouts and worker
//! refusal. Every test runs in one process; no plan is decoded, so stage plans are plain bytes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_data::distributed::{
    FetchFailedInfo, ResultStatus, SQL_STAGE_KEY, SqlFailure, SqlFailureKind, SqlStagePayload,
    SqlTaskLimits, TableMiss, TableStore, TaskEnvelope, TaskResultEnvelope, TransportFrameKind,
    WireDecode, WireEncode, WorkerCapabilities, max_frame_len, read_transport_frame,
    try_encode_transport_frame,
};
use atomic_scheduler::{
    DistributedScheduler, LibResult, SchedulerError, SqlJob, SqlJobOutput, SqlJobStage, TablePin,
    TableRecovery,
};
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// What a scripted worker does with one task.
enum Reply {
    Answer(Box<TaskResultEnvelope>),
    Hang,
}

type Script = dyn Fn(&TaskEnvelope, &SqlStagePayload, usize) -> Reply + Send + Sync;

/// A worker on a loopback port that answers every task through `script`, which also gets the
/// number of tasks the same `(stage, task)` has received before.
struct Scripted {
    addr: SocketAddrV4,
    received: Arc<Mutex<Vec<(u32, usize)>>>,
    accept: JoinHandle<()>,
}

impl Scripted {
    async fn spawn(
        script: impl Fn(&TaskEnvelope, &SqlStagePayload, usize) -> Reply + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        let addr = SocketAddrV4::new(
            Ipv4Addr::LOCALHOST,
            listener.local_addr().expect("addr").port(),
        );
        let received = Arc::new(Mutex::new(Vec::new()));
        let script: Arc<Script> = Arc::new(script);
        let log = Arc::clone(&received);
        let accept = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let script = Arc::clone(&script);
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let Ok((TransportFrameKind::TaskEnvelope, bytes)) =
                        read_transport_frame(&mut stream, max_frame_len()).await
                    else {
                        return;
                    };
                    let task = TaskEnvelope::decode_wire(&bytes).expect("envelope");
                    let payload =
                        SqlStagePayload::decode_wire(&task.steps[0].payload).expect("payload");
                    let seen = {
                        let mut log = log.lock();
                        let seen = log
                            .iter()
                            .filter(|(s, t)| *s == payload.stage_id && *t == task.partition_id)
                            .count();
                        log.push((payload.stage_id, task.partition_id));
                        seen
                    };
                    match script(&task, &payload, seen) {
                        Reply::Answer(result) => {
                            let bytes = (*result).encode_wire().expect("encode");
                            let frame = try_encode_transport_frame(
                                TransportFrameKind::TaskResultEnvelope,
                                &bytes,
                            )
                            .expect("frame");
                            let _ = stream.write_all(&frame).await;
                        }
                        Reply::Hang => std::future::pending::<()>().await,
                    }
                });
            }
        });
        Self {
            addr,
            received,
            accept,
        }
    }

    fn tasks_of(&self, stage: u32) -> usize {
        self.received
            .lock()
            .iter()
            .filter(|(s, _)| *s == stage)
            .count()
    }

    fn total(&self) -> usize {
        self.received.lock().len()
    }
}

impl Drop for Scripted {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

fn ok(task: &TaskEnvelope, worker: &str, data: Vec<u8>, uri: Option<String>) -> Reply {
    Reply::Answer(Box::new(TaskResultEnvelope::ok(
        task.run_id,
        task.stage_id,
        task.task_id,
        task.attempt_id,
        task.partition_id,
        worker.to_string(),
        data,
        uri,
    )))
}

fn failed(task: &TaskEnvelope, status: ResultStatus, error: String) -> Reply {
    let mut result = TaskResultEnvelope::fatal_failure(
        task.run_id,
        task.stage_id,
        task.task_id,
        task.attempt_id,
        task.partition_id,
        "w".to_string(),
        error,
    );
    result.status = status;
    Reply::Answer(Box::new(result))
}

fn caps(id: &str) -> WorkerCapabilities {
    WorkerCapabilities::new(id.to_string(), 8, vec![SQL_STAGE_KEY.to_string()])
}

fn scheduler(workers: &[&Scripted]) -> Arc<DistributedScheduler> {
    let scheduler = DistributedScheduler::new(1)
        .with_max_task_failures(3)
        .with_resubmit_timeout(Duration::from_millis(40));
    for (i, worker) in workers.iter().enumerate() {
        scheduler
            .register_worker(worker.addr, caps(&format!("w{i}")))
            .expect("register");
    }
    Arc::new(scheduler)
}

fn stage(id: u32, tasks: usize, inputs: &[u32]) -> SqlJobStage {
    SqlJobStage {
        stage_id: id,
        shuffle_id: 100 + id as usize,
        task_count: tasks,
        plan_bytes: vec![id as u8],
        input_stage_ids: inputs.to_vec(),
        pins: Vec::new(),
        persist: false,
    }
}

/// Stage 1 (3 tasks) feeds stage 2 (2 tasks) feeds the final stage 3 (1 task).
fn chain() -> SqlJob {
    SqlJob {
        stages: vec![stage(1, 3, &[]), stage(2, 2, &[1]), stage(3, 1, &[2])],
        final_stage: 3,
        limits: SqlTaskLimits::default(),
        timeout: None,
        recovery: None,
        final_tasks: None,
    }
}

fn uri(stage: u32, task: usize, version: usize) -> String {
    format!("http://127.0.0.1:1/s{stage}/t{task}/v{version}")
}

/// Answers with the URI of `(stage, task)` at the given version and returns the task index
/// from the final stage.
fn healthy(task: &TaskEnvelope, payload: &SqlStagePayload, seen: usize) -> Reply {
    if payload.output_shuffle_id.is_some() {
        ok(
            task,
            "w",
            Vec::new(),
            Some(uri(payload.stage_id, task.partition_id, seen)),
        )
    } else {
        ok(task, "w", vec![task.partition_id as u8], None)
    }
}

async fn run(
    scheduler: &Arc<DistributedScheduler>,
    job: SqlJob,
) -> Result<SqlJobOutput, SchedulerError> {
    tokio::time::timeout(Duration::from_secs(30), scheduler.run_sql_job(job))
        .await
        .expect("the job must end")
}

#[tokio::test]
async fn test_stage_order() {
    let worker = Scripted::spawn(healthy).await;
    let scheduler = scheduler(&[&worker]);

    let output = run(&scheduler, chain()).await.expect("job");

    assert_eq!(output.results, vec![vec![0_u8]]);
    let stats: Vec<_> = output
        .stats
        .iter()
        .map(|s| (s.stage_id, s.dispatched, s.reruns))
        .collect();
    assert_eq!(stats, vec![(1, 3, 0), (2, 2, 0), (3, 1, 0)]);
    assert_eq!(worker.total(), 6);
}

#[tokio::test]
async fn test_inputs_bound() {
    // Stage 2 checks the locations the scheduler bound into its payload.
    let worker = Scripted::spawn(|task, payload, seen| {
        if payload.stage_id == 2 {
            let locations = &payload.inputs[0].locations;
            let expected: Vec<Option<String>> = (0..3).map(|t| Some(uri(1, t, 0))).collect();
            assert_eq!(locations, &expected);
            assert_eq!(payload.inputs[0].shuffle_id, 101);
            assert_eq!(payload.output_shuffle_id, Some(102));
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let output = run(&scheduler, chain()).await.expect("job");

    assert_eq!(output.results.len(), 1);
}

#[tokio::test]
async fn test_fetch_rollback() {
    // The first attempt of stage-2 task 0 cannot read map 1 of stage 1.
    let worker = Scripted::spawn(|task, payload, seen| {
        if payload.stage_id == 2 && task.partition_id == 0 && seen == 0 {
            let info = FetchFailedInfo {
                shuffle_id: 101,
                map_id: 1,
                server_uri: uri(1, 1, 0),
            };
            return failed(task, ResultStatus::FetchFailed, info.to_line());
        }
        if payload.stage_id == 2 && task.partition_id == 0 {
            // The retry sees the rerun's location for map 1 and the old ones for the rest.
            let locations = &payload.inputs[0].locations;
            assert_eq!(locations[1].as_deref(), Some(uri(1, 1, 1).as_str()));
            assert_eq!(locations[0].as_deref(), Some(uri(1, 0, 0).as_str()));
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let output = run(&scheduler, chain()).await.expect("job");

    let map = &output.stats[0];
    assert_eq!((map.dispatched, map.reruns), (4, 1), "only map 1 reruns");
    assert_eq!(
        output.stats[1].dispatched, 3,
        "the reader is dispatched again"
    );
    assert_eq!(worker.tasks_of(1), 4);
}

#[tokio::test]
async fn test_shared_loss() {
    // Both readers lose the same output at the same time: one rerun serves both.
    let worker = Scripted::spawn(|task, payload, seen| {
        if payload.stage_id == 2 && seen == 0 {
            let info = FetchFailedInfo {
                shuffle_id: 101,
                map_id: 2,
                server_uri: uri(1, 2, 0),
            };
            return failed(task, ResultStatus::FetchFailed, info.to_line());
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let output = run(&scheduler, chain()).await.expect("job");

    assert_eq!(output.stats[0].reruns, 1);
    assert_eq!(worker.tasks_of(1), 4);
}

#[tokio::test]
async fn test_server_lost() {
    // A server that held two outputs of stage 1 is gone: both rerun, the third does not.
    let lost = "http://127.0.0.1:1/dead";
    let worker = Scripted::spawn(move |task, payload, seen| {
        if payload.stage_id == 1 && seen == 0 && task.partition_id != 2 {
            return ok(task, "w", Vec::new(), Some(lost.to_string()));
        }
        if payload.stage_id == 2
            && payload.inputs[0]
                .locations
                .iter()
                .any(|l| l.as_deref() == Some(lost))
        {
            let map_id = payload.inputs[0]
                .locations
                .iter()
                .position(|l| l.as_deref() == Some(lost))
                .expect("lost slot");
            let info = FetchFailedInfo {
                shuffle_id: 101,
                map_id,
                server_uri: lost.to_string(),
            };
            return failed(task, ResultStatus::FetchFailed, info.to_line());
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let output = run(&scheduler, chain()).await.expect("job");

    assert_eq!(output.stats[0].reruns, 2);
    assert_eq!(output.stats[0].dispatched, 5);
}

#[tokio::test]
async fn test_loss_budget() {
    // Reads that never succeed end in a typed error, not a loop.
    let worker = Scripted::spawn(|task, payload, seen| {
        if payload.stage_id == 2 {
            let info = FetchFailedInfo {
                shuffle_id: 101,
                map_id: 0,
                server_uri: uri(1, 0, seen),
            };
            return failed(task, ResultStatus::FetchFailed, info.to_line());
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let error = run(&scheduler, chain()).await.expect_err("never readable");

    assert!(
        matches!(error, SchedulerError::MaxTaskFailures(_)),
        "{error}"
    );
}

#[tokio::test]
async fn test_typed_failure() {
    let worker = Scripted::spawn(|task, payload, seen| {
        if payload.stage_id == 3 {
            let failure = SqlFailure::new(SqlFailureKind::MemoryExceeded, "pool exhausted");
            return failed(task, ResultStatus::FatalFailure, failure.to_line());
        }
        healthy(task, payload, seen)
    })
    .await;
    let scheduler = scheduler(&[&worker]);

    let error = run(&scheduler, chain()).await.expect_err("memory");

    match error {
        SchedulerError::SqlTask {
            stage_id, failure, ..
        } => {
            assert_eq!(stage_id, 3);
            assert_eq!(failure.kind, SqlFailureKind::MemoryExceeded);
        }
        other => panic!("expected a typed failure, got {other}"),
    }
    assert_eq!(worker.tasks_of(3), 1, "a fatal failure is not retried");
}

#[tokio::test]
async fn test_cancel_job() {
    let worker = Scripted::spawn(|_, _, _| Reply::Hang).await;
    let scheduler = scheduler(&[&worker]);
    let handle = tokio::spawn({
        let scheduler = Arc::clone(&scheduler);
        async move { scheduler.run_sql_job(chain()).await }
    });
    let started = Instant::now();
    let run_id = loop {
        if let Some(id) = scheduler.active_jobs().first() {
            break *id;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "job never registered"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    scheduler.cancel_job(run_id).expect("cancel");

    let error = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelled job ends")
        .expect("join")
        .expect_err("cancelled");
    assert!(
        matches!(error, SchedulerError::Cancelled(id) if id == run_id),
        "{error}"
    );
    assert!(scheduler.active_jobs().is_empty());
}

#[tokio::test]
async fn test_job_deadline() {
    let worker = Scripted::spawn(|_, _, _| Reply::Hang).await;
    let scheduler = scheduler(&[&worker]);
    let mut job = chain();
    job.timeout = Some(Duration::from_millis(300));

    let started = Instant::now();
    let error = run(&scheduler, job).await.expect_err("deadline");

    assert!(
        matches!(error, SchedulerError::JobTimeout { .. }),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn test_no_workers() {
    let scheduler = Arc::new(DistributedScheduler::new(1));

    let error = run(&scheduler, chain()).await.expect_err("no workers");

    assert!(
        matches!(error, SchedulerError::NoCompatibleWorker(_)),
        "{error}"
    );
}

#[tokio::test]
async fn test_bad_fingerprint() {
    // The driver and the good worker agree on a fingerprint; the other worker does not, is
    // refused at registration, and never receives a stage.
    let good = Scripted::spawn(healthy).await;
    let stale = Scripted::spawn(healthy).await;
    let scheduler = DistributedScheduler::new(1).with_driver_fingerprint(0xA11CE);
    scheduler
        .register_worker(good.addr, caps("good").with_registry_fingerprint(0xA11CE))
        .expect("matching worker");
    let refused =
        scheduler.register_worker(stale.addr, caps("stale").with_registry_fingerprint(0xB0B));
    assert!(matches!(
        refused,
        Err(SchedulerError::WorkerRejected { .. })
    ));

    let output = run(&Arc::new(scheduler), chain()).await.expect("job");

    assert_eq!(output.results.len(), 1);
    assert_eq!(stale.total(), 0, "a mismatched worker received a SQL stage");
    assert_eq!(good.total(), 6);
}

#[tokio::test]
async fn test_no_sql_handler() {
    // A worker that does not advertise the SQL stage handler is never given a stage.
    let worker = Scripted::spawn(healthy).await;
    let scheduler = DistributedScheduler::new(1);
    scheduler
        .register_worker(
            worker.addr,
            WorkerCapabilities::new("plain".into(), 4, vec!["other::task".into()]),
        )
        .expect("register");

    let error = run(&Arc::new(scheduler), chain())
        .await
        .expect_err("incapable");

    assert!(
        matches!(error, SchedulerError::NoCompatibleWorker(_)),
        "{error}"
    );
    assert_eq!(worker.total(), 0);
}

#[tokio::test]
async fn test_invalid_job() {
    let scheduler = Arc::new(DistributedScheduler::new(1));
    let mut job = chain();
    job.stages[1].input_stage_ids = vec![9];

    let error = run(&scheduler, job).await.expect_err("unknown input");

    assert!(matches!(error, SchedulerError::JobAborted(_)), "{error}");
}

/// A recovery that records what it was asked to rebuild and, as a rebuilt partition does,
/// registers `holder` as the new holder of the RDD cache partition.
struct Rebuilds {
    scheduler: Arc<DistributedScheduler>,
    holder: SocketAddrV4,
    asked: Mutex<Vec<TablePin>>,
}

impl std::fmt::Debug for Rebuilds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Rebuilds")
    }
}

impl TableRecovery for Rebuilds {
    fn recover<'a>(
        &'a self,
        miss: TablePin,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = LibResult<()>> + Send + 'a>> {
        Box::pin(async move {
            self.asked.lock().push(miss);
            self.scheduler
                .register_cache_locs(&[(miss.id, miss.partition)], self.holder);
            Ok(())
        })
    }
}

fn scan_pin(partition: usize) -> Option<TablePin> {
    Some(TablePin {
        store: TableStore::Cache,
        id: 5,
        partition,
    })
}

/// One final stage of `tasks` scan tasks, task `t` pinned to partition `t` of cache 5.
fn scan_job(tasks: usize) -> SqlJob {
    let mut stage = stage(1, tasks, &[]);
    stage.pins = (0..tasks).map(scan_pin).collect();
    SqlJob {
        stages: vec![stage],
        final_stage: 1,
        limits: SqlTaskLimits::default(),
        timeout: None,
        recovery: None,
        final_tasks: None,
    }
}

#[tokio::test]
async fn test_pinned_scan() {
    let (a, b) = (
        Scripted::spawn(healthy).await,
        Scripted::spawn(healthy).await,
    );
    let scheduler = scheduler(&[&a, &b]);
    scheduler.register_cache_locs(&[(5, 0)], b.addr);
    scheduler.register_cache_locs(&[(5, 1)], a.addr);
    scheduler.register_cache_locs(&[(5, 2)], b.addr);

    run(&scheduler, scan_job(3)).await.expect("job");

    assert_eq!(*a.received.lock(), vec![(1, 1)]);
    let mut on_b = b.received.lock().clone();
    on_b.sort_unstable();
    assert_eq!(on_b, vec![(1, 0), (1, 2)]);
}

#[tokio::test]
async fn test_miss_recovers() {
    let miss = TableMiss {
        store: TableStore::Cache,
        id: 5,
        partition: 0,
    };
    // `a` holds partition 0 but lost it; `b` serves it once it is rebuilt there.
    let a = Scripted::spawn(move |task, payload, seen| {
        if seen == 0 {
            failed(
                task,
                ResultStatus::FatalFailure,
                miss.into_failure().to_line(),
            )
        } else {
            healthy(task, payload, seen)
        }
    })
    .await;
    let b = Scripted::spawn(healthy).await;
    let scheduler = scheduler(&[&a, &b]);
    scheduler.register_cache_locs(&[(5, 0)], a.addr);
    let recovery = Arc::new(Rebuilds {
        scheduler: Arc::clone(&scheduler),
        holder: b.addr,
        asked: Mutex::new(Vec::new()),
    });
    let mut job = scan_job(1);
    job.recovery = Some(recovery.clone());

    let output = run(&scheduler, job).await.expect("job");

    assert_eq!(*recovery.asked.lock(), vec![scan_pin(0).expect("pin")]);
    assert_eq!(
        output.stats[0].dispatched, 2,
        "the scan is dispatched again"
    );
    assert_eq!(
        *a.received.lock(),
        vec![(1, 0)],
        "the stale holder is not asked twice"
    );
    assert_eq!(
        *b.received.lock(),
        vec![(1, 0)],
        "the retry runs on the rebuilt holder"
    );
}

#[tokio::test]
async fn test_miss_unrecovered() {
    let miss = TableMiss {
        store: TableStore::Cache,
        id: 5,
        partition: 0,
    };
    let a = Scripted::spawn(move |task, _, _| {
        failed(
            task,
            ResultStatus::FatalFailure,
            miss.into_failure().to_line(),
        )
    })
    .await;
    let scheduler = scheduler(&[&a]);
    scheduler.register_cache_locs(&[(5, 0)], a.addr);

    let error = run(&scheduler, scan_job(1)).await.expect_err("no recovery");

    assert!(
        matches!(&error, SchedulerError::TaskFailed(m) if m.contains("no recovery")),
        "{error}"
    );
}

#[tokio::test]
async fn test_persisted_final() {
    let worker = Scripted::spawn(|task, payload, _| {
        assert_eq!(
            payload.output_shuffle_id,
            Some(101),
            "a persisted stage stores its output"
        );
        ok(task, "w", Vec::new(), Some(uri(1, task.partition_id, 0)))
    })
    .await;
    let scheduler = scheduler(&[&worker]);
    let mut job = scan_job(2);
    job.stages[0].pins = Vec::new();
    job.stages[0].persist = true;

    let output = run(&scheduler, job).await.expect("job");

    assert!(output.results.iter().all(Vec::is_empty), "no rows return");
    let holders = scheduler.table_holders(101);
    assert_eq!(holders.len(), 2);
    for (task, holder) in holders.iter().enumerate() {
        let holder = holder.as_ref().expect("holder");
        assert_eq!(holder.endpoint, worker.addr);
        assert_eq!(holder.server_uri, uri(1, task, 0));
    }
}

#[tokio::test]
async fn test_final_tasks() {
    let worker = Scripted::spawn(healthy).await;
    let scheduler = scheduler(&[&worker]);
    let mut job = scan_job(4);
    job.stages[0].pins = Vec::new();
    job.final_tasks = Some(vec![1, 3]);

    let output = run(&scheduler, job).await.expect("job");

    assert_eq!(output.stats[0].dispatched, 2);
    let mut seen = worker.received.lock().clone();
    seen.sort_unstable();
    assert_eq!(seen, vec![(1, 1), (1, 3)]);
}
