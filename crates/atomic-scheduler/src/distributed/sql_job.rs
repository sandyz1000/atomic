//! Scheduling of a distributed SQL query as stages of worker tasks.
//!
//! A query arrives already split into stages and serialized (the scheduler never sees a plan,
//! only bytes). Each stage runs one `SqlStage` task per output partition through the same
//! dispatch path as every other task, so capacity accounting, transport retries, capability
//! checks, the task timeout and worker removal apply unchanged. This module adds what is
//! specific to a stage graph:
//!
//! - stages run in dependency order, independent stages together;
//! - each task's input locations are bound when it is dispatched, after the upstream stage has
//!   finished, from the locations the upstream tasks reported;
//! - a task that cannot read an upstream output reports `FetchFailed`; the scheduler marks the
//!   outputs of that server lost, reruns only those upstream tasks, and then retries the
//!   reader;
//! - the job honours cancellation and one wall-clock deadline for all stages.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddrV4;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use atomic_data::distributed::{
    FetchFailedInfo, ResultStatus, SqlFailure, SqlFailureKind, SqlStageInputRef, SqlStagePayload,
    SqlTaskLimits, TableMiss, TaskEnvelope,
};
use futures::future::{BoxFuture, try_join_all};
use parking_lot::Mutex;

use crate::base::NativeScheduler;
use crate::error::{LibResult, SchedulerError};

use super::DistributedScheduler;
use super::table_pin::{TableHolder, TablePin, TableRecovery};

/// Extra time a task's result may take beyond the task's own limit.
const TIMEOUT_GRACE: Duration = Duration::from_secs(10);

/// One stage of a [`SqlJob`].
#[derive(Debug, Clone)]
pub struct SqlJobStage {
    pub stage_id: u32,
    /// Shuffle id the stage's tasks store their buckets under. Ignored for the final stage.
    pub shuffle_id: usize,
    pub task_count: usize,
    /// `datafusion-proto` bytes of the stage plan.
    pub plan_bytes: Vec<u8>,
    /// Stages this stage reads.
    pub input_stage_ids: Vec<u32>,
    /// The table partition each task scans, by task; empty when the stage scans no table. A
    /// pinned task runs on the worker that holds its partition.
    pub pins: Vec<Option<TablePin>>,
    /// The stage's output outlives the job: its tasks store partition `t` under
    /// `(shuffle_id, t, 0)` and the scheduler records each holder as table `shuffle_id`'s
    /// partition `t`. A persisted final stage returns no rows.
    pub persist: bool,
}

/// A whole query, split into stages. Stage ids must be unique and every input id must name a
/// stage of the job.
#[derive(Debug, Clone)]
pub struct SqlJob {
    pub stages: Vec<SqlJobStage>,
    /// The stage whose tasks return the query result.
    pub final_stage: u32,
    pub limits: SqlTaskLimits,
    /// Wall-clock budget of the whole job; the scheduler's `job_timeout` applies when unset.
    pub timeout: Option<Duration>,
    /// Rebuilds a table partition a worker lost; without it a lost partition fails the job.
    pub recovery: Option<Arc<dyn TableRecovery>>,
    /// Run only these tasks of the final stage. Rebuilding lost partitions of a persisted
    /// table reruns just their producing tasks.
    pub final_tasks: Option<Vec<usize>>,
}

/// What ran for one stage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlStageStats {
    pub stage_id: u32,
    pub task_count: usize,
    /// Tasks sent to workers, reruns and retries included.
    pub dispatched: usize,
    /// Tasks rerun because a downstream reader could not fetch their output.
    pub reruns: usize,
    /// Successful tasks per worker id.
    pub workers: BTreeMap<String, usize>,
    /// Result bytes returned to the driver. Zero for every stage but the final one.
    pub bytes_to_driver: usize,
}

/// The outcome of a [`SqlJob`].
#[derive(Debug, Clone)]
pub struct SqlJobOutput {
    pub run_id: usize,
    /// The final stage's result bytes, one entry per task, in task order.
    pub results: Vec<Vec<u8>>,
    pub stats: Vec<SqlStageStats>,
}

/// A point in the life of a [`SqlJob`] reported to the observer.
#[derive(Debug, Clone)]
pub enum SqlStageEvent {
    /// Every input of the stage is available and its tasks are about to be dispatched.
    Started { run_id: usize, stage_id: u32 },
    /// Every task of the stage has succeeded. `stats` is the stage's state at that moment.
    Finished { run_id: usize, stats: SqlStageStats },
}

/// Receives [`SqlStageEvent`]s synchronously, on the thread that drives the job. It must
/// return quickly; it exists for progress reporting and for tests that inject faults between
/// stages.
pub type SqlJobObserver = Arc<dyn Fn(&SqlStageEvent) + Send + Sync>;

impl DistributedScheduler {
    /// Report every stage start and finish of every SQL job to `observer`. The first observer
    /// set stays; a later call is ignored.
    pub fn set_sql_observer(&self, observer: SqlJobObserver) {
        let _ = self.sql_observer.set(observer);
    }

    /// Run `job` on the registered workers and return the final stage's results.
    ///
    /// The job is registered like any other: [`active_jobs`](Self::active_jobs) lists its run
    /// id and [`cancel_job`](Self::cancel_job) stops it, dropping every queued and in-flight
    /// dispatch.
    ///
    /// # Errors
    ///
    /// - [`SchedulerError::SqlTask`] when a task fails with a typed SQL failure;
    /// - [`SchedulerError::MaxTaskFailures`] when a task spends its failure budget;
    /// - [`SchedulerError::JobTimeout`] and [`SchedulerError::Cancelled`];
    /// - [`SchedulerError::NoCompatibleWorker`] when no worker can take a task.
    pub async fn run_sql_job(&self, job: SqlJob) -> LibResult<SqlJobOutput> {
        let run_id = self.state.get_next_job_id();
        let timeout = job.timeout.or(self.job_timeout);
        let run = Arc::new(SqlJobRun::new(self.clone(), run_id, job)?);

        self.job_started(run_id);
        let _registered = RegisteredJob {
            scheduler: self,
            run_id,
        };
        let token = self
            .job_cancel_tokens
            .get(&run_id)
            .map(|token| token.clone())
            .unwrap_or_default();
        let outcome = tokio::select! {
            outcome = run.execute() => outcome,
            () = token.cancelled() => Err(SchedulerError::Cancelled(run_id)),
            () = deadline(timeout) => Err(SchedulerError::JobTimeout {
                run_id,
                timeout: timeout.unwrap_or_default(),
            }),
        };
        outcome
    }
}

/// Unregisters the job when `run_sql_job` ends or its future is dropped.
struct RegisteredJob<'a> {
    scheduler: &'a DistributedScheduler,
    run_id: usize,
}

impl Drop for RegisteredJob<'_> {
    fn drop(&mut self) {
        self.scheduler.job_finished(self.run_id);
    }
}

async fn deadline(timeout: Option<Duration>) {
    match timeout {
        Some(timeout) => crate::dispatch_rt::sleep(timeout).await,
        None => std::future::pending().await,
    }
}

/// State of one stage while the job runs.
struct StageRun {
    spec: SqlJobStage,
    is_final: bool,
    /// Shuffle-server URI of each task's output, by task; `None` until the task finishes or
    /// once its output is declared lost.
    locations: Mutex<Vec<Option<String>>>,
    /// Result bytes of the final stage, by task.
    results: Mutex<Vec<Option<Vec<u8>>>>,
    /// Serializes the rerun of one task, so concurrent readers that lost the same output
    /// trigger one rerun and then all see its new location.
    rerun_guards: Vec<tokio::sync::Mutex<()>>,
    dispatched: AtomicUsize,
    reruns: AtomicUsize,
    workers: Mutex<BTreeMap<String, usize>>,
    bytes_to_driver: AtomicUsize,
}

impl StageRun {
    fn new(spec: SqlJobStage, is_final: bool) -> Self {
        let tasks = spec.task_count;
        Self {
            spec,
            is_final,
            locations: Mutex::new(vec![None; tasks]),
            results: Mutex::new(vec![None; tasks]),
            rerun_guards: (0..tasks).map(|_| tokio::sync::Mutex::new(())).collect(),
            dispatched: AtomicUsize::new(0),
            reruns: AtomicUsize::new(0),
            workers: Mutex::new(BTreeMap::new()),
            bytes_to_driver: AtomicUsize::new(0),
        }
    }

    fn stats(&self) -> SqlStageStats {
        SqlStageStats {
            stage_id: self.spec.stage_id,
            task_count: self.spec.task_count,
            dispatched: self.dispatched.load(Ordering::SeqCst),
            reruns: self.reruns.load(Ordering::SeqCst),
            workers: self.workers.lock().clone(),
            bytes_to_driver: self.bytes_to_driver.load(Ordering::SeqCst),
        }
    }
}

struct SqlJobRun {
    scheduler: DistributedScheduler,
    run_id: usize,
    limits: SqlTaskLimits,
    recovery: Option<Arc<dyn TableRecovery>>,
    final_tasks: Option<Vec<usize>>,
    /// How long the driver waits for one task's result.
    task_timeout: Option<Duration>,
    stages: Vec<StageRun>,
    by_stage_id: HashMap<u32, usize>,
    by_shuffle_id: HashMap<usize, usize>,
    final_index: usize,
}

impl SqlJobRun {
    fn new(scheduler: DistributedScheduler, run_id: usize, job: SqlJob) -> LibResult<Self> {
        // A task with its own time limit gets a little longer to report it: the worker's typed
        // timeout must arrive before the driver gives up on the connection.
        let task_timeout = match job.limits.timeout_ms {
            0 => scheduler.task_timeout,
            ms => Some(Duration::from_millis(ms) + TIMEOUT_GRACE),
        };
        let invalid =
            |reason: String| SchedulerError::JobAborted(format!("invalid SQL job: {reason}"));
        let mut by_stage_id = HashMap::new();
        let mut by_shuffle_id = HashMap::new();
        for (index, stage) in job.stages.iter().enumerate() {
            if stage.task_count == 0 {
                return Err(invalid(format!("stage {} has no tasks", stage.stage_id)));
            }
            if by_stage_id.insert(stage.stage_id, index).is_some() {
                return Err(invalid(format!("duplicate stage {}", stage.stage_id)));
            }
            if (stage.stage_id != job.final_stage || stage.persist)
                && by_shuffle_id.insert(stage.shuffle_id, index).is_some()
            {
                return Err(invalid(format!("duplicate shuffle {}", stage.shuffle_id)));
            }
        }
        let final_index = *by_stage_id
            .get(&job.final_stage)
            .ok_or_else(|| invalid(format!("no final stage {}", job.final_stage)))?;
        for stage in &job.stages {
            if let Some(missing) = stage
                .input_stage_ids
                .iter()
                .find(|id| !by_stage_id.contains_key(id))
            {
                return Err(invalid(format!(
                    "stage {} reads unknown stage {missing}",
                    stage.stage_id
                )));
            }
        }
        let final_stage = job.final_stage;
        let final_task_count = job.stages[final_index].task_count;
        if let Some(tasks) = &job.final_tasks
            && let Some(bad) = tasks.iter().find(|&&task| task >= final_task_count)
        {
            return Err(invalid(format!(
                "final stage has {final_task_count} tasks, asked to run task {bad}"
            )));
        }
        for stage in &job.stages {
            if !stage.pins.is_empty() && stage.pins.len() != stage.task_count {
                return Err(invalid(format!(
                    "stage {} has {} tasks but {} pins",
                    stage.stage_id,
                    stage.task_count,
                    stage.pins.len()
                )));
            }
        }
        let stages = job
            .stages
            .into_iter()
            .map(|spec| {
                let is_final = spec.stage_id == final_stage;
                StageRun::new(spec, is_final)
            })
            .collect();
        Ok(Self {
            scheduler,
            run_id,
            limits: job.limits,
            recovery: job.recovery,
            final_tasks: job.final_tasks,
            task_timeout,
            stages,
            by_stage_id,
            by_shuffle_id,
            final_index,
        })
    }

    async fn execute(self: &Arc<Self>) -> LibResult<SqlJobOutput> {
        let mut finished = vec![false; self.stages.len()];
        while finished.iter().any(|done| !done) {
            let ready: Vec<usize> = (0..self.stages.len())
                .filter(|&index| !finished[index] && self.inputs_finished(index, &finished))
                .collect();
            if ready.is_empty() {
                return Err(SchedulerError::JobAborted(
                    "invalid SQL job: stage inputs form a cycle".to_string(),
                ));
            }
            try_join_all(ready.iter().map(|&index| self.run_stage(index))).await?;
            for index in ready {
                finished[index] = true;
            }
        }
        let results = self.stages[self.final_index]
            .results
            .lock()
            .iter_mut()
            .map(|slot| slot.take().unwrap_or_default())
            .collect();
        Ok(SqlJobOutput {
            run_id: self.run_id,
            results,
            stats: self.stages.iter().map(StageRun::stats).collect(),
        })
    }

    fn inputs_finished(&self, index: usize, finished: &[bool]) -> bool {
        self.stages[index]
            .spec
            .input_stage_ids
            .iter()
            .all(|id| finished[self.by_stage_id[id]])
    }

    async fn run_stage(self: &Arc<Self>, index: usize) -> LibResult<()> {
        let stage = &self.stages[index];
        self.notify(SqlStageEvent::Started {
            run_id: self.run_id,
            stage_id: stage.spec.stage_id,
        });
        let tasks: Vec<usize> = match (&self.final_tasks, stage.is_final) {
            (Some(only), true) => only.clone(),
            _ => (0..stage.spec.task_count).collect(),
        };
        try_join_all(
            tasks
                .into_iter()
                .map(|task| self.run_task(index, task, false)),
        )
        .await?;
        self.notify(SqlStageEvent::Finished {
            run_id: self.run_id,
            stats: stage.stats(),
        });
        Ok(())
    }

    fn notify(&self, event: SqlStageEvent) {
        if let Some(observer) = self.scheduler.sql_observer.get() {
            observer(&event);
        }
    }

    /// Run one task to success, recovering lost upstream outputs as needed. Boxed because a
    /// recovery reruns upstream tasks through this same function.
    fn run_task<'a>(
        self: &'a Arc<Self>,
        index: usize,
        task: usize,
        rerun: bool,
    ) -> BoxFuture<'a, LibResult<()>> {
        Box::pin(async move {
            let stage = &self.stages[index];
            if rerun {
                stage.reruns.fetch_add(1, Ordering::SeqCst);
            }
            let max_failures = self.scheduler.max_task_failures;
            let mut failures = 0;
            loop {
                self.recover_unbound_inputs(index).await?;
                let envelope = self.envelope(index, task)?;
                stage.dispatched.fetch_add(1, Ordering::SeqCst);
                let pin = stage.spec.pins.get(task).copied().flatten();
                let preferred = pin.and_then(|pin| self.scheduler.pinned_endpoint(&pin));
                let (result, worker) = self
                    .scheduler
                    .submit_native_task_timed(&envelope, preferred, self.task_timeout)
                    .await?;
                // The task ran elsewhere than where its partition was registered: that holder
                // is unreachable, so its entry is stale.
                if let (Some(pin), Some(holder)) = (pin, preferred)
                    && holder != worker
                {
                    self.scheduler.forget_holder(&pin, holder);
                }
                match result.status {
                    ResultStatus::Success => {
                        self.scheduler.merge_accumulator(&result.accumulator_deltas);
                        self.record_success(index, task, result, worker)?;
                        return Ok(());
                    }
                    ResultStatus::FetchFailed => {
                        failures += 1;
                        let reason = result.error.unwrap_or_default();
                        if failures >= max_failures {
                            return Err(SchedulerError::MaxTaskFailures(format!(
                                "stage {} task {task}: {reason}",
                                stage.spec.stage_id
                            )));
                        }
                        let info = FetchFailedInfo::find_in(&reason).ok_or_else(|| {
                            SchedulerError::TaskFailed(format!(
                                "fetch failure without a map output: {reason}"
                            ))
                        })?;
                        self.recover(info).await?;
                    }
                    ResultStatus::RetryableFailure => {
                        failures += 1;
                        let reason = result.error.unwrap_or_default();
                        if failures >= max_failures {
                            return Err(SchedulerError::MaxTaskFailures(format!(
                                "stage {} task {task}: {reason}",
                                stage.spec.stage_id
                            )));
                        }
                        let delay = Duration::from_millis(200 * (1u64 << failures).min(16));
                        crate::dispatch_rt::sleep(delay).await;
                    }
                    ResultStatus::FatalFailure | ResultStatus::CacheMiss => {
                        let reason = result.error.unwrap_or_default();
                        let Some(miss) = table_miss(&reason) else {
                            return Err(task_failure(stage.spec.stage_id, task, reason));
                        };
                        failures += 1;
                        if failures >= max_failures {
                            return Err(SchedulerError::MaxTaskFailures(format!(
                                "stage {} task {task}: {reason}",
                                stage.spec.stage_id
                            )));
                        }
                        self.recover_table(miss, worker).await?;
                    }
                }
            }
        })
    }

    fn record_success(
        &self,
        index: usize,
        task: usize,
        result: atomic_data::distributed::TaskResultEnvelope,
        worker: SocketAddrV4,
    ) -> LibResult<()> {
        let stage = &self.stages[index];
        *stage
            .workers
            .lock()
            .entry(result.worker_id.clone())
            .or_default() += 1;
        if stage.is_final && !stage.spec.persist {
            stage
                .bytes_to_driver
                .fetch_add(result.data.len(), Ordering::SeqCst);
            stage.results.lock()[task] = Some(result.data);
        } else {
            let uri = result.shuffle_server_uri.ok_or_else(|| {
                SchedulerError::TaskFailed(format!(
                    "stage {} task {task} succeeded but reported no shuffle server",
                    stage.spec.stage_id
                ))
            })?;
            if stage.spec.persist {
                self.scheduler.register_table_output(
                    stage.spec.shuffle_id,
                    task,
                    TableHolder {
                        endpoint: worker,
                        server_uri: uri.clone(),
                    },
                );
            }
            stage.locations.lock()[task] = Some(uri);
        }
        Ok(())
    }

    /// A scan found its table partition missing on `worker`: forget that holder, have the
    /// job's recovery rebuild the partition, and let the caller retry the task.
    async fn recover_table(&self, miss: TableMiss, worker: SocketAddrV4) -> LibResult<()> {
        let pin = TablePin {
            store: miss.store,
            id: miss.id,
            partition: miss.partition,
        };
        self.scheduler.forget_holder(&pin, worker);
        let recovery = self.recovery.as_ref().ok_or_else(|| {
            SchedulerError::TaskFailed(format!(
                "table partition {} of {:?} {} is missing on {worker} and the job has no recovery",
                miss.partition, miss.store, miss.id
            ))
        })?;
        log::warn!(
            "sql job {}: table {:?} {} partition {} missing on {worker}; rebuilding it",
            self.run_id,
            miss.store,
            miss.id,
            miss.partition
        );
        recovery.recover(pin).await
    }

    /// Build the envelope for `(index, task)` with the input locations known right now.
    fn envelope(&self, index: usize, task: usize) -> LibResult<TaskEnvelope> {
        let stage = &self.stages[index];
        let inputs = stage
            .spec
            .input_stage_ids
            .iter()
            .map(|id| {
                let upstream = &self.stages[self.by_stage_id[id]];
                SqlStageInputRef {
                    stage_id: upstream.spec.stage_id,
                    shuffle_id: upstream.spec.shuffle_id,
                    locations: upstream.locations.lock().clone(),
                }
            })
            .collect();
        let payload = SqlStagePayload {
            stage_id: stage.spec.stage_id,
            plan_bytes: stage.spec.plan_bytes.clone(),
            output_shuffle_id: (!stage.is_final || stage.spec.persist)
                .then_some(stage.spec.shuffle_id),
            inputs,
            limits: self.limits,
        };
        let step = payload
            .into_step()
            .map_err(|e| SchedulerError::TaskFailed(format!("sql stage payload encode: {e}")))?;
        Ok(TaskEnvelope::new(
            self.run_id,
            stage.spec.stage_id as usize,
            self.scheduler.state.get_next_task_id(),
            self.scheduler.attempt_id.fetch_add(1, Ordering::SeqCst),
            task,
            format!("sql-{}-s{}-t{task}", self.run_id, stage.spec.stage_id),
            vec![step],
            Vec::new(),
        ))
    }

    /// Rerun any upstream output that is not registered right now (lost earlier and not yet
    /// recovered), so a task is never dispatched with a hole in its inputs.
    async fn recover_unbound_inputs(self: &Arc<Self>, index: usize) -> LibResult<()> {
        let mut holes = Vec::new();
        for id in &self.stages[index].spec.input_stage_ids {
            let upstream = self.by_stage_id[id];
            for (task, slot) in self.stages[upstream].locations.lock().iter().enumerate() {
                if slot.is_none() {
                    holes.push((upstream, task));
                }
            }
        }
        try_join_all(
            holes
                .into_iter()
                .map(|(upstream, task)| self.recover_output(upstream, task, "")),
        )
        .await?;
        Ok(())
    }

    /// A reader could not fetch `info`'s output. If the server is gone, every output it held
    /// of that stage is gone, so all of them are rerun together.
    async fn recover(self: &Arc<Self>, info: FetchFailedInfo) -> LibResult<()> {
        let upstream = *self.by_shuffle_id.get(&info.shuffle_id).ok_or_else(|| {
            SchedulerError::TaskFailed(format!(
                "fetch failure for unknown shuffle {}",
                info.shuffle_id
            ))
        })?;
        let mut lost: Vec<usize> = self.stages[upstream]
            .locations
            .lock()
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.as_deref() == Some(info.server_uri.as_str()))
            .map(|(task, _)| task)
            .collect();
        if !lost.contains(&info.map_id) {
            lost.push(info.map_id);
        }
        log::warn!(
            "sql job {}: stage {} lost {} output(s) on {}; rerunning them",
            self.run_id,
            self.stages[upstream].spec.stage_id,
            lost.len(),
            info.server_uri
        );
        try_join_all(
            lost.into_iter()
                .map(|task| self.recover_output(upstream, task, &info.server_uri)),
        )
        .await?;
        Ok(())
    }

    /// Rerun `(upstream, task)` unless another reader already replaced its output since it
    /// was reported lost at `failed_uri`.
    async fn recover_output(
        self: &Arc<Self>,
        upstream: usize,
        task: usize,
        failed_uri: &str,
    ) -> LibResult<()> {
        let stage = &self.stages[upstream];
        let _guard = stage.rerun_guards[task].lock().await;
        {
            let mut locations = stage.locations.lock();
            match &locations[task] {
                Some(current) if current != failed_uri => return Ok(()),
                _ => locations[task] = None,
            }
        }
        self.run_task(upstream, task, true).await
    }
}

/// The table partition a failed result reports missing, if that is why it failed.
fn table_miss(message: &str) -> Option<TableMiss> {
    let failure = SqlFailure::find_in(message)?;
    (failure.kind == SqlFailureKind::TableMiss)
        .then(|| TableMiss::find_in(&failure.message))
        .flatten()
}

/// Map a failed result's text to the typed error: a stage task reports typed failures as one
/// line (`SqlFailure`); anything else is a plain task failure.
fn task_failure(stage_id: u32, task: usize, message: String) -> SchedulerError {
    match SqlFailure::find_in(&message) {
        Some(failure) => SchedulerError::SqlTask {
            stage_id,
            task,
            failure,
        },
        None => SchedulerError::TaskFailed(format!("stage {stage_id} task {task}: {message}")),
    }
}
