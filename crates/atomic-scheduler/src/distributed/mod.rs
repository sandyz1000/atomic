use std::{
    collections::{HashSet, VecDeque},
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc,
        atomic::{AtomicI16, AtomicUsize, Ordering},
    },
    time::Duration,
};

use atomic_data::{
    data::Data,
    dependency::ShuffleDependency,
    distributed::{
        EngineAction, PlatformInfo, StateMergePayload, Step, StepKind, TaskEnvelope, TaskRuntime,
        WireEncode, WorkerCapabilities, decode_payload,
    },
    local_resource::Backoff,
    rdd::Rdd,
    task::{ShuffleMapTask, TaskOption},
    task_context::PartitionFn,
    tls::TlsContext,
};
use dashmap::DashMap;
use parking_lot::Mutex;

use crate::{
    base::{NativeScheduler, SchedulerState},
    dag::{CompletionEvent, TaskEndReason},
    error::{LibResult, SchedulerError},
    job::JobTracker,
    planner::StagePlanner,
    stage::Stage,
};

mod allocator;
mod cache_dispatch;
mod connection_pool;
mod inflight;
mod job_runner;
pub(crate) mod locality;
mod map_recovery;
mod register_server;
pub(crate) mod retry;
mod shuffle_stage;
mod sql_job;
mod table_pin;
#[cfg(test)]
mod tests;
mod transport;
mod worker_pool;

pub use allocator::{
    AllocatorError, AllocatorResult, ResourceProfile, StaticAllocator, WorkerAllocator,
};
pub use cache_dispatch::CacheDispatch;
pub use map_recovery::MapStageStats;
pub use register_server::{RegisterRequest, start_register_server};
pub use shuffle_stage::ActiveShuffleStage;
pub use sql_job::{
    SqlJob, SqlJobObserver, SqlJobOutput, SqlJobStage, SqlStageEvent, SqlStageStats,
};
pub use table_pin::{TableHolder, TablePin, TableRecovery};
pub use worker_pool::InflightGuard;

/// Consecutive TCP-level failure count per worker before removal.
pub(crate) const MAX_WORKER_FAILURES: u32 = 3;

/// Default for `Config::max_task_failures`.
pub const DEFAULT_MAX_TASK_FAILURES: usize = 4;

/// Driver-side merge of `TaskResultEnvelope::accumulator_deltas`, installed by the
/// compute context. Called once per committed task result; a retried stage re-runs its
/// tasks, so accumulators in retried stages may over-count — same caveat as local mode.
pub type AccumulatorSink = Arc<dyn Fn(&[(usize, Vec<u8>)]) + Send + Sync>;

#[derive(Clone, Default)]
pub struct DistributedScheduler {
    pub(crate) state: SchedulerState,
    /// Transport-level dispatch retries per task submission (`submit_native_task`).
    pub(crate) max_failures: usize,
    /// Failures one `(stage, partition)` may accumulate before the job fails with
    /// `MaxTaskFailures`; counted across stage resubmits.
    pub(crate) max_task_failures: usize,
    /// Wall-clock budget for one job, covering dispatch retries, queueing and stage
    /// resubmits. `None` leaves a job bounded only by the per-task limits.
    pub(crate) job_timeout: Option<Duration>,
    /// Debounce before a batch of failed stages is resubmitted.
    pub(crate) resubmit_timeout: Duration,
    /// Accept workers that advertise registry fingerprint 0 (no version information).
    pub(crate) allow_unversioned_workers: bool,
    pub(crate) attempt_id: Arc<AtomicUsize>,

    /// Per-worker capability declarations — keyed by endpoint.
    pub(crate) worker_capabilities: Arc<DashMap<SocketAddrV4, WorkerCapabilities>>,
    /// Number of tasks currently in-flight to each worker.
    pub(crate) inflight: Arc<DashMap<SocketAddrV4, Arc<AtomicI16>>>,
    /// Woken whenever an in-flight slot is released, so queued tasks retry placement.
    pub(crate) capacity_freed: Arc<tokio::sync::Notify>,
    /// Consecutive TCP-level failure count per worker — reset on success, triggers removal at MAX_WORKER_FAILURES.
    pub(crate) worker_failures: Arc<DashMap<SocketAddrV4, u32>>,
    /// How long a dial waits for local ports or descriptors to free up before it gives up
    /// with `LocalResourceExhausted`.
    pub(crate) local_backoff: Backoff,
    /// Idle connections to each worker's task port, reused by later tasks.
    pub(crate) connections: Arc<connection_pool::ConnectionPool>,
    /// Broadcast ids already shipped to each worker. The driver sends a broadcast's
    /// bytes only on the first task that reaches a given endpoint; later tasks carry
    /// just the ids and the worker reads from its process-global cache. Cleared when a
    /// worker is removed or re-registers, so a restarted (cache-empty) worker is re-sent.
    pub(crate) broadcast_sent: Arc<DashMap<SocketAddrV4, HashSet<usize>>>,
    /// Per-task timeout. `None` means no timeout (useful in tests / local mode).
    pub(crate) task_timeout: Option<Duration>,

    /// Per-job cancellation tokens — cancelled when `cancel_job()` is called.
    pub(crate) job_cancel_tokens: Arc<DashMap<usize, tokio_util::sync::CancellationToken>>,

    /// Fingerprint of the driver's compiled task registry.
    pub(crate) driver_fingerprint: u64,

    /// The driver's own platform and build, compared with each worker's at registration.
    pub(crate) driver_platform: PlatformInfo,

    /// Registered worker endpoints, round-robined for task dispatch.
    pub(crate) server_uris: Arc<Mutex<VecDeque<SocketAddrV4>>>,

    /// Per-RDD cached partition holders, keyed by full worker endpoint.
    pub(crate) cache_endpoints: Arc<DashMap<usize, Vec<Vec<SocketAddrV4>>>>,

    /// Holder of each partition of a persisted SQL result table, keyed by table id.
    pub(crate) table_holders: Arc<DashMap<usize, Vec<Option<TableHolder>>>>,

    /// State shard → holding worker, built from `TaskResultEnvelope.held_state_ids`.
    /// Mirrors `cache_endpoints` for `MergeState` tasks: the driver routes each shard
    /// to its registered worker (the one that holds the shard's in-memory state), falling
    /// back to the modulo-based `pin_state_shard` for the first batch / cold shards.
    pub(crate) state_locs: Arc<DashMap<u64, SocketAddrV4>>,

    pub(crate) scheduler_lock: Arc<Mutex<bool>>,

    /// Merges worker-reported accumulator deltas into the driver store; `None`
    /// until the compute context installs it.
    pub(crate) accumulator_sink: Arc<std::sync::OnceLock<AccumulatorSink>>,

    /// Mutual-TLS identity used to dial workers and to serve the registration endpoint.
    /// `None` falls back to the process-wide identity (`atomic_data::env::get_tls`); with
    /// neither, the scheduler speaks plaintext.
    pub(crate) tls: Option<Arc<TlsContext>>,
    /// Progress observer for SQL jobs, see [`SqlJobObserver`].
    pub(crate) sql_observer: Arc<std::sync::OnceLock<SqlJobObserver>>,
    /// Recipes and counters for rerunning lost map outputs inside the scheduler.
    pub(crate) recovery: map_recovery::MapRecovery,
}

impl DistributedScheduler {
    pub fn new(max_failures: usize) -> Self {
        Self {
            state: SchedulerState::new(),
            max_failures,
            max_task_failures: DEFAULT_MAX_TASK_FAILURES,
            job_timeout: None,
            resubmit_timeout: Duration::from_millis(2000),
            allow_unversioned_workers: false,
            attempt_id: Arc::new(AtomicUsize::new(0)),
            worker_capabilities: Arc::new(DashMap::new()),
            inflight: Arc::new(DashMap::new()),
            capacity_freed: Arc::new(tokio::sync::Notify::new()),
            worker_failures: Arc::new(DashMap::new()),
            local_backoff: Backoff::default(),
            connections: Arc::new(connection_pool::ConnectionPool::default()),
            broadcast_sent: Arc::new(DashMap::new()),
            task_timeout: Some(Duration::from_secs(300)),
            server_uris: Arc::new(Mutex::new(VecDeque::new())),
            cache_endpoints: Arc::new(DashMap::new()),
            table_holders: Arc::new(DashMap::new()),
            state_locs: Arc::new(DashMap::new()),
            scheduler_lock: Arc::new(Mutex::new(false)),
            job_cancel_tokens: Arc::new(DashMap::new()),
            driver_fingerprint: 0,
            driver_platform: PlatformInfo::current(),
            accumulator_sink: Arc::new(std::sync::OnceLock::new()),
            tls: None,
            sql_observer: Arc::new(std::sync::OnceLock::new()),
            recovery: map_recovery::MapRecovery::default(),
        }
    }

    /// Failures one `(stage, partition)` may accumulate before the job fails.
    pub fn with_max_task_failures(mut self, max: usize) -> Self {
        self.max_task_failures = max.max(1);
        self
    }

    /// Wall-clock budget for one job. `None` removes the deadline.
    pub fn with_job_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.job_timeout = timeout;
        self
    }

    /// Debounce before a batch of failed stages is resubmitted.
    pub fn with_resubmit_timeout(mut self, timeout: Duration) -> Self {
        self.resubmit_timeout = timeout;
        self
    }

    /// Accept workers that report registry fingerprint 0. Off by default: a worker
    /// that cannot prove which task registry it runs is refused.
    pub fn with_allow_unversioned_workers(mut self, allow: bool) -> Self {
        self.allow_unversioned_workers = allow;
        self
    }

    /// Replace the schedule a dial follows when this process is out of ports or descriptors.
    pub fn with_local_backoff(mut self, backoff: Backoff) -> Self {
        self.local_backoff = backoff;
        self
    }

    /// Dial workers over mutual TLS with `tls` instead of the process-wide identity.
    pub fn with_tls(mut self, tls: Arc<TlsContext>) -> Self {
        self.tls = Some(tls);
        self
    }

    /// The identity this scheduler dials with: its own, else the process-wide one.
    pub fn tls_context(&self) -> Option<Arc<TlsContext>> {
        self.tls.clone().or_else(atomic_data::env::get_tls)
    }

    /// Run ids of the jobs currently executing on this scheduler.
    pub fn active_jobs(&self) -> Vec<usize> {
        self.job_cancel_tokens.iter().map(|e| *e.key()).collect()
    }

    /// Install the driver-side accumulator-delta merge. First call wins.
    pub fn set_accumulator_sink(&self, sink: AccumulatorSink) {
        let _ = self.accumulator_sink.set(sink);
    }

    /// Forward non-empty accumulator deltas to the installed sink, if any.
    pub(crate) fn merge_accumulator(&self, deltas: &[(usize, Vec<u8>)]) {
        if !deltas.is_empty()
            && let Some(sink) = self.accumulator_sink.get()
        {
            sink(deltas);
        }
    }

    /// Cancel a running job by its `run_id`.
    pub fn cancel_job(&self, run_id: usize) -> Result<(), SchedulerError> {
        if let Some(token) = self.job_cancel_tokens.get(&run_id) {
            token.cancel();
            Ok(())
        } else {
            Err(SchedulerError::TaskFailed(format!(
                "job {run_id} not found or already completed"
            )))
        }
    }

    /// Set the driver's registry fingerprint for worker mismatch detection at registration.
    pub fn with_driver_fingerprint(mut self, fp: u64) -> Self {
        self.driver_fingerprint = fp;
        self
    }

    /// Compare workers against `platform` instead of the platform this build runs on. Used by
    /// tests to stand in for a driver on another target.
    pub fn with_driver_platform(mut self, platform: PlatformInfo) -> Self {
        self.driver_platform = platform;
        self
    }

    /// Build a job-scoped view whose task placement is restricted to `endpoints`.
    ///
    /// Every other piece of state — worker capabilities, in-flight counts, caches,
    /// trackers, heartbeat — is shared with `self` via `Arc`; only the round-robin
    /// placement queue (`server_uris`) is private to the returned view. This pins a
    /// job to a dedicated set of workers without changing any placement code, which
    /// all reads `self.server_uris`. The endpoints must already be registered in
    /// `worker_capabilities` (capacity-aware placement consults it).
    pub fn scoped_to(&self, endpoints: Vec<SocketAddrV4>) -> Self {
        let mut view = self.clone();
        view.server_uris = Arc::new(Mutex::new(allocator::placement_queue(endpoints)));
        view
    }

    /// Total number of tasks currently dispatched to workers and not yet completed.
    pub fn total_inflight(&self) -> i64 {
        self.inflight
            .iter()
            .map(|e| e.value().load(Ordering::SeqCst) as i64)
            .sum()
    }

    /// Block (with a bounded timeout) until no tasks are in-flight, polling every
    /// `poll_interval`. Returns `true` if drained, `false` if the timeout elapsed.
    pub fn drain(&self, timeout: Duration, poll_interval: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while self.total_inflight() > 0 {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(poll_interval);
        }
        true
    }

    /// Push a completion event into the DAG event queue for `run_id`.
    fn enqueue_completion_event(&self, run_id: usize, event: CompletionEvent) {
        if let Some(mut queue) = self.state.event_queues.get_mut(&run_id) {
            queue.push_back(event);
        } else {
            log::debug!(
                "dropping completion event for run_id={run_id} (event queue already removed)"
            );
        }
    }

    /// Convert one submitted [`TaskOption`] into a [`TaskEnvelope`] the distributed workers can run.
    ///
    /// Today only `ShuffleMapTask` has a complete op payload here. `ResultTask` still carries a
    /// driver closure and is rejected in distributed mode.
    fn build_shuffle_task_envelope(&self, task: &ShuffleMapTask) -> LibResult<TaskEnvelope> {
        let shuffle_dep = task.dep.get_shuffle_dep().ok_or_else(|| {
            SchedulerError::TaskFailed(
                "shuffle-map task missing shuffle dependency in task.dep".to_string(),
            )
        })?;
        let input = shuffle_dep.resolve_input().map_err(|e| {
            SchedulerError::TaskFailed(format!("shuffle map partition encode: {e}"))
        })?;
        let data = input
            .partitions
            .get(task.meta.partition)
            .cloned()
            .ok_or_else(|| {
                SchedulerError::TaskFailed(format!(
                    "shuffle map partition {} out of bounds ({} partitions)",
                    task.meta.partition,
                    input.partitions.len()
                ))
            })?;

        let payload = atomic_data::distributed::ShuffleMapPayload {
            type_id: shuffle_dep.type_id.to_string(),
            partitioner_spec: shuffle_dep.partitioner_spec(),
        }
        .encode_wire()
        .map_err(|e| SchedulerError::TaskFailed(format!("shuffle-map payload encode: {e}")))?;

        let mut steps: Vec<Step> = input.steps;
        steps.push(Step {
            task_name: format!("shuffle-map-{}", shuffle_dep.get_shuffle_id()),
            kind: StepKind::Engine(EngineAction::ShuffleMap {
                shuffle_id: shuffle_dep.get_shuffle_id(),
                num_output_partitions: shuffle_dep.get_num_output_partitions(),
            }),
            runtime: TaskRuntime::Native,
            payload,
        });

        let attempt_id = self.attempt_id.fetch_add(1, Ordering::SeqCst);
        let trace = format!(
            "native-submit-shuffle-{}-{}",
            shuffle_dep.get_shuffle_id(),
            task.meta.partition
        );
        Ok(TaskEnvelope::new(
            task.meta.run_id,
            task.meta.stage_id,
            task.meta.task_id,
            attempt_id,
            task.meta.partition,
            trace,
            steps,
            data,
        ))
    }

    /// Distributed counterpart to `execute_distributed_shuffle_task` for a `PipelineTask`
    /// (a `Vec<Step>` `Stage`'s unit of work). Ships the same `TaskEnvelope`
    /// `PipelineTask::to_envelope` builds for local dispatch — the only difference between
    /// `LocalScheduler` and `DistributedScheduler` running this task is thread vs. worker.
    async fn execute_distributed_pipeline_task(
        &self,
        task_option: TaskOption,
        task: atomic_data::task::PipelineTask,
        target_executor: SocketAddrV4,
    ) -> CompletionEvent {
        let attempt_id = self.attempt_id.fetch_add(1, Ordering::SeqCst);
        let envelope = match self.bind_reduce_locations(task.to_envelope(attempt_id)) {
            Ok(envelope) => envelope,
            Err(e) => return Self::failed_event(task_option, e.to_string()),
        };
        let primary = self
            .submit_native_task(&envelope, Some(target_executor))
            .await;

        // A cache-serve primary can miss (holder gone / evicted) — either a `CacheMiss`
        // status or a connection error to the pinned holder. Recompute the partition on any
        // worker via a recompute fallback. A non-cache-serve
        // failure is a real task failure. `plan_cache_dispatch` is all-or-nothing, so a job
        // whose holder died still serves its live partitions from cache and only recomputes
        // the dead one through this fallback.
        let recompute_fallback = task.cache_serve.is_some()
            && match &primary {
                Ok((r, _)) => r.status == atomic_data::distributed::ResultStatus::CacheMiss,
                Err(_) => true,
            };

        let outcome = if recompute_fallback {
            let fb_attempt = self.attempt_id.fetch_add(1, Ordering::SeqCst);
            match self.bind_reduce_locations(task.recompute_envelope(fb_attempt)) {
                Ok(envelope) => self.submit_native_task(&envelope, None).await,
                Err(e) => return Self::failed_event(task_option, e.to_string()),
            }
        } else {
            primary
        };

        match outcome {
            Ok((result, worker_addr)) => match result.status {
                atomic_data::distributed::ResultStatus::Success => {
                    self.merge_accumulator(&result.accumulator_deltas);
                    // Record which worker now holds each partition this task cached, so a
                    // later job over the same RDD routes back to it (`plan_cache_dispatch`).
                    self.register_cache_locs(&result.cached_partitions, worker_addr);
                    // Same for stateful-streaming shards: pin each `MergeState` shard back to
                    // the worker that now holds it, so the next micro-batch routes there
                    // (`pin_state_shard`).
                    if !result.held_state_ids.is_empty() {
                        self.register_state_locs(&result.held_state_ids, worker_addr);
                    }
                    // Same registration `PipelineTask::run` does for the local path — see
                    // its doc comment. Here the worker's `shuffle_server_uri` arrives
                    // directly on the RPC response instead of a `PipelineExecutor` return.
                    if let Some(uri) = &result.shuffle_server_uri
                        && let Some((shuffle_id, num_output_partitions)) = task.shuffle_dep()
                    {
                        let state = self.state();
                        state.register_shuffle(shuffle_id, num_output_partitions);
                        state.register_map_output(shuffle_id, task.meta.partition, uri.clone());
                    }
                    CompletionEvent {
                        task: task_option,
                        reason: TaskEndReason::Success,
                        result: Some(Box::new(result.data) as Box<dyn Data>),
                    }
                }
                atomic_data::distributed::ResultStatus::FetchFailed => {
                    self.fetch_failed_event(task_option, task.meta.partition, result.error)
                }
                _ => Self::failed_event(
                    task_option,
                    result
                        .error
                        .unwrap_or_else(|| "distributed pipeline task failed".to_string()),
                ),
            },
            Err(e) => CompletionEvent {
                task: task_option,
                reason: TaskEndReason::OtherFailure(e.to_string()),
                result: Some(Box::new(()) as Box<dyn Data>),
            },
        }
    }

    /// The event for a task that could not read a map output: the loop reruns that map task
    /// and then this one. A failure that names no map output is an ordinary task failure.
    fn fetch_failed_event(
        &self,
        task: TaskOption,
        reduce_id: usize,
        error: Option<String>,
    ) -> CompletionEvent {
        let error = error.unwrap_or_default();
        match atomic_data::distributed::FetchFailedInfo::find_in(&error) {
            Some(info) => {
                self.recovery.note_lost_server(&info.server_uri);
                CompletionEvent {
                    task,
                    reason: TaskEndReason::FetchFailed(crate::dag::FetchFailedVals {
                        server_uri: info.server_uri,
                        shuffle_id: info.shuffle_id,
                        map_id: info.map_id,
                        reduce_id,
                    }),
                    result: Some(Box::new(()) as Box<dyn Data>),
                }
            }
            None => {
                Self::failed_event(task, format!("fetch failure without a map output: {error}"))
            }
        }
    }

    fn failed_event(task: TaskOption, reason: String) -> CompletionEvent {
        CompletionEvent {
            task,
            reason: TaskEndReason::OtherFailure(reason),
            result: Some(Box::new(()) as Box<dyn Data>),
        }
    }

    /// Fill in the map output locations of every `ShuffleReduce` step from the tracker.
    ///
    /// Done per dispatch, after the upstream stage has finished and after any rerun of a lost
    /// map task, so a reduce task never carries locations from when its plan was built. The
    /// locations a lost output left behind stay `None`: the worker reports them as a fetch
    /// failure for that exact map id.
    pub(crate) fn bind_reduce_locations(
        &self,
        mut envelope: TaskEnvelope,
    ) -> LibResult<TaskEnvelope> {
        use atomic_data::distributed::{ShuffleReducePayload, WireEncode};
        let slots = |shuffle_id: usize| {
            self.state.map_output_slots(shuffle_id).ok_or_else(|| {
                SchedulerError::TaskFailed(format!(
                    "shuffle {shuffle_id} has no registered map outputs"
                ))
            })
        };
        for step in &mut envelope.steps {
            let StepKind::Engine(EngineAction::ShuffleReduce { shuffle_id, .. }) = &step.kind
            else {
                continue;
            };
            let mut payload: ShuffleReducePayload = decode_payload(&step.payload)
                .map_err(|e| SchedulerError::TaskFailed(format!("shuffle-reduce payload: {e}")))?;
            payload.locations = slots(*shuffle_id)?;
            for other in &mut payload.others {
                other.locations = slots(other.shuffle_id)?;
            }
            step.payload = payload.encode_wire().map_err(|e| {
                SchedulerError::TaskFailed(format!("shuffle-reduce payload encode: {e}"))
            })?;
        }
        Ok(envelope)
    }

    /// `task` with the current map output locations bound into its reduce steps, borrowed
    /// as it is when it reads no shuffle.
    pub(crate) fn bound_task<'a>(
        &self,
        task: &'a TaskEnvelope,
    ) -> LibResult<std::borrow::Cow<'a, TaskEnvelope>> {
        let reads_shuffle = task.steps.iter().any(|step| {
            matches!(
                step.kind,
                StepKind::Engine(EngineAction::ShuffleReduce { .. })
            )
        });
        if reads_shuffle {
            Ok(std::borrow::Cow::Owned(
                self.bind_reduce_locations(task.clone())?,
            ))
        } else {
            Ok(std::borrow::Cow::Borrowed(task))
        }
    }

    async fn execute_distributed_shuffle_task(
        &self,
        task_option: TaskOption,
        task: ShuffleMapTask,
        target_executor: SocketAddrV4,
    ) -> CompletionEvent {
        let envelope = match self
            .build_shuffle_task_envelope(&task)
            .and_then(|envelope| self.bind_reduce_locations(envelope))
        {
            Ok(env) => env,
            Err(e) => {
                return CompletionEvent {
                    task: task_option,
                    reason: TaskEndReason::OtherFailure(e.to_string()),
                    result: Some(Box::new(()) as Box<dyn Data>),
                };
            }
        };

        match self
            .submit_native_task(&envelope, Some(target_executor))
            .await
        {
            Ok((result, _worker_addr)) => match result.status {
                atomic_data::distributed::ResultStatus::Success => {
                    self.merge_accumulator(&result.accumulator_deltas);
                    self.recovery.count_stage_task(
                        task.dep.get_shuffle_dep().map(|dep| dep.get_shuffle_id()),
                    );
                    match result.shuffle_server_uri {
                        Some(uri) => CompletionEvent {
                            task: task_option,
                            reason: TaskEndReason::Success,
                            result: Some(Box::new(uri) as Box<dyn Data>),
                        },
                        None => CompletionEvent {
                            task: task_option,
                            reason: TaskEndReason::OtherFailure(
                                "shuffle task succeeded but worker returned no shuffle_server_uri"
                                    .to_string(),
                            ),
                            result: Some(Box::new(()) as Box<dyn Data>),
                        },
                    }
                }
                atomic_data::distributed::ResultStatus::FetchFailed => {
                    self.fetch_failed_event(task_option, task.meta.partition, result.error)
                }
                atomic_data::distributed::ResultStatus::RetryableFailure
                | atomic_data::distributed::ResultStatus::FatalFailure
                | atomic_data::distributed::ResultStatus::CacheMiss => CompletionEvent {
                    task: task_option,
                    reason: TaskEndReason::OtherFailure(
                        result
                            .error
                            .unwrap_or_else(|| "distributed shuffle task failed".to_string()),
                    ),
                    result: Some(Box::new(()) as Box<dyn Data>),
                },
            },
            Err(e) => CompletionEvent {
                task: task_option,
                reason: TaskEndReason::OtherFailure(e.to_string()),
                result: Some(Box::new(()) as Box<dyn Data>),
            },
        }
    }

    async fn execute_submitted_task(
        &self,
        task: TaskOption,
        target_executor: SocketAddrV4,
    ) -> CompletionEvent {
        match task.clone() {
            TaskOption::ShuffleMapTask(shuffle_task) => {
                self.execute_distributed_shuffle_task(task, shuffle_task, target_executor)
                    .await
            }
            TaskOption::PipelineTask(pipeline_task) => {
                self.execute_distributed_pipeline_task(task, pipeline_task, target_executor)
                    .await
            }
            TaskOption::ResultTask(_) => CompletionEvent {
                task,
                reason: TaskEndReason::OtherFailure(
                    "distributed ResultTask is unsupported: closure-backed task IR cannot be shipped; use task_fn!/map_task-style op pipelines".to_string(),
                ),
                result: Some(Box::new(()) as Box<dyn Data>),
            },
        }
    }

    /// Entry point for a `Vec<Step>` pipeline job (`Context::dispatch_pipeline`) — the
    /// distributed counterpart to `LocalScheduler::run_pipeline_job`. Drives the same
    /// `NativeScheduler::event_process_loop`; `submit_task`'s worker-RPC dispatch (not this
    /// function) is the only thing that differs from the local path.
    pub async fn run_pipeline_job<T: Data>(
        self: Arc<Self>,
        final_rdd: Arc<dyn Rdd<Item = T>>,
        pipeline_data: crate::job::PipelineJobData,
        partitions: Vec<usize>,
    ) -> LibResult<Vec<Vec<u8>>> {
        // Never invoked — see the identical note on `LocalScheduler::run_pipeline_job`.
        let func = Arc::new(
            |(_ctx, _iter): (
                atomic_data::task_context::TaskContext,
                Box<dyn Iterator<Item = T>>,
            )|
             -> Vec<u8> { Vec::new() },
        );
        let jt = JobTracker::from_scheduler_pipeline(
            &*self,
            func,
            final_rdd,
            partitions,
            crate::listener::NoOpListener,
            pipeline_data,
        )
        .await?;
        self.event_process_loop(false, jt).await
    }
}

#[async_trait::async_trait]
impl NativeScheduler for DistributedScheduler {
    fn max_task_failures(&self) -> usize {
        self.max_task_failures
    }

    fn job_timeout(&self) -> Option<Duration> {
        self.job_timeout
    }

    fn resubmit_timeout(&self) -> u128 {
        self.resubmit_timeout.as_millis()
    }

    fn job_cancelled(&self, run_id: usize) -> bool {
        self.job_cancel_tokens
            .get(&run_id)
            .is_some_and(|token| token.is_cancelled())
    }

    fn job_started(&self, run_id: usize) {
        self.job_cancel_tokens
            .insert(run_id, tokio_util::sync::CancellationToken::new());
    }

    /// Stops every task of the job still queued or in flight: their futures are dropped,
    /// which closes the worker connections and releases the in-flight slots. A task a
    /// worker has already started keeps running there; its result is discarded.
    fn job_finished(&self, run_id: usize) {
        if let Some((_, token)) = self.job_cancel_tokens.remove(&run_id) {
            token.cancel();
        }
        self.state.event_queues.remove(&run_id);
    }

    /// Runs the task as a future on the shared dispatch runtime: queued tasks cost a
    /// future, not a thread, and the job's token cancels them together.
    fn submit_task<T: Data, U: Data, F>(&self, task: TaskOption, target_executor: SocketAddrV4)
    where
        F: PartitionFn<T, U>,
    {
        let run_id = task.get_run_id();
        let scheduler = self.clone();
        let token = self.job_cancel_tokens.get(&run_id).map(|t| t.clone());
        crate::dispatch_rt::spawn(async move {
            let work = scheduler.execute_submitted_task(task, target_executor);
            let event = match token {
                Some(token) => tokio::select! {
                    () = token.cancelled() => None,
                    event = work => Some(event),
                },
                None => Some(work.await),
            };
            if let Some(event) = event {
                scheduler.enqueue_completion_event(run_id, event);
            }
        });
    }

    fn next_executor_server(&self, task: &TaskOption) -> SocketAddrV4 {
        let mut servers = self.server_uris.lock();
        if servers.is_empty() {
            log::warn!("next_executor_server called with an empty worker pool");
            return SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        }

        let round_robin = |s: &mut VecDeque<SocketAddrV4>| {
            let addr = s.pop_back().expect("server list checked non-empty above");
            s.push_front(addr);
            addr
        };

        if !task.is_pinned() {
            return round_robin(&mut servers);
        }

        let preferred = match task.preferred_locations().first().copied() {
            Some(ip) => ip,
            None => return round_robin(&mut servers),
        };

        if let Some((pos, _)) = servers
            .iter()
            .enumerate()
            .find(|(_, endpoint)| *endpoint.ip() == preferred)
        {
            let target_host = servers
                .remove(pos)
                .expect("invariant: pos was just produced by find() above");
            servers.push_front(target_host);
            target_host
        } else {
            log::warn!("pinned preferred worker {preferred} not live; falling back to round-robin");
            round_robin(&mut servers)
        }
    }

    async fn update_cache_locs(&self) -> LibResult<()> {
        // Cache locations are populated incrementally as workers report cached
        // partitions (`register_cache_locs`); do not wipe them between jobs.
        Ok(())
    }

    fn supports_closure_tasks(&self) -> bool {
        false
    }

    /// Route a pipeline partition to a worker. Cache locality wins: when this partition's
    /// terminal `Cache` op is available on a live worker (`plan_cache_dispatch`), pin there and
    /// serve from cache. Otherwise, for a `MergeState` partition, pin to the worker holding its
    /// state shard (`state_locs` report-back affinity, modulo fallback via `pin_state_shard`) —
    /// no cache-serve rewrite, since the worker reads its own `WORKER_STATE_STORE` and the task
    /// recomputes normally, just pinned. Everything else recomputes anywhere.
    fn pipeline_partition_plan(
        &self,
        steps: &[Step],
        source: &[u8],
        partition: usize,
        num_partitions: usize,
    ) -> (Option<SocketAddrV4>, Option<(usize, Vec<Step>)>) {
        match self.plan_cache_dispatch(steps, num_partitions) {
            crate::distributed::CacheDispatch::Serve {
                rdd_id,
                post_ops,
                locs,
            } => return (locs.get(partition).copied(), Some((rdd_id, post_ops))),
            crate::distributed::CacheDispatch::Recompute => {}
        }
        let is_merge_state = steps
            .iter()
            .any(|s| matches!(s.kind, StepKind::Engine(EngineAction::MergeState { .. })));
        if is_merge_state {
            let state_id = decode_payload::<StateMergePayload>(source)
                .ok()
                .map(|pl| pl.state_id);
            return (self.pin_state_shard(partition, state_id), None);
        }
        (None, None)
    }
}

#[async_trait::async_trait]
impl StagePlanner for DistributedScheduler {
    async fn get_shuffle_map_stage(&self, shuf: Arc<ShuffleDependency>) -> LibResult<Stage> {
        let stage_id = self
            .state
            .shuffle_to_map_stage
            .get(&shuf.get_shuffle_id())
            .map(|stage| stage.id);
        match stage_id {
            // The copy in `stage_cache` is the one that sees output changes; the one in
            // `shuffle_to_map_stage` only indexes it.
            Some(id) => Ok(self.state.fetch_from_stage_cache(id)),
            None => {
                let stage = self
                    .new_stage(shuf.get_rdd_base(), Some(shuf.clone()))
                    .await?;
                let shuffle_id = shuf.get_shuffle_id();
                // A staged pipeline's own shuffle-map dispatch (`run_pending_shuffle_stages`)
                // runs outside the Stage/StagePlanner machinery entirely, so the map phase may
                // already be complete by the time a later job first discovers this dependency
                // (e.g. a terminal `_task` action after `reduce_by_key_task`). Pre-populate
                // `output_locs` from the tracker and mark the stage available so it's never
                // resubmitted — for a staged shuffle, `ShuffleMapTask::run` would recompute over
                // the 1-partition placeholder RDD instead of the real staged data (see
                // `ShuffleDependency::num_map_partitions`'s doc), corrupting the already-correct
                // output. Mirrors `LocalScheduler::get_shuffle_map_stage`'s identical handling.
                if self.state.is_shuffle_complete(shuffle_id) {
                    let uris = self.state.get_shuffle_server_uris(shuffle_id);
                    for (partition, uri) in uris.into_iter().enumerate().take(stage.num_partitions)
                    {
                        self.state.add_stage_output_loc(stage.id, partition, uri);
                    }
                }
                // Re-fetch from stage_cache so output_locs mutations are reflected.
                let updated = self.state.stage_cache.get(&stage.id).unwrap().clone();
                self.state
                    .shuffle_to_map_stage
                    .insert(shuffle_id, updated.clone());
                Ok(updated)
            }
        }
    }

    fn state(&self) -> SchedulerState {
        self.state.clone()
    }
}
