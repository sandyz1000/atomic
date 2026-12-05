use atomic_data::{
    distributed::{
        EngineAction, FetchFailedInfo, ResultStatus, ShuffleMapPayload, Step, StepKind,
        TaskEnvelope, TaskRuntime, WireEncode,
    },
    rdd::RddBase,
};
use futures::future::try_join_all;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use crate::{
    error::{LibResult, SchedulerError},
    planner::StagePlanner,
};

use super::map_recovery::MAX_FETCH_RECOVERIES;

/// One shuffle stage dispatched by `run_pending_shuffle_stages`.
///
/// The compute context stores this for fetch-failure recovery (re-run one lost map partition).
#[derive(Clone)]
pub struct ActiveShuffleStage {
    pub shuffle_id: usize,
    pub dep: Arc<atomic_data::dependency::ShuffleDependency>,
    pub steps: Vec<Step>,
}

use super::DistributedScheduler;

impl DistributedScheduler {
    /// Build the exact op pipeline for one distributed shuffle-map stage: the steps that run
    /// before the shuffle write, followed by the `ShuffleMap` engine step.
    fn shuffle_map_ops(
        dep: &atomic_data::dependency::ShuffleDependency,
        mut steps: Vec<Step>,
    ) -> LibResult<Vec<Step>> {
        let payload = ShuffleMapPayload {
            type_id: dep.type_id.to_string(),
            partitioner_spec: dep.partitioner_spec(),
        }
        .encode_wire()
        .map_err(|e| SchedulerError::TaskFailed(format!("shuffle-map payload encode: {e}")))?;

        steps.push(Step {
            task_name: format!("shuffle-map-{}", dep.get_shuffle_id()),
            kind: StepKind::Engine(EngineAction::ShuffleMap {
                shuffle_id: dep.get_shuffle_id(),
                num_output_partitions: dep.get_num_output_partitions(),
            }),
            runtime: TaskRuntime::Native,
            payload,
        });
        Ok(steps)
    }

    /// Traverse the RDD dependencies and run every pending shuffle-map stage on workers.
    ///
    /// Returns one descriptor per dispatched shuffle stage so callers can persist recovery
    /// metadata (`dep + steps`) alongside scheduler state.
    ///
    /// All stages share one `job_timeout` budget: past it the dispatch futures are dropped
    /// (closing their worker connections) and the call returns `JobTimeout`.
    pub async fn run_pending_shuffle_stages(
        &self,
        rdd: &Arc<dyn RddBase>,
        preceding_steps: Vec<Step>,
    ) -> LibResult<Vec<ActiveShuffleStage>> {
        let work = self.dispatch_pending_shuffle_stages(rdd, preceding_steps);
        let Some(timeout) = self.job_timeout else {
            return work.await;
        };
        tokio::select! {
            outcome = work => outcome,
            () = crate::dispatch_rt::sleep(timeout) => {
                Err(SchedulerError::JobTimeout { run_id: 0, timeout })
            }
        }
    }

    async fn dispatch_pending_shuffle_stages(
        &self,
        rdd: &Arc<dyn RddBase>,
        preceding_steps: Vec<Step>,
    ) -> LibResult<Vec<ActiveShuffleStage>> {
        let mut dispatched = Vec::new();
        // Reduce-side shuffles can sit one or more narrow hops upstream (e.g. after a
        // `.values()`/`.map_values()`), or beyond another shuffle boundary (chained
        // `by_dst.join` in graph `triplets`). `ancestor_shuffles` walks both, map-side first,
        // so each shuffle's parent map outputs are registered/dispatched before the stage
        // that reads them.
        let shuffle_deps = atomic_data::dependency::ancestor_shuffles(rdd);
        for shuffle_dep in shuffle_deps {
            // A deferred input resolves only now, when every stage it reads has finished.
            let input = shuffle_dep
                .resolve_input()
                .map_err(|e| SchedulerError::TaskFailed(format!("shuffle input encode: {e}")))?;
            let before = if input.steps.is_empty() {
                preceding_steps.clone()
            } else {
                input.steps
            };
            let steps = Self::shuffle_map_ops(&shuffle_dep, before)?;
            let shuffle_id = shuffle_dep.get_shuffle_id();
            self.run_shuffle_map_stage_shared(shuffle_id, steps.clone(), input.partitions)
                .await?;
            dispatched.push(ActiveShuffleStage {
                shuffle_id,
                dep: shuffle_dep,
                steps,
            });
        }
        Ok(dispatched)
    }

    /// Run the shuffle-map phase of a shuffle stage in distributed mode.
    ///
    /// Dispatches one `TaskEnvelope` per input partition; each worker stores its output
    /// buckets in its local `ShuffleCache` and serves them via its `ShuffleManager` HTTP
    /// server. The worker returns its server URI in `TaskResultEnvelope::shuffle_server_uri`.
    /// This method registers all URIs with the driver's `MapOutputTracker` so the reduce
    /// phase can locate and fetch the right buckets from each worker.
    ///
    /// **Fault recovery**: on stage-level failure, stale URIs are cleared from
    /// `MapOutputTracker` and the entire map stage is re-submitted.
    ///
    /// Each map partition has one failure budget of `max_task_failures`, drawn on by both
    /// task retries and stage resubmits, so the layers add up instead of multiplying. A
    /// partition that spends its budget fails the stage with `MaxTaskFailures`.
    pub async fn run_shuffle_map_stage(
        &self,
        shuffle_id: usize,
        steps: Vec<Step>,
        partitions: Vec<Vec<u8>>,
    ) -> LibResult<()> {
        self.run_shuffle_map_stage_shared(shuffle_id, steps, Arc::new(partitions))
            .await
    }

    /// [`run_shuffle_map_stage`](Self::run_shuffle_map_stage) over sources the caller already
    /// holds in an `Arc`, which the stage keeps as the recipe for rerunning a lost output.
    pub(crate) async fn run_shuffle_map_stage_shared(
        &self,
        shuffle_id: usize,
        steps: Vec<Step>,
        partitions: Arc<Vec<Vec<u8>>>,
    ) -> LibResult<()> {
        self.recovery.record(shuffle_id, &steps, &partitions);
        let max_retries = self.max_task_failures.saturating_sub(1);
        let budgets: Arc<Vec<AtomicUsize>> =
            Arc::new(partitions.iter().map(|_| AtomicUsize::new(0)).collect());
        let not_exhausted = |e: &SchedulerError| !matches!(e, SchedulerError::MaxTaskFailures(_));
        super::retry::retry_with_backoff(max_retries, 200, not_exhausted, || {
            let steps = steps.clone();
            let partitions = Arc::clone(&partitions);
            let budgets = Arc::clone(&budgets);
            async move {
                let result = self
                    .run_map_stage_inner(shuffle_id, steps, &partitions, &budgets)
                    .await;
                if let Err(ref e) = result {
                    // Clear stale map output URIs so the reduce phase doesn't try
                    // to fetch from the failed workers on the next attempt.
                    if let Some(tracker) = atomic_data::env::get_map_output_tracker() {
                        tracker.unregister_shuffle(shuffle_id);
                    }
                    self.recovery.count_stage_retry(shuffle_id);
                    log::warn!(
                        "shuffle-map stage for shuffle_id={shuffle_id} failed: {e}; \
                         cleared MapOutputTracker, retrying"
                    );
                }
                result
            }
        })
        .await
    }

    /// Dispatch one shuffle-map `TaskEnvelope`, retrying `RetryableFailure` results
    /// with backoff, and return the worker's shuffle-server URI on success.
    ///
    /// `budget` counts this partition's failures across every retry layer; the failure
    /// that reaches `max_task_failures` ends the task with `MaxTaskFailures`.
    ///
    /// A task that reads an earlier shuffle meets lost map outputs of it as fetch failures.
    /// Those are not task failures: the lost outputs are rerun
    /// ([`recover_lost_outputs`](Self::recover_lost_outputs)) and the task runs again with
    /// the fresh locations, at most `MAX_FETCH_RECOVERIES` times.
    pub(crate) async fn submit_shuffle_map_task(
        &self,
        shuffle_id: usize,
        task: &TaskEnvelope,
        budget: &AtomicUsize,
    ) -> LibResult<Option<String>> {
        let spend = |reason: String| {
            let used = budget.fetch_add(1, Ordering::SeqCst) + 1;
            (used < self.max_task_failures)
                .then_some(used)
                .ok_or(SchedulerError::MaxTaskFailures(reason))
        };
        let mut recoveries = 0;
        loop {
            self.recovery.count_execution(shuffle_id);
            let bound = self.bound_task(task)?;
            let (result, _worker) = match self.submit_native_task(&bound, None).await {
                Ok(outcome) => outcome,
                Err(e) => {
                    spend(e.to_string())?;
                    return Err(e);
                }
            };
            match result.status {
                ResultStatus::FetchFailed => {
                    let error = result.error.unwrap_or_default();
                    let Some(info) = FetchFailedInfo::find_in(&error) else {
                        return Err(SchedulerError::TaskFailed(format!(
                            "fetch failure without a map output: {error}"
                        )));
                    };
                    recoveries += 1;
                    if recoveries > MAX_FETCH_RECOVERIES {
                        return Err(SchedulerError::MaxTaskFailures(format!(
                            "map output {} of shuffle {} stayed unreachable ({})",
                            info.map_id, info.shuffle_id, info.server_uri
                        )));
                    }
                    log::warn!(
                        "shuffle {shuffle_id} map {}: lost output {} of shuffle {} on {}; \
                         rerunning it",
                        task.partition_id,
                        info.map_id,
                        info.shuffle_id,
                        info.server_uri
                    );
                    self.recover_lost_outputs(info).await?;
                }
                ResultStatus::FatalFailure | ResultStatus::CacheMiss => {
                    return Err(SchedulerError::TaskFailed(
                        result
                            .error
                            .unwrap_or_else(|| "shuffle map fatal failure".to_string()),
                    ));
                }
                ResultStatus::RetryableFailure => {
                    let reason = result
                        .error
                        .unwrap_or_else(|| "shuffle map retryable failure".to_string());
                    let used = spend(reason)?;
                    let delay = Duration::from_millis(200 * (1u64 << used).min(16));
                    crate::dispatch_rt::sleep(delay).await;
                }
                ResultStatus::Success => {
                    self.merge_accumulator(&result.accumulator_deltas);
                    return Ok(result.shuffle_server_uri);
                }
            }
        }
    }

    /// Recompute one lost shuffle-map partition on a live worker and re-register
    /// its fresh URI in the `MapOutputTracker`.
    ///
    /// Called from the driver's fetch-failure recovery hook when the worker that
    /// held `map_id`'s output died between the map and reduce phases. `steps` and
    /// `partition` are the same pipeline and input bytes the original map task ran.
    pub async fn rerun_shuffle_map_partition(
        &self,
        shuffle_id: usize,
        map_id: usize,
        steps: Vec<Step>,
        partition: Vec<u8>,
    ) -> LibResult<()> {
        let m = self.state();
        let task = self.map_task_envelope(shuffle_id, map_id, steps, partition);

        let budget = AtomicUsize::new(0);
        let uri = self
            .submit_shuffle_map_task(shuffle_id, &task, &budget)
            .await?
            .ok_or_else(|| {
                SchedulerError::TaskFailed(format!(
                    "shuffle-map recovery for shuffle {shuffle_id} map {map_id} \
                 returned no shuffle URI"
                ))
            })?;
        if !m.register_map_output(shuffle_id, map_id, uri.clone()) {
            return Err(SchedulerError::TaskFailed(format!(
                "shuffle-map recovery for shuffle {shuffle_id} map {map_id}: \
                 MapOutputTracker rejected URI {uri}"
            )));
        }
        log::info!(
            "shuffle-map recovery: shuffle {shuffle_id} map {map_id} recomputed, \
             now served from {uri}"
        );
        Ok(())
    }

    async fn run_map_stage_inner(
        &self,
        shuffle_id: usize,
        steps: Vec<Step>,
        partitions: &[Vec<u8>],
        budgets: &[AtomicUsize],
    ) -> LibResult<()> {
        let num_partitions = partitions.len();
        let m = self.state();
        let stage_id = {
            let _lock = self.scheduler_lock.lock();
            m.register_shuffle(shuffle_id, num_partitions);
            m.get_next_stage_id()
        };

        let submits = partitions
            .iter()
            .cloned()
            .enumerate()
            .map(|(part_id, data)| {
                let task_id = m.get_next_task_id();
                let attempt_id = self.attempt_id.fetch_add(1, Ordering::SeqCst);
                let trace_id = format!("shuffle-map-{shuffle_id}-{part_id}");
                let task = TaskEnvelope::new(
                    0,
                    stage_id,
                    task_id,
                    attempt_id,
                    part_id,
                    trace_id,
                    steps.clone(),
                    data,
                );
                async move {
                    let uri = self
                        .submit_shuffle_map_task(shuffle_id, &task, &budgets[part_id])
                        .await?;
                    Ok::<_, SchedulerError>((part_id, uri))
                }
            });

        let responses = try_join_all(submits).await?;

        let mut locs: Vec<Option<String>> = vec![None; num_partitions];
        for (part_id, uri_opt) in responses {
            if let Some(uri) = uri_opt {
                locs[part_id] = Some(uri);
            } else {
                log::warn!(
                    "shuffle-map stage {stage_id}: partition {part_id} returned no shuffle URI"
                );
            }
        }
        m.register_map_outputs(shuffle_id, locs);
        Ok(())
    }
}
