use std::{net::SocketAddrV4, time::Duration};

use atomic_data::distributed::{TaskEnvelope, TaskResultEnvelope};

use crate::error::{LibResult, SchedulerError};

use super::{
    DistributedScheduler,
    locality::{CacheEndpointResolver, LocalityResolver, StateShardResolver},
};

/// A failed result whose error marks a lost broadcast cache on the worker — the driver
/// clears its sent record for that worker and retries so the bytes are re-sent.
fn is_broadcast_cache_miss(result: &TaskResultEnvelope) -> bool {
    use atomic_data::distributed::ResultStatus::{FatalFailure, RetryableFailure};
    matches!(result.status, RetryableFailure | FatalFailure)
        && result
            .error
            .as_deref()
            .is_some_and(|m| m.contains(atomic_data::broadcast::BROADCAST_CACHE_MISS))
}

impl DistributedScheduler {
    /// Live endpoint for a cache-serve task, or a modulo-selected fallback if the
    /// holder is gone. Errors only when the live server list is empty.
    fn pick_preferred_worker(
        &self,
        endpoint: SocketAddrV4,
        shard: usize,
    ) -> LibResult<SocketAddrV4> {
        CacheEndpointResolver {
            endpoint,
            servers: &self.server_uris,
        }
        .resolve(shard)
        .ok_or_else(|| {
            SchedulerError::NoCompatibleWorker("no live workers for cache dispatch".to_string())
        })
    }

    /// Worker for stateful-streaming shard `state_id` / `shard` index.
    ///
    /// Report-back affinity: if `state_id` is registered in `state_locs` and that
    /// worker is still live, routes there; otherwise uses modulo placement so each
    /// shard has a stable assignment that survives worker-set changes.
    pub(crate) fn pin_state_shard(
        &self,
        shard: usize,
        state_id: Option<u64>,
    ) -> Option<SocketAddrV4> {
        StateShardResolver {
            state_id,
            state_locs: &self.state_locs,
            servers: &self.server_uris,
        }
        .resolve(shard)
    }

    /// Check that `target` supports every capability required by `task`'s steps.
    /// Returns the first unsupported capability as an error, or `Ok(())` if all pass.
    fn worker_accepts_task(
        &self,
        target: &SocketAddrV4,
        task: &TaskEnvelope,
    ) -> Result<(), SchedulerError> {
        for op in &task.steps {
            let cap = Self::required_capability(op);
            if !self.worker_has_capability(target, &cap) {
                log::warn!(
                    "worker {target} does not support capability '{cap}' — skipping to next worker"
                );
                return Err(SchedulerError::NoCompatibleWorker(format!(
                    "worker {target} does not support capability '{cap}'"
                )));
            }
        }
        Ok(())
    }

    /// The per-task timeout to apply when dispatching `task`.
    pub(crate) fn effective_timeout(&self, _task: &TaskEnvelope) -> Option<Duration> {
        self.task_timeout
    }

    /// Send `task` to `target` exactly once, waiting at most `timeout` for the result.
    async fn send_task_once(
        &self,
        task: &TaskEnvelope,
        target: SocketAddrV4,
        timeout: Option<Duration>,
    ) -> LibResult<TaskResultEnvelope> {
        // The round trip runs on the dispatch runtime, not the caller's: a driver that
        // blocks a current-thread runtime on this future would otherwise starve the
        // socket I/O it is waiting for. Dropping this future aborts the round trip.
        let scheduler = self.clone();
        let task = task.clone();
        let round_trip = crate::dispatch_rt::spawn_scoped(async move {
            match timeout {
                Some(timeout) => {
                    tokio::time::timeout(timeout, scheduler.submit_task_to_worker(&task, target))
                        .await
                        .unwrap_or_else(|_| {
                            Err(SchedulerError::Transport(format!(
                                "task timed out after {timeout:?}"
                            )))
                        })
                }
                None => scheduler.submit_task_to_worker(&task, target).await,
            }
        });
        round_trip
            .await
            .map_err(|e| SchedulerError::Transport(format!("dispatch task failed: {e}")))?
    }

    /// Increment the consecutive TCP-failure counter for `target`. Removes the worker
    /// from the active pool when the counter reaches `MAX_WORKER_FAILURES`.
    fn record_worker_failure(&self, target: SocketAddrV4) {
        let fails = {
            let mut entry = self.worker_failures.entry(target).or_insert(0);
            *entry += 1;
            *entry
        };
        if fails >= super::MAX_WORKER_FAILURES {
            log::warn!(
                "removing dead worker {target} from pool after {fails} consecutive failures"
            );
            self.worker_capabilities.remove(&target);
            self.server_uris.lock().retain(|&ep| ep != target);
            self.inflight.remove(&target);
            self.worker_failures.remove(&target);
            self.broadcast_sent.remove(&target);
            self.connections.clear(&target);
        }
    }

    /// Project `task` for `target`, dropping broadcast bytes the worker has already
    /// cached so they cross the wire only on the first task to reach it. Returns the
    /// projected envelope and the ids it newly carries, or `None` when the task has no
    /// broadcasts, in which case it is dispatched as-is with no envelope clone.
    fn project_broadcasts_for(
        &self,
        task: &TaskEnvelope,
        target: SocketAddrV4,
    ) -> Option<(TaskEnvelope, Vec<usize>)> {
        if task.broadcast_ids.is_empty() {
            return None;
        }
        let already = self
            .broadcast_sent
            .get(&target)
            .map(|s| s.clone())
            .unwrap_or_default();
        Some(task.project_broadcasts(&already))
    }

    /// Submit a single `TaskEnvelope` to a worker, retrying up to `max_failures` times.
    ///
    /// Features:
    /// - Tracks in-flight count per worker via `InflightGuard` (decrements on drop).
    /// - Per-task timeout via `task_timeout` (default 5 min).
    /// - Exponential backoff between retries: 100ms * min(2^attempt, 32).
    /// - Dead-worker removal after `MAX_WORKER_FAILURES` consecutive TCP errors.
    pub async fn submit_native_task(
        &self,
        task: &TaskEnvelope,
        preferred: Option<SocketAddrV4>,
    ) -> LibResult<(TaskResultEnvelope, SocketAddrV4)> {
        self.submit_native_task_timed(task, preferred, self.effective_timeout(task))
            .await
    }

    /// [`submit_native_task`](Self::submit_native_task) waiting at most `timeout` per attempt.
    pub(crate) async fn submit_native_task_timed(
        &self,
        task: &TaskEnvelope,
        preferred: Option<SocketAddrV4>,
        timeout: Option<Duration>,
    ) -> LibResult<(TaskResultEnvelope, SocketAddrV4)> {
        let mut last_err = None;
        'retry: for attempt in 0..=self.max_failures {
            // First attempt honours the locality hint; retries use capacity round-robin.
            // Either way the task queues here while every worker is at capacity, and the
            // slot it claims is released when `slot` drops, whatever the outcome.
            let hint = match (attempt, preferred) {
                (0, Some(endpoint)) => {
                    Some(self.pick_preferred_worker(endpoint, task.partition_id)?)
                }
                _ => None,
            };
            let (target, slot) = self.acquire_slot(hint).await?;

            if let Err(e) = self.worker_accepts_task(&target, task) {
                last_err = Some(e);
                continue 'retry;
            }

            let projected = self.project_broadcasts_for(task, target);
            let (dispatch_task, newly_sent): (&TaskEnvelope, &[usize]) = match &projected {
                Some((env, newly)) => (env, newly.as_slice()),
                None => (task, &[]),
            };

            match self.send_task_once(dispatch_task, target, timeout).await {
                Ok(result) => {
                    if is_broadcast_cache_miss(&result) {
                        self.broadcast_sent.remove(&target);
                        last_err = Some(SchedulerError::Transport(
                            "broadcast cache miss on worker; re-sending".to_string(),
                        ));
                        continue 'retry;
                    }
                    self.worker_failures.remove(&target);
                    if !newly_sent.is_empty() {
                        self.broadcast_sent
                            .entry(target)
                            .or_default()
                            .extend(newly_sent.iter().copied());
                    }
                    return Ok((result, target));
                }
                Err(e) => {
                    log::warn!(
                        "task {}/{} attempt {}/{} failed on {target}: {e}",
                        task.run_id,
                        task.task_id,
                        attempt + 1,
                        self.max_failures + 1,
                    );
                    // Running out of local ports or descriptors says nothing about the
                    // worker; charging it would pull a healthy worker out of the pool.
                    if !e.is_local_resource() {
                        self.record_worker_failure(target);
                    }
                    last_err = Some(e);
                }
            }

            // Exponential backoff: 100ms, 200ms, 400ms … 3.2s. The slot is free during it.
            drop(slot);
            if attempt < self.max_failures {
                crate::dispatch_rt::sleep(Duration::from_millis(100 * (1u64 << attempt).min(32)))
                    .await;
            }
        }
        Err(last_err.unwrap_or_else(|| {
            SchedulerError::NoCompatibleWorker(
                "no worker attempts were made (empty worker pool)".to_string(),
            )
        }))
    }
}
