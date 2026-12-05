//! Recovery of lost map outputs from inside the scheduler.
//!
//! A shuffle-map task that starts with a `ShuffleReduce` step reads the outputs of an earlier
//! shuffle. When a worker that held some of them has died, the task reports a fetch failure
//! naming a lost map output. The scheduler then reruns exactly the lost map tasks of the
//! earlier shuffle, each from the recipe recorded when that shuffle's stage was dispatched,
//! and retries the reader. A rerun task reads a still earlier shuffle, so the same step
//! repeats for a chain of any length: the cascade ends at the shuffle whose input the driver
//! encoded.
//!
//! Reruns of one output are serialised and deduplicated: when many readers fail on the same
//! dead worker, each lost output is recomputed once.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use atomic_data::distributed::{FetchFailedInfo, Step, TaskEnvelope};
use dashmap::DashMap;
use futures::future::try_join_all;
use parking_lot::Mutex;

use crate::error::{LibResult, SchedulerError};

use crate::planner::StagePlanner;

use super::DistributedScheduler;

/// Fetch failures one task may recover from before it gives up. A reader meets one failure
/// per level of the cascade, so this bounds the chain length it can recover through.
pub(crate) const MAX_FETCH_RECOVERIES: usize = 8;

/// What a map task of one shuffle ran: the steps and the source of each map task.
pub(crate) struct MapRecipe {
    pub(crate) steps: Vec<Step>,
    pub(crate) partitions: Arc<Vec<Vec<u8>>>,
}

#[derive(Default)]
struct StageCounters {
    map_tasks: AtomicUsize,
    executions: AtomicUsize,
    recoveries: AtomicUsize,
    stage_retries: AtomicUsize,
}

/// The map tasks one shuffle ran, as the scheduler counted them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapStageStats {
    pub shuffle_id: usize,
    /// Map tasks the stage consists of.
    pub map_tasks: usize,
    /// Dispatches of a map task of this shuffle, first runs and reruns together.
    pub executions: usize,
    /// Map outputs recomputed because a reader could not fetch them.
    pub recoveries: usize,
    /// Times the whole stage restarted after a failure.
    pub stage_retries: usize,
}

/// Serialises the reruns of one map output, keyed by `(shuffle id, map id)`.
type OutputLock = Arc<tokio::sync::Mutex<()>>;

/// Recipes, counters and locks of map-output recovery. Shared by every clone of the scheduler.
#[derive(Clone, Default)]
pub(crate) struct MapRecovery {
    recipes: Arc<DashMap<usize, Arc<MapRecipe>>>,
    counters: Arc<DashMap<usize, Arc<StageCounters>>>,
    locks: Arc<DashMap<(usize, usize), OutputLock>>,
    lost_servers: Arc<Mutex<BTreeSet<String>>>,
}

impl MapRecovery {
    fn counters(&self, shuffle_id: usize) -> Arc<StageCounters> {
        Arc::clone(&self.counters.entry(shuffle_id).or_default())
    }

    /// Remembers how to rerun any map task of `shuffle_id`.
    pub(crate) fn record(&self, shuffle_id: usize, steps: &[Step], partitions: &Arc<Vec<Vec<u8>>>) {
        self.recipes.insert(
            shuffle_id,
            Arc::new(MapRecipe {
                steps: steps.to_vec(),
                partitions: Arc::clone(partitions),
            }),
        );
        self.counters(shuffle_id)
            .map_tasks
            .store(partitions.len(), Ordering::Relaxed);
    }

    pub(crate) fn count_execution(&self, shuffle_id: usize) {
        self.counters(shuffle_id)
            .executions
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Notes a server a reader could not reach.
    pub(crate) fn note_lost_server(&self, server_uri: &str) {
        if !server_uri.is_empty() {
            self.lost_servers.lock().insert(server_uri.to_string());
        }
    }

    /// Notes a map task that a job's own stage machinery ran. When the shuffle's stage ran
    /// before, through [`run_shuffle_map_stage`](DistributedScheduler::run_shuffle_map_stage),
    /// this run recomputes an output that was lost.
    pub(crate) fn count_stage_task(&self, shuffle_id: Option<usize>) {
        let Some(shuffle_id) = shuffle_id else {
            return;
        };
        let counters = self.counters(shuffle_id);
        counters.executions.fetch_add(1, Ordering::Relaxed);
        if self.recipes.contains_key(&shuffle_id) {
            counters.recoveries.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn count_stage_retry(&self, shuffle_id: usize) {
        self.counters(shuffle_id)
            .stage_retries
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn stats(&self) -> Vec<MapStageStats> {
        let mut stats: Vec<MapStageStats> = self
            .counters
            .iter()
            .map(|entry| {
                let c = entry.value();
                MapStageStats {
                    shuffle_id: *entry.key(),
                    map_tasks: c.map_tasks.load(Ordering::Relaxed),
                    executions: c.executions.load(Ordering::Relaxed),
                    recoveries: c.recoveries.load(Ordering::Relaxed),
                    stage_retries: c.stage_retries.load(Ordering::Relaxed),
                }
            })
            .collect();
        stats.sort_by_key(|s| s.shuffle_id);
        stats
    }

    pub(crate) fn lost_servers(&self) -> Vec<String> {
        self.lost_servers.lock().iter().cloned().collect()
    }
}

type RecoveryFuture<'a> = Pin<Box<dyn Future<Output = LibResult<()>> + Send + 'a>>;

impl DistributedScheduler {
    /// Counters of the map stages this scheduler ran, by shuffle id.
    pub fn map_stage_stats(&self) -> Vec<MapStageStats> {
        self.recovery.stats()
    }

    /// Shuffle-server URIs a reader reported as unreachable, in order. A job that lost one
    /// worker names one.
    pub fn lost_map_servers(&self) -> Vec<String> {
        self.recovery.lost_servers()
    }

    /// Reruns the lost map outputs named by `info`: the reported one and every other output
    /// the same server held, since a server that cannot serve one has lost them all.
    pub(crate) fn recover_lost_outputs(&self, info: FetchFailedInfo) -> RecoveryFuture<'_> {
        Box::pin(async move {
            self.recovery.note_lost_server(&info.server_uri);
            let mut maps = self
                .state
                .map_ids_served_by(info.shuffle_id, &info.server_uri);
            if !maps.contains(&info.map_id) {
                maps.push(info.map_id);
            }
            try_join_all(
                maps.into_iter()
                    .map(|map_id| self.recover_output(info.shuffle_id, map_id, &info.server_uri)),
            )
            .await
            .map(|_| ())
        })
    }

    async fn recover_output(
        &self,
        shuffle_id: usize,
        map_id: usize,
        failed_uri: &str,
    ) -> LibResult<()> {
        let lock = Arc::clone(&self.recovery.locks.entry((shuffle_id, map_id)).or_default());
        let _serialised = lock.lock().await;

        let current = self
            .state
            .map_output_slots(shuffle_id)
            .and_then(|slots| slots.get(map_id).cloned().flatten());
        if current.as_deref().is_some_and(|uri| uri != failed_uri) {
            return Ok(());
        }
        self.state
            .unregister_map_output(shuffle_id, map_id, failed_uri.to_string());

        let recipe = self
            .recovery
            .recipes
            .get(&shuffle_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| {
                SchedulerError::TaskFailed(format!(
                    "no recipe to rerun map {map_id} of shuffle {shuffle_id}"
                ))
            })?;
        let partition = recipe.partitions.get(map_id).cloned().ok_or_else(|| {
            SchedulerError::TaskFailed(format!(
                "map {map_id} is out of bounds for shuffle {shuffle_id} ({} partitions)",
                recipe.partitions.len()
            ))
        })?;
        self.rerun_shuffle_map_partition(shuffle_id, map_id, recipe.steps.clone(), partition)
            .await?;
        self.recovery
            .counters(shuffle_id)
            .recoveries
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The envelope of one map task, with fresh stage, task and attempt ids.
    pub(crate) fn map_task_envelope(
        &self,
        shuffle_id: usize,
        map_id: usize,
        steps: Vec<Step>,
        partition: Vec<u8>,
    ) -> TaskEnvelope {
        let m = self.state();
        let stage_id = m.get_next_stage_id();
        let task_id = m.get_next_task_id();
        let attempt_id = self.attempt_id.fetch_add(1, Ordering::SeqCst);
        let trace_id = format!("shuffle-map-recovery-{shuffle_id}-{map_id}");
        TaskEnvelope::new(
            0, stage_id, task_id, attempt_id, map_id, trace_id, steps, partition,
        )
    }
}
