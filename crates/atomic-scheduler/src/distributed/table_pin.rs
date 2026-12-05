//! Placement and recovery of SQL table scans.
//!
//! A table partition lives on one worker: an RDD partition in the worker's partition cache, or
//! a query-result partition in its shuffle store. A scan task must run where its partition is,
//! so the scheduler keeps the holders and pins each task to them. RDD partitions reuse the
//! cache-holder map of `plan_cache_dispatch`; result partitions have their own map, filled by
//! the stage that wrote them.
//!
//! A worker that lost a partition (restart, eviction) fails the scan with a typed
//! `TableMiss`. The scheduler forgets that holder, asks the job's [`TableRecovery`] to rebuild
//! the partition, and retries the task, which the rebuilt holder now attracts.

use std::fmt::Debug;
use std::net::SocketAddrV4;

use atomic_data::distributed::{Step, TableStore, TaskEnvelope, TaskResultEnvelope};
use futures::future::BoxFuture;

use crate::error::{LibResult, SchedulerError};

use super::DistributedScheduler;

/// One table partition a task scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TablePin {
    pub store: TableStore,
    /// The RDD cache id or the result shuffle id.
    pub id: usize,
    pub partition: usize,
}

/// The worker that holds a persisted query-result partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableHolder {
    /// The worker's task endpoint.
    pub endpoint: SocketAddrV4,
    /// The worker's shuffle server, which serves the partition's bytes.
    pub server_uri: String,
}

/// Rebuilds a table partition a worker no longer holds.
///
/// `recover` returns once the partition is stored again and registered with the scheduler (see
/// [`DistributedScheduler::register_cache_locs`] and
/// [`register_table_output`](DistributedScheduler::register_table_output)).
pub trait TableRecovery: Send + Sync + Debug {
    fn recover<'a>(&'a self, miss: TablePin) -> BoxFuture<'a, LibResult<()>>;
}

impl DistributedScheduler {
    /// Record that `holder` stores partition `partition` of the result table `table_id`.
    pub fn register_table_output(&self, table_id: usize, partition: usize, holder: TableHolder) {
        let mut entry = self.table_holders.entry(table_id).or_default();
        if entry.len() <= partition {
            entry.resize(partition + 1, None);
        }
        entry[partition] = Some(holder);
    }

    /// Holder of each partition of the result table `table_id`; `None` where unknown or lost.
    pub fn table_holders(&self, table_id: usize) -> Vec<Option<TableHolder>> {
        self.table_holders
            .get(&table_id)
            .map(|holders| holders.clone())
            .unwrap_or_default()
    }

    /// Every worker that holds a cached RDD partition, by partition.
    pub fn cache_holders(&self, rdd_id: usize) -> Vec<Vec<SocketAddrV4>> {
        self.cache_endpoints
            .get(&rdd_id)
            .map(|holders| holders.clone())
            .unwrap_or_default()
    }

    /// Forget the result table `table_id`; the next scan of it misses and recovers.
    pub fn forget_table(&self, table_id: usize) {
        self.table_holders.remove(&table_id);
    }

    /// Drop `endpoint` as the holder of what `pin` names: it was asked for the partition and
    /// did not have it.
    pub(crate) fn forget_holder(&self, pin: &TablePin, endpoint: SocketAddrV4) {
        match pin.store {
            TableStore::Cache => {
                if let Some(mut entry) = self.cache_endpoints.get_mut(&pin.id)
                    && let Some(holders) = entry.get_mut(pin.partition)
                {
                    holders.retain(|holder| *holder != endpoint);
                }
            }
            TableStore::Output => {
                if let Some(mut entry) = self.table_holders.get_mut(&pin.id)
                    && let Some(slot) = entry.get_mut(pin.partition)
                    && slot
                        .as_ref()
                        .is_some_and(|holder| holder.endpoint == endpoint)
                {
                    *slot = None;
                }
            }
        }
    }

    /// The live worker a scan of `pin` should run on, if one holds the partition.
    pub(crate) fn pinned_endpoint(&self, pin: &TablePin) -> Option<SocketAddrV4> {
        let live = |endpoint: &SocketAddrV4| self.server_uris.lock().contains(endpoint);
        match pin.store {
            TableStore::Cache => self
                .cache_endpoints
                .get(&pin.id)?
                .get(pin.partition)?
                .iter()
                .copied()
                .find(|endpoint| live(endpoint)),
            TableStore::Output => self
                .table_holders
                .get(&pin.id)?
                .get(pin.partition)?
                .as_ref()
                .map(|holder| holder.endpoint)
                .filter(live),
        }
    }

    /// Forget every result partition held by `endpoint`: the worker is gone.
    pub(crate) fn invalidate_worker_tables(&self, endpoint: SocketAddrV4) {
        for mut entry in self.table_holders.iter_mut() {
            for slot in entry.value_mut().iter_mut() {
                if slot
                    .as_ref()
                    .is_some_and(|holder| holder.endpoint == endpoint)
                {
                    *slot = None;
                }
            }
        }
    }

    /// Run `steps` over `data` as one task on a worker and return where it ran.
    ///
    /// The task goes to `preferred` while that worker is live. It is the building block for
    /// storing and releasing table partitions; the caller registers holders from the result.
    pub async fn run_table_task(
        &self,
        label: &str,
        partition: usize,
        steps: Vec<Step>,
        data: Vec<u8>,
        preferred: Option<SocketAddrV4>,
    ) -> LibResult<(TaskResultEnvelope, SocketAddrV4)> {
        let envelope = TaskEnvelope::new(
            self.state.get_next_job_id(),
            0,
            self.state.get_next_task_id(),
            self.attempt_id
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            partition,
            format!("table-{label}-{partition}"),
            steps,
            data,
        );
        let (result, worker) = self.submit_native_task(&envelope, preferred).await?;
        match result.status {
            atomic_data::distributed::ResultStatus::Success => Ok((result, worker)),
            _ => Err(SchedulerError::TaskFailed(format!(
                "table task {label} partition {partition} on {worker}: {}",
                result.error.unwrap_or_default()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    fn endpoint(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
    }

    fn scheduler_with(workers: &[u16]) -> DistributedScheduler {
        let scheduler = DistributedScheduler::new(1);
        scheduler
            .server_uris
            .lock()
            .extend(workers.iter().map(|port| endpoint(*port)));
        scheduler
    }

    fn holder(port: u16) -> TableHolder {
        TableHolder {
            endpoint: endpoint(port),
            server_uri: format!("http://127.0.0.1:{}", port + 1),
        }
    }

    #[test]
    fn output_pin_follows_holder() {
        let scheduler = scheduler_with(&[9001, 9002]);
        scheduler.register_table_output(7, 1, holder(9002));
        let pin = TablePin {
            store: TableStore::Output,
            id: 7,
            partition: 1,
        };
        assert_eq!(scheduler.pinned_endpoint(&pin), Some(endpoint(9002)));
        let unheld = TablePin {
            partition: 0,
            ..pin
        };
        assert_eq!(scheduler.pinned_endpoint(&unheld), None);
    }

    #[test]
    fn dead_holder_unpinned() {
        let scheduler = scheduler_with(&[9001]);
        scheduler.register_table_output(7, 0, holder(9005));
        let pin = TablePin {
            store: TableStore::Output,
            id: 7,
            partition: 0,
        };
        assert_eq!(scheduler.pinned_endpoint(&pin), None);
    }

    #[test]
    fn cache_pin_skips_forgotten() {
        let scheduler = scheduler_with(&[9001, 9002]);
        scheduler.register_cache_locs(&[(5, 0)], endpoint(9001));
        scheduler.register_cache_locs(&[(5, 0)], endpoint(9002));
        let pin = TablePin {
            store: TableStore::Cache,
            id: 5,
            partition: 0,
        };
        assert_eq!(scheduler.pinned_endpoint(&pin), Some(endpoint(9001)));
        scheduler.forget_holder(&pin, endpoint(9001));
        assert_eq!(scheduler.pinned_endpoint(&pin), Some(endpoint(9002)));
    }

    #[test]
    fn worker_loss_clears_outputs() {
        let scheduler = scheduler_with(&[9001, 9002]);
        scheduler.register_table_output(7, 0, holder(9001));
        scheduler.register_table_output(7, 1, holder(9002));
        scheduler.invalidate_worker_tables(endpoint(9001));
        let holders = scheduler.table_holders(7);
        assert!(holders[0].is_none());
        assert_eq!(holders[1], Some(holder(9002)));
    }
}
