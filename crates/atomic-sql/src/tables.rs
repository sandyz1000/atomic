//! Tables whose partitions live on the workers.
//!
//! Two kinds of table are registered here, and both are scanned by
//! [`TableScanExec`](crate::stages::TableScanExec), which names the table and never its bytes:
//!
//! - an RDD table keeps each partition of a `TypedRdd<RecordBatch>` in a worker's partition
//!   cache (the engine's own `Cache` step stores it);
//! - a cached table keeps the result of a query, one partition per task of its final stage, in
//!   the shuffle store of the worker that produced it.
//!
//! The scheduler pins the scan task of partition `i` to the worker that holds it. A worker that
//! lost the partition reports a typed miss and the [`RegistryRecovery`] of the job rebuilds it:
//! an RDD partition is recomputed from the RDD's lineage, a result partition by rerunning its
//! producing task from the stored plan.
//!
//! Without workers the same plans run in this process. [`TableRegistry`] is then the
//! [`TableSource`], reading RDD partitions through their lineage and cached results from memory.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddrV4;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use atomic_compute::context::Context;
use atomic_data::distributed::wire_arrow::encode_batches;
use atomic_data::distributed::{EngineAction, Step, StepKind, TableStore, TaskRuntime};
use atomic_data::rdd::Rdd;
use atomic_scheduler::{
    DistributedScheduler, LibResult, SchedulerError, SqlJob, SqlStageStats, TablePin, TableRecovery,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use futures::stream;
use parking_lot::Mutex;

use crate::distributed::{Placement, TableOp};
use crate::errors::{AtomicSqlError, Result};
use crate::rdd_table::RddScanExec;
use crate::schema::project_schema;
use crate::stages::{
    BatchStream, TableRef, TableScanExec, TableSource, TableSourceKind, is_staged_planning,
};

/// Where the data of a registered table is kept, and what rebuilds it.
pub(crate) enum TableData {
    /// A `TypedRdd<RecordBatch>`. `on_workers` is set once its partitions are in worker caches.
    Rdd {
        rdd: Arc<dyn Rdd<Item = RecordBatch>>,
        sc: Arc<Context>,
        on_workers: bool,
    },
    /// A query result. `producer` is the job that wrote it to the workers; `local` holds the
    /// partitions when there are no workers.
    Cached {
        producer: Option<SqlJob>,
        local: Option<Vec<Vec<RecordBatch>>>,
    },
}

/// One registered table.
pub(crate) struct TableEntry {
    pub id: u64,
    pub name: String,
    pub schema: SchemaRef,
    pub partitions: usize,
    pub kind: TableSourceKind,
    pub data: TableData,
}

impl TableEntry {
    pub(crate) fn table_ref(&self) -> TableRef {
        TableRef {
            table_id: self.id,
            kind: self.kind,
        }
    }

    /// True when the table's partitions are stored on workers.
    pub(crate) fn on_workers(&self) -> bool {
        match &self.data {
            TableData::Rdd { on_workers, .. } => *on_workers,
            TableData::Cached { local, .. } => local.is_none(),
        }
    }
}

impl fmt::Debug for TableEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableEntry")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("partitions", &self.partitions)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

/// The outcome of [`AtomicSqlContext::register_cached_table`](crate::context::AtomicSqlContext).
#[derive(Debug, Clone)]
pub struct CachedTable {
    pub name: String,
    /// Partitions of the stored result, one per task of the query's final stage.
    pub partitions: usize,
    /// Where the query ran. `Workers` means the partitions are stored on workers.
    pub placement: Placement,
    /// What ran per stage; empty when the query ran on the driver.
    pub stages: Vec<SqlStageStats>,
    /// The stage plan, as `explain_stages` prints it.
    pub plan: String,
}

/// A worker that holds one table partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLocation {
    /// The worker's task endpoint.
    pub endpoint: SocketAddrV4,
    /// The worker's shuffle server, for a cached table's partitions.
    pub server_uri: Option<String>,
    /// The shuffle id under which the server serves the table's partitions: partition `p` is
    /// `/shuffle/{shuffle_id}/{p}/0`. `None` for an RDD table, which the server does not serve.
    pub shuffle_id: Option<usize>,
}

/// The tables of one SQL context.
pub(crate) struct TableRegistry {
    compute: Option<Arc<Context>>,
    next_id: AtomicU64,
    entries: Mutex<HashMap<u64, Arc<TableEntry>>>,
    names: Mutex<HashMap<String, u64>>,
}

impl fmt::Debug for TableRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableRegistry")
            .field("tables", &self.entries.lock().len())
            .finish_non_exhaustive()
    }
}

impl TableRegistry {
    pub(crate) fn new(compute: Option<Arc<Context>>) -> Self {
        Self {
            compute,
            next_id: AtomicU64::new(1),
            entries: Mutex::new(HashMap::new()),
            names: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }

    /// The scheduler that stores partitions on workers, when there are workers.
    pub(crate) fn scheduler(&self) -> Option<Arc<DistributedScheduler>> {
        self.compute.as_ref()?.distributed_scheduler()
    }

    /// Record `entry` under its name. Returns the table the name replaced, if any.
    pub(crate) fn insert(&self, entry: TableEntry) -> (Arc<TableEntry>, Option<Arc<TableEntry>>) {
        let entry = Arc::new(entry);
        let mut entries = self.entries.lock();
        entries.insert(entry.id, Arc::clone(&entry));
        let previous = self
            .names
            .lock()
            .insert(entry.name.clone(), entry.id)
            .and_then(|id| entries.remove(&id));
        (entry, previous)
    }

    pub(crate) fn get(&self, id: u64) -> Option<Arc<TableEntry>> {
        self.entries.lock().get(&id).cloned()
    }

    pub(crate) fn by_name(&self, name: &str) -> Option<Arc<TableEntry>> {
        let id = *self.names.lock().get(name)?;
        self.get(id)
    }

    pub(crate) fn by_kind(&self, kind: TableSourceKind) -> Option<Arc<TableEntry>> {
        self.entries
            .lock()
            .values()
            .find(|entry| entry.kind == kind)
            .cloned()
    }

    pub(crate) fn remove(&self, name: &str) -> Option<Arc<TableEntry>> {
        let id = self.names.lock().remove(name)?;
        self.entries.lock().remove(&id)
    }

    pub(crate) fn all(&self) -> Vec<Arc<TableEntry>> {
        self.entries.lock().values().cloned().collect()
    }

    /// The recovery a job over these tables carries, or `None` without workers.
    pub(crate) fn recovery(self: &Arc<Self>) -> Option<Arc<dyn TableRecovery>> {
        let compute = self.compute.as_ref()?;
        let scheduler = compute.distributed_scheduler()?;
        Some(Arc::new(RegistryRecovery {
            registry: Arc::clone(self),
            compute: Arc::clone(compute),
            scheduler,
        }))
    }

    /// Register `rdd` as a table: keep its partitions on the workers when there are any,
    /// otherwise read them through the RDD in this process.
    pub(crate) fn register_rdd(
        &self,
        name: &str,
        rdd: Arc<dyn Rdd<Item = RecordBatch>>,
    ) -> Result<(Arc<TableEntry>, Option<Arc<TableEntry>>)> {
        std::hint::black_box(crate::distributed::TABLE_OP_KEY);
        let compute = self.compute.as_ref().ok_or_else(|| {
            AtomicSqlError::Internal(
                "register_rdd requires AtomicSqlContext::with_compute(sc)".into(),
            )
        })?;
        let partitions = rdd.number_of_splits();
        if partitions == 0 {
            return Err(AtomicSqlError::Schema("RDD has no partitions".into()));
        }
        let cache_id = compute.new_rdd_id();
        let scheduler = self.scheduler();
        let mut schema = None;
        for partition in 0..partitions {
            if scheduler.is_none() && schema.is_some() {
                break;
            }
            let batches = materialize_partition(&rdd, partition)?;
            if schema.is_none() {
                schema = batches.first().map(RecordBatch::schema);
            }
            if let Some(scheduler) = &scheduler {
                let bytes = encode_batches(&batches)
                    .map_err(|e| AtomicSqlError::Internal(format!("encode partition: {e}")))?;
                futures::executor::block_on(store_cache_partition(
                    scheduler, cache_id, partition, bytes, None,
                ))
                .map_err(|e| AtomicSqlError::Distributed(e.to_string()))?;
            }
        }
        let schema = schema
            .ok_or_else(|| AtomicSqlError::Schema("RDD is empty - cannot infer schema".into()))?;
        let entry = TableEntry {
            id: self.next_id(),
            name: name.to_string(),
            schema,
            partitions,
            kind: TableSourceKind::RddCache { rdd_id: cache_id },
            data: TableData::Rdd {
                rdd,
                sc: Arc::clone(compute),
                on_workers: scheduler.is_some(),
            },
        };
        Ok(self.insert(entry))
    }

    /// Where each partition of `entry` is stored; empty for a table kept in this process.
    pub(crate) fn locations(&self, entry: &TableEntry) -> Vec<Option<TableLocation>> {
        let Some(scheduler) = self.scheduler().filter(|_| entry.on_workers()) else {
            return Vec::new();
        };
        match entry.kind {
            TableSourceKind::RddCache { rdd_id } => {
                let holders = scheduler.cache_holders(rdd_id);
                (0..entry.partitions)
                    .map(|partition| {
                        holders
                            .get(partition)
                            .and_then(|workers| workers.first())
                            .map(|endpoint| TableLocation {
                                endpoint: *endpoint,
                                server_uri: None,
                                shuffle_id: None,
                            })
                    })
                    .collect()
            }
            TableSourceKind::StageOutput { shuffle_id } => {
                let holders = scheduler.table_holders(shuffle_id);
                (0..entry.partitions)
                    .map(|partition| {
                        holders
                            .get(partition)
                            .cloned()
                            .flatten()
                            .map(|holder| TableLocation {
                                endpoint: holder.endpoint,
                                server_uri: Some(holder.server_uri),
                                shuffle_id: Some(shuffle_id),
                            })
                    })
                    .collect()
            }
        }
    }

    /// Free the worker storage of `entry`. Failures are logged: a worker that is gone has
    /// already lost what it held.
    pub(crate) async fn release(&self, entry: &TableEntry) {
        let Some(scheduler) = self.scheduler().filter(|_| entry.on_workers()) else {
            return;
        };
        let (op, holders): (TableOp, Vec<SocketAddrV4>) = match entry.kind {
            TableSourceKind::RddCache { rdd_id } => {
                let holders = scheduler
                    .cache_holders(rdd_id)
                    .into_iter()
                    .flatten()
                    .collect();
                scheduler.invalidate_rdd_cache(rdd_id);
                (TableOp::ReleaseCache { rdd_id }, holders)
            }
            TableSourceKind::StageOutput { shuffle_id } => {
                let holders = scheduler
                    .table_holders(shuffle_id)
                    .into_iter()
                    .flatten()
                    .map(|holder| holder.endpoint)
                    .collect();
                scheduler.forget_table(shuffle_id);
                (
                    TableOp::ReleaseOutput {
                        shuffle_id,
                        partitions: entry.partitions,
                    },
                    holders,
                )
            }
        };
        let mut distinct = holders;
        distinct.sort();
        distinct.dedup();
        for endpoint in distinct {
            if let Err(error) = scheduler
                .run_table_task(
                    "release",
                    0,
                    vec![op.into_step()],
                    Vec::new(),
                    Some(endpoint),
                )
                .await
            {
                log::warn!("releasing table '{}' on {endpoint}: {error}", entry.name);
            }
        }
    }

    /// [`release`](Self::release) for callers that cannot await, such as `Drop`.
    pub(crate) fn release_blocking(&self, entry: &TableEntry) {
        futures::executor::block_on(self.release(entry));
    }
}

/// Read one partition of `rdd` through its lineage.
pub(crate) fn materialize_partition(
    rdd: &Arc<dyn Rdd<Item = RecordBatch>>,
    partition: usize,
) -> Result<Vec<RecordBatch>> {
    let split = rdd
        .splits()
        .into_iter()
        .nth(partition)
        .ok_or_else(|| AtomicSqlError::Internal(format!("RDD has no partition {partition}")))?;
    let items = rdd
        .iterator(split)
        .map_err(|e| AtomicSqlError::Execution(format!("RDD partition {partition}: {e}")))?;
    Ok(items.collect())
}

/// Store `bytes` as partition `partition` of cache `rdd_id` on a worker and record the holder.
///
/// This is the engine's own `Cache` step, followed by a discard so the bytes do not travel
/// back to the driver in the result.
pub(crate) async fn store_cache_partition(
    scheduler: &DistributedScheduler,
    rdd_id: usize,
    partition: usize,
    bytes: Vec<u8>,
    preferred: Option<SocketAddrV4>,
) -> LibResult<SocketAddrV4> {
    let cache = Step {
        task_name: String::new(),
        kind: StepKind::Engine(EngineAction::Cache { rdd_id }),
        runtime: TaskRuntime::Native,
        payload: Vec::new(),
    };
    let steps = vec![cache, TableOp::Discard.into_step()];
    let (result, worker) = scheduler
        .run_table_task("cache", partition, steps, bytes, preferred)
        .await?;
    scheduler.register_cache_locs(&result.cached_partitions, worker);
    Ok(worker)
}

/// The in-process table source: RDD tables read through their lineage and cached results are
/// read from memory. A table stored on the workers is refused: only a staged query reaches it.
impl TableSource for TableRegistry {
    fn read(&self, table: &TableRef, partition: usize) -> DFResult<BatchStream> {
        let entry = self.get(table.table_id).ok_or_else(|| {
            DataFusionError::Execution(format!("table {} is not registered", table.table_id))
        })?;
        let batches = match &entry.data {
            TableData::Rdd { rdd, .. } => materialize_partition(rdd, partition)
                .map_err(|e| DataFusionError::Execution(e.to_string()))?,
            TableData::Cached {
                local: Some(partitions),
                ..
            } => partitions.get(partition).cloned().ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "table '{}' has {} partitions, asked for {partition}",
                    entry.name,
                    partitions.len()
                ))
            })?,
            TableData::Cached { local: None, .. } => {
                return Err(DataFusionError::Execution(format!(
                    "table '{}' is stored on the workers; query it with sql_distributed",
                    entry.name
                )));
            }
        };
        Ok(Box::pin(stream::iter(batches.into_iter().map(Ok))))
    }
}

/// Rebuilds table partitions a worker lost; the scheduler calls it from a running job.
#[derive(Clone)]
pub(crate) struct RegistryRecovery {
    registry: Arc<TableRegistry>,
    compute: Arc<Context>,
    scheduler: Arc<DistributedScheduler>,
}

impl fmt::Debug for RegistryRecovery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryRecovery").finish_non_exhaustive()
    }
}

impl RegistryRecovery {
    async fn rebuild(&self, miss: TablePin) -> LibResult<()> {
        let kind = match miss.store {
            TableStore::Cache => TableSourceKind::RddCache { rdd_id: miss.id },
            TableStore::Output => TableSourceKind::StageOutput {
                shuffle_id: miss.id,
            },
        };
        let entry = self.registry.by_kind(kind).ok_or_else(|| {
            SchedulerError::TaskFailed(format!(
                "partition {} of {:?} {} is missing and its table was dropped",
                miss.partition, miss.store, miss.id
            ))
        })?;
        let failed = |reason: String| {
            SchedulerError::TaskFailed(format!(
                "cannot rebuild partition {} of table '{}': {reason}",
                miss.partition, entry.name
            ))
        };
        match &entry.data {
            TableData::Rdd { rdd, .. } => {
                let batches = materialize_partition(rdd, miss.partition)
                    .map_err(|e| failed(e.to_string()))?;
                let bytes = encode_batches(&batches).map_err(|e| failed(e.to_string()))?;
                store_cache_partition(&self.scheduler, miss.id, miss.partition, bytes, None)
                    .await?;
                Ok(())
            }
            TableData::Cached {
                producer: Some(producer),
                ..
            } => {
                let mut job = producer.clone();
                // Upstream stages rerun in full under fresh shuffle ids; only the lost
                // partition's producing task of the final stage runs.
                for stage in &mut job.stages {
                    if stage.stage_id != job.final_stage {
                        stage.shuffle_id = self.compute.new_shuffle_id();
                    }
                }
                job.final_tasks = Some(vec![miss.partition]);
                job.recovery = Some(Arc::new(self.clone()));
                self.scheduler.run_sql_job(job).await?;
                Ok(())
            }
            TableData::Cached { producer: None, .. } => {
                Err(failed("the table has no producing plan".to_string()))
            }
        }
    }
}

impl TableRecovery for RegistryRecovery {
    fn recover<'a>(&'a self, miss: TablePin) -> BoxFuture<'a, LibResult<()>> {
        Box::pin(self.rebuild(miss))
    }
}

/// The DataFusion table behind a registered RDD or cached result.
///
/// A staged plan scans it with a serializable [`TableScanExec`]. Planning for the driver's own
/// executor scans an RDD table through the driver-side [`RddScanExec`], as an unregistered RDD
/// would be.
pub(crate) struct RegisteredTable {
    entry: Arc<TableEntry>,
}

impl RegisteredTable {
    pub(crate) fn new(entry: Arc<TableEntry>) -> Self {
        Self { entry }
    }
}

impl fmt::Debug for RegisteredTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredTable")
            .field("entry", &self.entry)
            .finish()
    }
}

#[async_trait]
impl TableProvider for RegisteredTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.entry.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Scans never apply filters, so DataFusion keeps every filter above them.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let entry = &self.entry;
        if let TableData::Rdd { rdd, sc, .. } = &entry.data
            && !is_staged_planning(state.config())
        {
            return Ok(Arc::new(RddScanExec::new(
                project_schema(&entry.schema, projection),
                Arc::clone(rdd),
                Arc::clone(sc),
                projection.cloned(),
                entry.partitions,
            )));
        }
        Ok(Arc::new(TableScanExec::try_new(
            entry.table_ref(),
            Arc::clone(&entry.schema),
            entry.partitions,
            projection.cloned(),
        )?))
    }
}
