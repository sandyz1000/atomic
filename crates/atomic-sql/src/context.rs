use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use atomic_compute::sandbox::SandboxLimits;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions, SessionConfig};
use parking_lot::Mutex;

use crate::conf::{AtomicSqlConfig, QueryLimits};
use crate::dataframe::DataFrame;
use crate::distributed::{self, DistributedQuery, JobExtras, Placement};
use crate::errors::{AtomicSqlError, Result};
use crate::object_stores::{ObjectStoreSpec, StoreSpec};
use crate::rdd_table::RddTableProvider;
use crate::script_udf::wire::lowest as lowest_limits;
use crate::script_udf::{ScriptScalarUdf, ScriptUdfError, ScriptUdfSpec};
use crate::stages::{
    LocalStageRunner, OutputPartitioning, StageSplitter, TableSourceHandle, plan_for_dataframe,
    plan_for_stages_with,
};
use crate::tables::{
    CachedTable, RegisteredTable, TableData, TableEntry, TableLocation, TableRegistry,
};
use crate::udf_registry::{register_all_udfs, registered_udf_names};

/// Infer a schema from the first non-empty batch in a flat list.
fn infer_schema(batches: &[RecordBatch]) -> Result<SchemaRef> {
    batches
        .first()
        .map(|b| b.schema())
        .ok_or_else(|| AtomicSqlError::Schema("Cannot infer schema from empty batch list".into()))
}

/// Infer a schema from the first non-empty batch across all partitions.
fn infer_schema_from_partitions(partitions: &[Vec<RecordBatch>]) -> Result<SchemaRef> {
    partitions
        .iter()
        .flat_map(|p| p.first())
        .map(|b| b.schema())
        .next()
        .ok_or_else(|| AtomicSqlError::Schema("Cannot infer schema from empty partitions".into()))
}

/// The primary entry point for `atomic-sql`.
///
/// `AtomicSqlContext` wraps a DataFusion [`SessionContext`] and provides
/// convenience methods for registering tables from various sources and
/// executing SQL queries.
///
/// # Example
///
/// ```rust,no_run
/// use atomic_sql::context::AtomicSqlContext;
///
/// # async fn example() -> atomic_sql::errors::Result<()> {
/// let ctx = AtomicSqlContext::new();
/// ctx.register_parquet("orders", "data/orders.parquet", Default::default()).await?;
/// let df = ctx.sql("SELECT customer_id, SUM(amount) FROM orders GROUP BY 1").await?;
/// df.show().await?;
/// # Ok(())
/// # }
/// ```
pub struct AtomicSqlContext {
    session: SessionContext,
    /// Optional atomic-compute context for parallel RDD-backed execution.
    sc: Option<Arc<Context>>,
    /// RDD tables and cached tables registered through this context.
    tables: Arc<TableRegistry>,
    /// Object stores registered through this context; their specs travel with every stage.
    stores: Mutex<Vec<StoreSpec>>,
}

/// Data source format for [`AtomicSqlContext::read`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataFormat {
    Csv,
    Parquet,
    Json,
    Text,
    #[cfg(feature = "avro")]
    Avro,
}

fn session_config(config: &AtomicSqlConfig) -> SessionConfig {
    SessionConfig::new()
        .with_batch_size(config.batch_size)
        .with_target_partitions(config.default_parallelism)
        .with_parquet_pruning(config.enable_parquet_pruning)
        .with_prefer_existing_sort(false)
}

/// The runtime environment and config that enforce `limits`: the memory pool, the spill
/// directory, and `limits` itself as a config extension so [`DataFrame`] actions can enforce the
/// row cap and timeout.
fn limited_runtime(
    mut config: SessionConfig,
    limits: &QueryLimits,
) -> Result<(SessionConfig, Arc<RuntimeEnv>)> {
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(bytes) = limits.memory_bytes {
        runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(bytes)));
        // Sorts hold back a reservation to merge spilled runs. The default exceeds a small pool.
        let execution = &mut config.options_mut().execution;
        execution.sort_spill_reservation_bytes =
            execution.sort_spill_reservation_bytes.min(bytes / 32);
    }
    if let Some(dir) = &limits.spill_dir {
        std::fs::create_dir_all(dir)?;
        let disk = DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Directories(vec![dir.clone()]));
        runtime = runtime.with_disk_manager_builder(disk);
    }
    Ok((
        config.with_extension(Arc::new(limits.clone())),
        runtime.build_arc()?,
    ))
}

fn limited_session(config: SessionConfig, limits: &QueryLimits) -> Result<SessionContext> {
    let (config, runtime) = limited_runtime(config, limits)?;
    Ok(SessionContext::new_with_config_rt(config, runtime))
}

/// A session over the same catalog and functions as `session` whose memory pool and spill
/// directory follow `limits`.
fn rebounded_session(session: &SessionContext, limits: &QueryLimits) -> Result<SessionContext> {
    let state = session.state();
    let mut config = state.config().clone();
    // The builder would otherwise register a fresh default catalog over the session's tables.
    config
        .options_mut()
        .catalog
        .create_default_catalog_and_schema = false;
    let (config, runtime) = limited_runtime(config, limits)?;
    let state = SessionStateBuilder::new_from_existing(state)
        .with_config(config)
        .with_runtime_env(runtime)
        .build();
    Ok(SessionContext::new_with_state(state))
}

/// A session over the same catalog and functions as `session` whose memory pool and spill
/// directory follow `limits`, with `stores` registered on its new runtime environment.
fn rebounded_session_with_stores(
    session: &SessionContext,
    limits: &QueryLimits,
    stores: &[StoreSpec],
) -> Result<SessionContext> {
    let rebounded = rebounded_session(session, limits)?;
    for store in stores {
        store.register(&rebounded.runtime_env())?;
    }
    Ok(rebounded)
}

/// Options that accept queries only: DDL (`CREATE EXTERNAL TABLE`, `DROP`), DML (`INSERT`,
/// `COPY ... TO`) and session statements (`SET`, transactions) are rejected before anything
/// executes. Use them for SQL that comes from an untrusted caller.
pub fn read_only_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
}

/// Builder for [`AtomicSqlContext`]; see [`AtomicSqlContext::builder`].
#[derive(Default)]
pub struct AtomicSqlContextBuilder {
    config: Option<AtomicSqlConfig>,
    compute: Option<Arc<Context>>,
    limits: QueryLimits,
}

impl AtomicSqlContextBuilder {
    /// Session settings: batch size, parallelism, Parquet pruning.
    pub fn config(mut self, config: AtomicSqlConfig) -> Self {
        self.config = Some(config);
        self
    }

    /// Back RDD tables with an atomic-compute [`Context`].
    pub fn compute(mut self, sc: Arc<Context>) -> Self {
        self.compute = Some(sc);
        self
    }

    /// Per-query memory, row and time limits.
    pub fn limits(mut self, limits: QueryLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn build(self) -> Result<AtomicSqlContext> {
        let config = self
            .config
            .as_ref()
            .map_or_else(SessionConfig::new, session_config);
        Ok(AtomicSqlContext::wrap(
            limited_session(config, &self.limits)?,
            self.compute,
        ))
    }
}

impl AtomicSqlContext {
    /// Wrap `session` and register the UDFs of this binary's registry on it.
    fn wrap(session: SessionContext, sc: Option<Arc<Context>>) -> Self {
        if let Err(error) = register_all_udfs(&session) {
            log::warn!("UDF registry is inconsistent: {error}");
        }
        Self::assemble(session, sc)
    }

    /// Attach the table registry, which is also the session's in-process table source.
    fn assemble(session: SessionContext, sc: Option<Arc<Context>>) -> Self {
        let tables = Arc::new(TableRegistry::new(sc.clone()));
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(TableSourceHandle(Arc::clone(&tables) as _)));
        Self {
            session,
            sc,
            tables,
            stores: Mutex::new(Vec::new()),
        }
    }

    /// Start a builder that combines configuration, a compute context and query limits.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use std::time::Duration;
    /// use atomic_sql::conf::QueryLimits;
    /// use atomic_sql::context::AtomicSqlContext;
    ///
    /// # fn example() -> atomic_sql::errors::Result<()> {
    /// let ctx = AtomicSqlContext::builder()
    ///     .limits(QueryLimits::default().with_max_rows(10_000).with_timeout(Duration::from_secs(30)))
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder() -> AtomicSqlContextBuilder {
        AtomicSqlContextBuilder::default()
    }

    /// Create a context with default configuration.
    pub fn new() -> Self {
        Self::wrap(SessionContext::new(), None)
    }

    /// Create a context from an [`AtomicSqlConfig`].
    pub fn with_config(config: AtomicSqlConfig) -> Self {
        Self::wrap(
            SessionContext::new_with_config(session_config(&config)),
            None,
        )
    }

    /// Create a context from a pre-built [`SessionContext`].
    ///
    /// Use this to inject a custom `SessionState` with your own optimizer
    /// rules and physical planner. Prefer the other constructors unless you
    /// need to customize the `SessionState`.
    pub fn from_session(session: SessionContext, sc: Option<Arc<Context>>) -> Self {
        Self::assemble(session, sc)
    }

    /// Create a context backed by an atomic-compute [`Context`] for parallel execution.
    ///
    /// Use this when your data lives in atomic RDDs. SQL queries will materialize
    /// each RDD partition in parallel via atomic's scheduler (local threads or
    /// remote workers) before DataFusion applies its operators.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use std::sync::Arc;
    /// use atomic_compute::context::Context;
    /// use atomic_sql::context::AtomicSqlContext;
    ///
    /// # async fn example() -> atomic_sql::errors::Result<()> {
    /// // Assumes a Context built with Config::local() or similar.
    /// let sc: Arc<Context> = // ...
    /// #     unimplemented!();
    /// let ctx = AtomicSqlContext::with_compute(sc);
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_compute(sc: Arc<Context>) -> Self {
        Self::wrap(SessionContext::new(), Some(sc))
    }

    /// Register a [`TypedRdd<RecordBatch>`] as a SQL table.
    ///
    /// Each RDD partition becomes one DataFusion partition. With a distributed compute context
    /// the partitions are stored on the workers now, one per worker cache, and a table scan in
    /// [`sql_distributed`](Self::sql_distributed) runs as one task per partition on the worker
    /// that holds it. A partition a worker later loses is recomputed from the RDD and stored
    /// again. Without workers the partitions are read through the RDD in this process.
    ///
    /// [`sql`](Self::sql) still scans the table through the driver, as before.
    ///
    /// The RDD is materialized on the driver partition by partition to be stored, so it must
    /// compute without a shuffle stage. Requires a context created with [`with_compute`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use atomic_sql::context::AtomicSqlContext;
    ///
    /// # async fn example(ctx: AtomicSqlContext, rdd: atomic_compute::rdd::TypedRdd<datafusion::arrow::record_batch::RecordBatch>) -> atomic_sql::errors::Result<()> {
    /// ctx.register_rdd("events", rdd)?;
    /// let df = ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY 1").await?;
    /// df.show().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn register_rdd(&self, name: &str, rdd: TypedRdd<RecordBatch>) -> Result<()> {
        let (entry, previous) = self.tables.register_rdd(name, rdd.into_rdd())?;
        self.install_table(&entry, previous.is_some())?;
        if let Some(previous) = previous {
            self.tables.release_blocking(&previous);
        }
        Ok(())
    }

    /// Register a [`TypedRdd<RecordBatch>`] as a table that only the driver scans.
    ///
    /// The RDD stays in driver memory, so [`sql_distributed`](Self::sql_distributed) refuses
    /// queries over it with [`AtomicSqlError::DriverOnly`]. Use [`register_rdd`](Self::register_rdd)
    /// to scan on the workers.
    pub fn register_rdd_on_driver(&self, name: &str, rdd: TypedRdd<RecordBatch>) -> Result<()> {
        let sc = self.sc.as_ref().ok_or_else(|| {
            AtomicSqlError::Internal(
                "register_rdd_on_driver requires AtomicSqlContext::with_compute(sc)".into(),
            )
        })?;

        // Infer schema by reading the first RecordBatch from partition 0.
        let schema: SchemaRef = sc
            .run_job_with_partitions(
                rdd.inner().clone(),
                |mut iter| iter.next().map(|b| b.schema()),
                [0usize],
            )
            .map_err(|e| AtomicSqlError::Internal(e.to_string()))?
            .into_iter()
            .flatten()
            .next()
            .ok_or_else(|| AtomicSqlError::Schema("RDD is empty — cannot infer schema".into()))?;

        let provider = Arc::new(RddTableProvider::new(schema, rdd.into_rdd(), sc.clone()));
        self.session.register_table(name, provider)?;
        Ok(())
    }

    /// Run `query` as stages and keep its result as a table named `name`.
    ///
    /// With workers, the final stage stores each task's output on the worker that ran it and
    /// returns nothing to the driver; the table then scans one task per stored partition, pinned
    /// to its holder. A lost partition is recomputed by rerunning its producing task from the
    /// stored plan. Without workers the result is kept in memory.
    ///
    /// The table lives until [`drop_cached_table`](Self::drop_cached_table),
    /// [`deregister_table`](Self::deregister_table) or the end of this context, whichever comes
    /// first; none of them is tied to a query or job. Worker storage is process memory, so a
    /// restarted worker has lost its partitions until they are recomputed.
    ///
    /// # Errors
    ///
    /// The errors of [`sql_distributed`](Self::sql_distributed), and
    /// [`AtomicSqlError::NotAllowed`] for anything but a query.
    pub async fn register_cached_table(&self, name: &str, query: &str) -> Result<CachedTable> {
        let plan = plan_for_stages_with(&self.session, query, read_only_options()).await?;
        self.register_cached_plan(name, plan).await
    }

    /// [`register_cached_table`](Self::register_cached_table) for a [`DataFrame`].
    pub async fn register_cached_dataframe(
        &self,
        name: &str,
        df: DataFrame,
    ) -> Result<CachedTable> {
        let plan = plan_for_dataframe(df.into_inner()).await?;
        self.register_cached_plan(name, plan).await
    }

    async fn register_cached_plan(
        &self,
        name: &str,
        plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> Result<CachedTable> {
        let limits = self.limits();
        let schema = plan.schema();
        let id = self.tables.next_id();
        let entry;
        let mut stages = Vec::new();
        let placement;
        let plan_text;
        match self.sc.as_ref().filter(|sc| sc.is_distributed()) {
            Some(sc) => {
                distributed::ensure_no_driver_scan(&plan)?;
                let staged = StageSplitter::default()
                    .with_final_output(OutputPartitioning::Single)
                    .split_plan(plan)?;
                plan_text = staged.to_string();
                let extras = JobExtras {
                    stores: self.stores.lock().clone(),
                    recovery: self.tables.recovery(),
                    persist_final: true,
                };
                let job =
                    distributed::build_job_with(&staged, &limits, || sc.new_shuffle_id(), &extras)?;
                let final_stage = job
                    .stages
                    .iter()
                    .find(|stage| stage.stage_id == job.final_stage)
                    .ok_or_else(|| AtomicSqlError::Internal("job has no final stage".into()))?;
                let (shuffle_id, partitions) = (final_stage.shuffle_id, final_stage.task_count);
                let output = sc
                    .run_sql_job(job.clone())
                    .await
                    .map_err(|e| distributed::map_compute_error(e, &limits))?;
                stages = output.stats;
                placement = Placement::Workers;
                let mut producer = job;
                producer.recovery = None;
                entry = TableEntry {
                    id,
                    name: name.to_string(),
                    schema: Arc::clone(&schema),
                    partitions,
                    kind: crate::stages::TableSourceKind::StageOutput { shuffle_id },
                    data: TableData::Cached {
                        producer: Some(producer),
                        local: None,
                    },
                };
            }
            None => {
                distributed::ensure_no_driver_scan(&plan)?;
                let staged = StageSplitter::split(plan)?;
                plan_text = staged.to_string();
                let partitions = LocalStageRunner::new(&self.session)
                    .run_partitions(&staged)
                    .await
                    .map_err(distributed::map_run_error)?;
                placement = Placement::Driver;
                entry = TableEntry {
                    id,
                    name: name.to_string(),
                    schema: Arc::clone(&schema),
                    partitions: partitions.len().max(1),
                    // Not a store key: nothing outside this process reads it.
                    kind: crate::stages::TableSourceKind::StageOutput {
                        shuffle_id: usize::MAX - id as usize,
                    },
                    data: TableData::Cached {
                        producer: None,
                        local: Some(partitions),
                    },
                };
            }
        }
        let partitions = entry.partitions;
        let (entry, previous) = self.tables.insert(entry);
        self.install_table(&entry, previous.is_some())?;
        if let Some(previous) = previous {
            self.tables.release(&previous).await;
        }
        Ok(CachedTable {
            name: name.to_string(),
            partitions,
            placement,
            stages,
            plan: plan_text,
        })
    }

    /// Remove the cached table `name` from the catalog and free its partitions on the workers.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::TableNotFound`] when `name` is not a cached table of this context.
    pub async fn drop_cached_table(&self, name: &str) -> Result<()> {
        match self.tables.by_name(name) {
            Some(entry) if matches!(entry.data, TableData::Cached { .. }) => {}
            _ => return Err(AtomicSqlError::TableNotFound(name.to_string())),
        }
        let Some(entry) = self.tables.remove(name) else {
            return Err(AtomicSqlError::TableNotFound(name.to_string()));
        };
        self.session.deregister_table(name)?;
        self.tables.release(&entry).await;
        Ok(())
    }

    /// The worker that holds each partition of the RDD or cached table `name`, `None` for a
    /// partition with no live holder. Empty for a table kept in this process.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::TableNotFound`] when `name` was not registered through this context's
    /// [`register_rdd`](Self::register_rdd) or [`register_cached_table`](Self::register_cached_table).
    pub fn table_locations(&self, name: &str) -> Result<Vec<Option<TableLocation>>> {
        let entry = self
            .tables
            .by_name(name)
            .ok_or_else(|| AtomicSqlError::TableNotFound(name.to_string()))?;
        Ok(self.tables.locations(&entry))
    }

    /// Register the object store at `scheme_url` (for example `s3://bucket`) for this context
    /// and for every worker that runs its queries.
    ///
    /// After this, `register_parquet("t", "s3://bucket/path/", ..)` lists and reads through the
    /// store on the driver, and a distributed scan of `t` reads through the store on the
    /// workers. The spec holds no credentials: the driver and each worker build the store from
    /// their own environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, a web identity
    /// file, an instance profile, ...), so a worker must be started with the credentials it
    /// needs.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::ObjectStore`] for an unknown scheme, a URL that is not `scheme://bucket`,
    /// or a store that cannot be built.
    pub fn register_object_store(&self, scheme_url: &str, spec: ObjectStoreSpec) -> Result<()> {
        let store = StoreSpec::new(scheme_url, spec)?;
        store.register(&self.session.runtime_env())?;
        let mut stores = self.stores.lock();
        stores.retain(|known| known.url() != store.url());
        stores.push(store);
        Ok(())
    }

    /// Put `entry` in the catalog, replacing the table it replaces. A name held by a table this
    /// registry does not own stays an error, as for every other `register_*`.
    fn install_table(&self, entry: &Arc<TableEntry>, replaces: bool) -> Result<()> {
        if replaces {
            self.session.deregister_table(&entry.name)?;
        }
        let provider = Arc::new(RegisteredTable::new(Arc::clone(entry)));
        if let Err(error) = self.session.register_table(&entry.name, provider) {
            self.tables.remove(&entry.name);
            return Err(error.into());
        }
        Ok(())
    }

    fn job_extras(&self) -> JobExtras {
        JobExtras {
            stores: self.stores.lock().clone(),
            recovery: self.tables.recovery(),
            persist_final: false,
        }
    }

    /// Parse and execute a SQL query, returning a lazy [`DataFrame`].
    pub async fn sql(&self, query: &str) -> Result<DataFrame> {
        let df = self.session.sql(query).await?;
        Ok(DataFrame::new(df))
    }

    /// Run `query` as stages of tasks on the workers of the compute context.
    ///
    /// Each stage is serialized and sent to workers; scans read their own files there (the same
    /// paths or object-store URLs must be reachable from every worker), partial aggregates run
    /// there, and stage outputs move between workers through their shuffle stores. Only the
    /// final stage's rows return to the driver. The context's [`QueryLimits`] apply per task and
    /// to the whole job.
    ///
    /// Without a distributed compute context the staged plan runs in this process
    /// (`Placement::Driver`).
    ///
    /// Tables from [`register_rdd`](Self::register_rdd) and
    /// [`register_cached_table`](Self::register_cached_table) are scanned on the workers that
    /// hold their partitions. Each task of a stage may scan at most one table partition.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::DriverOnly`] when the query scans an RDD through a driver-only provider
    /// ([`register_rdd_on_driver`](Self::register_rdd_on_driver));
    /// [`AtomicSqlError::Unsupported`] or [`AtomicSqlError::Split`] when a plan node cannot be
    /// serialized or split; typed limit, timeout and stage errors otherwise.
    pub async fn sql_distributed(&self, query: &str) -> Result<DistributedQuery> {
        self.sql_distributed_with(query, &self.limits(), SQLOptions::new())
            .await
    }

    /// [`sql_distributed`](Self::sql_distributed) with limits and statement rules chosen per call.
    ///
    /// `limits` replaces the context's own for this query: the memory limit sizes each worker
    /// task's pool (and, with no workers, the driver's), the row cap and timeout bound the job.
    /// `options` decides which statements are accepted; pass [`read_only_options`] for SQL from
    /// an untrusted caller.
    pub async fn sql_distributed_with(
        &self,
        query: &str,
        limits: &QueryLimits,
        options: SQLOptions,
    ) -> Result<DistributedQuery> {
        let extras = self.job_extras();
        if self.limits() == *limits {
            return distributed::run(
                &self.session,
                self.sc.as_ref(),
                query,
                limits,
                options,
                &extras,
            )
            .await;
        }
        let session = rebounded_session_with_stores(&self.session, limits, &extras.stores)?;
        distributed::run(&session, self.sc.as_ref(), query, limits, options, &extras).await
    }

    fn limits(&self) -> QueryLimits {
        self.session
            .state()
            .config()
            .get_extension::<QueryLimits>()
            .map(|limits| (*limits).clone())
            .unwrap_or_default()
    }

    /// Describe how `query` would split into distributed stages: each stage's id, task count,
    /// input stages, output partitioning and plan.
    ///
    /// Fails with [`AtomicSqlError::Split`] when the plan contains a node that cannot be split
    /// without risking a wrong result. Nothing is executed.
    pub async fn explain_stages(&self, query: &str) -> Result<String> {
        self.explain_stages_with(query, SQLOptions::new()).await
    }

    /// [`explain_stages`](Self::explain_stages) under the statement rules in `options`.
    pub async fn explain_stages_with(&self, query: &str, options: SQLOptions) -> Result<String> {
        let plan = plan_for_stages_with(&self.session, query, options).await?;
        Ok(StageSplitter::split(plan)?.to_string())
    }

    /// Register a flat list of [`RecordBatch`]es as a single-partition table.
    pub fn register_batches(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        let schema = infer_schema(&batches)?;
        let provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        self.session.register_table(name, provider)?;
        Ok(())
    }

    /// Register pre-partitioned data.  Each inner `Vec<RecordBatch>` is one
    /// DataFusion partition, which maps to one atomic RDD partition.
    pub fn register_partitioned_batches(
        &self,
        name: &str,
        partitions: Vec<Vec<RecordBatch>>,
    ) -> Result<()> {
        let schema = infer_schema_from_partitions(&partitions)?;
        let provider = Arc::new(MemTable::try_new(schema, partitions)?);
        self.session.register_table(name, provider)?;
        Ok(())
    }

    /// Register a CSV file or directory as a table.
    pub async fn register_csv(
        &self,
        name: &str,
        path: &str,
        options: CsvReadOptions<'_>,
    ) -> Result<()> {
        self.session.register_csv(name, path, options).await?;
        Ok(())
    }

    /// Register a Parquet file or directory as a table.
    pub async fn register_parquet(
        &self,
        name: &str,
        path: &str,
        options: ParquetReadOptions<'_>,
    ) -> Result<()> {
        self.session.register_parquet(name, path, options).await?;
        Ok(())
    }

    /// Register a newline-delimited JSON file or directory as a table.
    pub async fn register_json(
        &self,
        name: &str,
        path: &str,
        options: JsonReadOptions<'_>,
    ) -> Result<()> {
        self.session.register_json(name, path, options).await?;
        Ok(())
    }

    /// Register a text file or directory as a single-column table (`value: Utf8`), one row per
    /// line. Mirrors `DataFrameReader.text()`.
    ///
    /// Implemented over the CSV reader with a control-byte delimiter and no header, so each
    /// line becomes one field. Lines containing a `0x01` byte would be mis-split, which does not
    /// occur in ordinary text.
    pub async fn register_text(&self, name: &str, path: &str) -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Schema::new(vec![Field::new("value", DataType::Utf8, true)]);
        // The extension of the actual file path drives the reader's file matching; derive it so
        // `.txt`, `.log`, extension-less, etc. all register.
        let ext = std::path::Path::new(path)
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| format!(".{e}"))
            .unwrap_or_default();
        let options = CsvReadOptions::new()
            .has_header(false)
            .delimiter(0x01)
            .file_extension(&ext)
            .schema(&schema);
        self.session.register_csv(name, path, options).await?;
        Ok(())
    }

    atomic_data::cfg_avro! {
        /// Register an Avro file or directory as a table named `name`. Requires the `avro`
        /// feature (forwards to DataFusion's Avro support).
        pub async fn register_avro(
            &self,
            name: &str,
            path: &str,
            options: datafusion::prelude::AvroReadOptions<'_>,
        ) -> Result<()> {
            self.session.register_avro(name, path, options).await?;
            Ok(())
        }
    }

    /// Register a scalar UDF whose body is Python or JavaScript source, so SQL can call it by
    /// `spec.name`.
    ///
    /// The declaration is checked and the source is validated in the sandbox (size, syntax, and
    /// for Python the import allowlist) before anything is registered; nothing runs on data yet.
    /// The function is evaluated once per Arrow batch inside the sandbox, with the sandbox limits
    /// (`ATOMIC_CODE_*` environment variables, the context's [`QueryLimits`] timeout as an upper
    /// bound) and an audit record per batch. Registering a name again replaces the function.
    ///
    /// In [`sql_distributed`](Self::sql_distributed) the plan carries the spec, and each worker
    /// rebuilds and runs the function only when code shipping is enabled on it; without the gate
    /// the query fails with [`AtomicSqlError::CodeShippingDisabled`]. Script UDFs are data, not
    /// compiled code, so they do not change the registry fingerprint.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::ScriptUdf`] when the declaration or source is rejected, or the name
    /// belongs to a UDF registered at compile time.
    pub fn register_script_udf(&self, spec: ScriptUdfSpec) -> Result<()> {
        self.register_script_udf_with(spec, &SandboxLimits::default())
    }

    /// [`register_script_udf`](Self::register_script_udf) under tighter limits: each limit is
    /// the lowest of the environment's, the context's timeout and `limits`. A plan carries the
    /// result to workers, which can lower it further and never raise it.
    pub fn register_script_udf_with(
        &self,
        spec: ScriptUdfSpec,
        limits: &SandboxLimits,
    ) -> Result<()> {
        let udf = self.script_udf(spec, limits)?;
        udf.validate()?;
        self.session.register_udf(udf.into_udf());
        Ok(())
    }

    /// Run the function declared by `spec` on `rows`, each an array of argument values, and
    /// return what it returned as JSON, with every value checked against the declared types.
    /// Nothing is registered or stored: use it to show a function's behavior on samples before
    /// it is registered or run on data. The source is validated first, and the same limits as
    /// [`register_script_udf`](Self::register_script_udf) apply.
    ///
    /// # Errors
    ///
    /// [`AtomicSqlError::ScriptUdf`] when the declaration or source is rejected, an argument
    /// does not fit its declared type, or the function fails.
    pub fn dry_run_script_udf(
        &self,
        spec: ScriptUdfSpec,
        rows: &[Vec<serde_json::Value>],
    ) -> Result<Vec<serde_json::Value>> {
        self.dry_run_script_udf_with(spec, rows, &SandboxLimits::default())
    }

    /// [`dry_run_script_udf`](Self::dry_run_script_udf) under tighter limits, as in
    /// [`register_script_udf_with`](Self::register_script_udf_with).
    pub fn dry_run_script_udf_with(
        &self,
        spec: ScriptUdfSpec,
        rows: &[Vec<serde_json::Value>],
        limits: &SandboxLimits,
    ) -> Result<Vec<serde_json::Value>> {
        let udf = self.script_udf(spec, limits)?;
        udf.validate()?;
        Ok(udf.dry_run(rows)?)
    }

    fn script_udf(
        &self,
        spec: ScriptUdfSpec,
        requested: &SandboxLimits,
    ) -> Result<ScriptScalarUdf> {
        if registered_udf_names().contains(&spec.name.as_str()) {
            return Err(ScriptUdfError::invalid(
                &spec.name,
                "the name belongs to a UDF registered at compile time",
            )
            .into());
        }
        let mut limits = lowest_limits(&SandboxLimits::from_env(), requested);
        if let Some(timeout) = self.limits().timeout {
            limits.timeout = limits.timeout.min(timeout);
        }
        Ok(ScriptScalarUdf::new(spec, limits)?)
    }

    /// Remove a previously registered table. An RDD or cached table also frees its partitions
    /// on the workers.
    pub fn deregister_table(&self, name: &str) -> Result<()> {
        self.session.deregister_table(name)?;
        if let Some(entry) = self.tables.remove(name) {
            self.tables.release_blocking(&entry);
        }
        Ok(())
    }

    /// Create a [`DataFrame`] directly from pre-loaded batches without
    /// registering the table in the catalog.
    pub fn read_batches(&self, batches: Vec<RecordBatch>) -> Result<DataFrame> {
        let schema = infer_schema(&batches)?;
        let provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        let df = self.session.read_table(provider)?;
        Ok(DataFrame::new(df))
    }

    /// Read a registered table by name, returning a lazy [`DataFrame`].
    pub async fn table(&self, name: &str) -> Result<DataFrame> {
        let df = self.session.table(name).await?;
        Ok(DataFrame::new(df))
    }

    /// List the names of all registered tables in the default catalog/schema.
    pub fn table_names(&self) -> Result<Vec<String>> {
        let catalog = self
            .session
            .catalog("datafusion")
            .ok_or_else(|| AtomicSqlError::Internal("default catalog not found".into()))?;
        let schema = catalog
            .schema("public")
            .ok_or_else(|| AtomicSqlError::Internal("default schema not found".into()))?;
        Ok(schema.table_names().into_iter().collect())
    }

    /// List the catalog names registered on this context. Mirrors `catalog.listDatabases()`
    /// (DataFusion calls the top-level namespace a catalog).
    pub fn list_databases(&self) -> Vec<String> {
        self.session.catalog_names()
    }

    /// List the schema (namespace) names within `catalog`, or the default catalog when `None`.
    pub fn schema_names(&self, catalog: Option<&str>) -> Result<Vec<String>> {
        let name = catalog.unwrap_or("datafusion");
        let cat = self
            .session
            .catalog(name)
            .ok_or_else(|| AtomicSqlError::Internal(format!("catalog '{name}' not found")))?;
        Ok(cat.schema_names())
    }

    /// Directly read a data source by path, returning a lazy [`DataFrame`].
    pub async fn read(&self, format: DataFormat, path: &str) -> Result<DataFrame> {
        let name = format!("__read_{}", path.replace(['/', '.', '-'], "_"));
        match format {
            DataFormat::Csv => {
                self.session
                    .register_csv(&name, path, CsvReadOptions::default())
                    .await?;
            }
            DataFormat::Parquet => {
                self.session
                    .register_parquet(&name, path, ParquetReadOptions::default())
                    .await?;
            }
            DataFormat::Json => {
                self.session
                    .register_json(&name, path, JsonReadOptions::default())
                    .await?;
            }
            DataFormat::Text => {
                self.register_text(&name, path).await?;
            }
            #[cfg(feature = "avro")]
            DataFormat::Avro => {
                self.session
                    .register_avro(&name, path, datafusion::prelude::AvroReadOptions::default())
                    .await?;
            }
        }
        self.table(&name).await
    }

    /// Register `df` as a global temporary view named `global_temp.<name>`, replacing any
    /// existing view of that name.
    ///
    /// DataFusion has no cross-session global catalog, so "global" here means the view lives in
    /// a dedicated `global_temp` schema within this context — reachable as `global_temp.<name>`
    /// in SQL. Sharing across separate `AtomicSqlContext`s requires a shared `SessionContext`.
    pub fn create_or_replace_global_temp_view(&self, name: &str, df: DataFrame) -> Result<()> {
        use datafusion::catalog::MemorySchemaProvider;
        use datafusion::sql::TableReference;

        let catalog = self
            .session
            .catalog("datafusion")
            .ok_or_else(|| AtomicSqlError::Internal("default catalog not found".into()))?;
        if catalog.schema("global_temp").is_none() {
            catalog.register_schema("global_temp", Arc::new(MemorySchemaProvider::new()))?;
        }
        self.session.register_table(
            TableReference::partial("global_temp", name),
            df.into_inner().into_view(),
        )?;
        Ok(())
    }

    /// Access the inner DataFusion [`SessionContext`] for advanced use-cases.
    pub fn inner(&self) -> &SessionContext {
        &self.session
    }
}

/// Worker storage is not tied to a job, so the context frees it when it ends. A worker that is
/// gone has already lost its partitions, so the wait is bounded.
impl Drop for AtomicSqlContext {
    fn drop(&mut self) {
        let entries: Vec<_> = self
            .tables
            .all()
            .into_iter()
            .filter(|entry| entry.on_workers())
            .collect();
        if entries.is_empty() {
            return;
        }
        let tables = Arc::clone(&self.tables);
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for entry in entries {
                tables.release_blocking(&entry);
            }
            let _ = done.send(());
        });
        let _ = finished.recv_timeout(Duration::from_secs(10));
    }
}

impl Default for AtomicSqlContext {
    fn default() -> Self {
        Self::new()
    }
}
