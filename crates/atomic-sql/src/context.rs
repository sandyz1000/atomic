use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_compute::rdd::TypedRdd;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions, SessionConfig};

use crate::conf::{AtomicSqlConfig, QueryLimits};
use crate::dataframe::DataFrame;
use crate::distributed::{self, DistributedQuery};
use crate::errors::{AtomicSqlError, Result};
use crate::rdd_table::RddTableProvider;
use crate::stages::{StageSplitter, plan_for_stages_with};
use crate::udf_registry::register_scalar_udfs;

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
    /// Wrap `session` and register the scalar UDFs of this binary's registry on it.
    fn wrap(session: SessionContext, sc: Option<Arc<Context>>) -> Self {
        if let Err(error) = register_scalar_udfs(&session) {
            log::warn!("scalar UDF registry is inconsistent: {error}");
        }
        Self { session, sc }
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
        Self { session, sc }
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
    /// Each RDD partition becomes one DataFusion partition. When a query runs,
    /// atomic-compute materializes each partition in parallel (via the scheduler
    /// passed to [`with_compute`]) before DataFusion applies SQL operators.
    ///
    /// Requires this context to have been created with [`with_compute`].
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
        let sc = self.sc.as_ref().ok_or_else(|| {
            AtomicSqlError::Internal(
                "register_rdd requires AtomicSqlContext::with_compute(sc)".into(),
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
    /// # Errors
    ///
    /// [`AtomicSqlError::DriverOnly`] when the query reads an RDD-backed table (use [`sql`](Self::sql),
    /// which runs on the driver); [`AtomicSqlError::Unsupported`] or [`AtomicSqlError::Split`] when
    /// a plan node cannot be serialized or split; typed limit, timeout and stage errors otherwise.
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
        if self.limits() == *limits {
            return distributed::run(&self.session, self.sc.as_ref(), query, limits, options).await;
        }
        let session = rebounded_session(&self.session, limits)?;
        distributed::run(&session, self.sc.as_ref(), query, limits, options).await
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

    /// Remove a previously registered table.
    pub fn deregister_table(&self, name: &str) -> Result<()> {
        self.session.deregister_table(name)?;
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

impl Default for AtomicSqlContext {
    fn default() -> Self {
        Self::new()
    }
}
