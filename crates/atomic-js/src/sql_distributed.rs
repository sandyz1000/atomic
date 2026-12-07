//! Distributed SQL on `SqlContext`: stages of the query run as tasks on the workers of the
//! `Context` the SQL context was built with, off the event loop.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use atomic_sql::context::AtomicSqlContext;
use atomic_sql::distributed::{DistributedQuery, Placement};
use atomic_sql::errors::SqlErrorKind;
use atomic_sql::{QueryLimits, read_only_options};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::runtime::{Builder, Runtime};

use crate::sql::{JsSqlContext, batches_to_json_rows, to_js_err};

/// A distributed query waits on worker connections, so it runs on a multi-thread runtime of its
/// own instead of the one-shot current-thread runtime the other SQL paths use.
static DISTRIBUTED_RT: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("atomic-js-sql")
        .enable_all()
        .build()
});

/// Limits for one `sqlDistributed` call. Unset fields are unlimited.
#[napi(object)]
pub struct SqlDistributedOptions {
    /// Memory pool of each stage task, in bytes. Operators spill past it.
    pub memory_bytes: Option<i64>,
    /// The query fails with kind `row_limit` when its result has more rows. Never truncates.
    pub max_rows: Option<i64>,
    /// Wall-clock budget for the whole query, in milliseconds.
    pub timeout_ms: Option<i64>,
}

/// What ran for one stage.
#[napi(object)]
pub struct SqlStageStats {
    pub stage_id: u32,
    pub task_count: u32,
    /// Tasks sent to workers, reruns and retries included.
    pub dispatched: u32,
    /// Tasks rerun because a downstream reader could not fetch their output.
    pub reruns: u32,
    /// Successful tasks per worker.
    pub workers: HashMap<String, u32>,
    /// Result bytes returned to the driver; zero for every stage but the final one.
    pub bytes_to_driver: i64,
}

/// Result of `SqlContext.sqlDistributed`.
#[napi(object)]
pub struct SqlDistributedResult {
    /// `[column_name, dtype_string]` pairs, in result order.
    pub schema: Vec<Vec<String>>,
    /// Every result row, each an object keyed by column name.
    pub rows: Vec<serde_json::Value>,
    pub row_count: u32,
    /// `workers` when stage tasks ran on workers, `driver` when the context has no workers and
    /// the staged plan ran in this process.
    pub placement: String,
    /// The stage plan, as `explainStages` prints it.
    pub plan: String,
    /// One entry per stage; empty when `placement` is `driver`.
    pub stages: Vec<SqlStageStats>,
}

fn limits_from(options: Option<SqlDistributedOptions>) -> Result<QueryLimits> {
    let mut limits = QueryLimits::default();
    let Some(options) = options else {
        return Ok(limits);
    };
    if let Some(bytes) = positive(options.memory_bytes, "memoryBytes")? {
        limits = limits.with_memory_bytes(bytes);
    }
    if let Some(rows) = positive(options.max_rows, "maxRows")? {
        limits = limits.with_max_rows(rows);
    }
    if let Some(ms) = positive(options.timeout_ms, "timeoutMs")? {
        limits = limits.with_timeout(Duration::from_millis(ms as u64));
    }
    Ok(limits)
}

fn positive(value: Option<i64>, name: &str) -> Result<Option<usize>> {
    match value {
        None => Ok(None),
        Some(v) if v > 0 => usize::try_from(v)
            .map(Some)
            .map_err(|_| Error::new(Status::InvalidArg, format!("{name} is too large"))),
        Some(_) => Err(Error::new(
            Status::InvalidArg,
            format!("{name} must be a positive integer"),
        )),
    }
}

fn to_result(query: DistributedQuery) -> SqlDistributedResult {
    let schema = query
        .schema
        .fields()
        .iter()
        .map(|f| vec![f.name().clone(), f.data_type().to_string()])
        .collect();
    let stages = query
        .stages
        .iter()
        .map(|s| SqlStageStats {
            stage_id: s.stage_id,
            task_count: s.task_count as u32,
            dispatched: s.dispatched as u32,
            reruns: s.reruns as u32,
            workers: s
                .workers
                .iter()
                .map(|(worker, count)| (worker.clone(), *count as u32))
                .collect(),
            bytes_to_driver: s.bytes_to_driver as i64,
        })
        .collect();
    SqlDistributedResult {
        schema,
        row_count: query.num_rows() as u32,
        rows: batches_to_json_rows(&query.batches),
        placement: match query.placement {
            Placement::Workers => "workers",
            Placement::Driver => "driver",
        }
        .to_string(),
        plan: query.plan,
        stages,
    }
}

/// Runs one distributed query on the libuv thread pool.
pub struct DistributedSqlTask {
    context: Arc<AtomicSqlContext>,
    query: String,
    limits: QueryLimits,
    /// Set when `compute` fails, so `reject` can type the error.
    failure: Option<SqlErrorKind>,
    /// For a script UDF failure, its specific tag (`runtime`, `timeout`, ...).
    script_kind: Option<String>,
}

impl Task for DistributedSqlTask {
    type Output = SqlDistributedResult;
    type JsValue = SqlDistributedResult;

    fn compute(&mut self) -> Result<Self::Output> {
        let runtime = DISTRIBUTED_RT
            .as_ref()
            .map_err(|e| Error::from_reason(format!("cannot start the SQL runtime: {e}")))?;
        let outcome = runtime.block_on(self.context.sql_distributed_with(
            &self.query,
            &self.limits,
            read_only_options(),
        ));
        match outcome {
            Ok(query) => Ok(to_result(query)),
            Err(error) => {
                self.failure = Some(error.kind());
                self.script_kind = error.script_kind().map(str::to_string);
                Err(to_js_err(error))
            }
        }
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }

    /// Rejects with an `Error` that carries `kind` (for example `memory_limit`) and a matching
    /// `code`.
    fn reject(&mut self, env: Env, err: Error) -> Result<Self::JsValue> {
        let Some(kind) = self.failure else {
            return Err(err);
        };
        let mut error = env.create_error(err)?;
        error.set("kind", kind.as_str())?;
        error.set(
            "code",
            format!("ATOMIC_SQL_{}", kind.as_str().to_ascii_uppercase()),
        )?;
        if let Some(tag) = &self.script_kind {
            error.set("scriptKind", tag.as_str())?;
        }
        Err(Error::from(error.into_unknown(&env)?))
    }
}

#[napi]
impl JsSqlContext {
    /// Run a read-only query as stages of tasks on the workers of the `Context` this SQL
    /// context was built with, without blocking the event loop.
    ///
    /// Scans read their own files on the workers (every worker must open the same paths), partial
    /// aggregates and joins run there, and only the final stage's rows return. Without workers
    /// the staged plan runs in this process (`placement` is `driver`). Tables registered from an
    /// RDD live in driver memory, so a query that reads one rejects with kind `driver_only`.
    ///
    /// Statements go through the same read-only options as `queryReadOnly`: DDL, DML,
    /// `COPY ... TO` and session statements reject with kind `not_allowed`.
    ///
    /// A rejected promise carries `kind`, one of `memory_limit`, `row_limit`, `timeout`,
    /// `driver_only`, `unsupported`, `not_allowed`, `cancelled`, `stage`, `distributed`,
    /// `script_udf`, `code_shipping_disabled`, `sql` or `other`, and `code`, `ATOMIC_SQL_` plus
    /// the upper-cased kind. For `script_udf` the specific tag (`runtime`, `timeout`,
    /// `bad_value`, ...) is in `scriptKind`.
    ///
    /// @param query - SQL query string.
    /// @param options - Optional limits: `memoryBytes` per task, `maxRows`, `timeoutMs`.
    #[napi(ts_return_type = "Promise<SqlDistributedResult>")]
    pub fn sql_distributed(
        &self,
        query: String,
        options: Option<SqlDistributedOptions>,
    ) -> Result<AsyncTask<DistributedSqlTask>> {
        Ok(AsyncTask::new(DistributedSqlTask {
            context: Arc::clone(&self.inner),
            query,
            limits: limits_from(options)?,
            failure: None,
            script_kind: None,
        }))
    }

    /// Describe how a read-only query splits into distributed stages: each stage's id, task
    /// count, inputs, output partitioning and plan. Nothing is executed.
    ///
    /// @param query - SQL query string.
    #[napi]
    pub fn explain_stages(&self, query: String) -> Result<String> {
        let context = Arc::clone(&self.inner);
        let runtime = DISTRIBUTED_RT
            .as_ref()
            .map_err(|e| Error::from_reason(format!("cannot start the SQL runtime: {e}")))?;
        runtime
            .block_on(async move {
                context
                    .explain_stages_with(&query, read_only_options())
                    .await
            })
            .map_err(to_js_err)
    }
}
