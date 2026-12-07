//! Distributed SQL on `SqlContext`: stages of the query run as tasks on the workers of the
//! `Context` the SQL context was built with.

use std::sync::LazyLock;
use std::time::Duration;

use atomic_sql::distributed::{DistributedQuery, Placement};
use atomic_sql::errors::SqlErrorKind;
use atomic_sql::{AtomicSqlError, QueryLimits, read_only_options};
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use tokio::runtime::{Builder, Runtime};

use crate::sql::{PySqlContext, batches_to_py_list};

pyo3::create_exception!(
    atomic_compute,
    SqlError,
    PyException,
    "Base class of every error `SqlContext.sql_distributed` raises."
);
pyo3::create_exception!(
    atomic_compute,
    SqlMemoryLimitError,
    SqlError,
    "A stage task could not make progress within `memory_bytes`."
);
pyo3::create_exception!(
    atomic_compute,
    SqlRowLimitError,
    SqlError,
    "The result has more rows than `max_rows`."
);
pyo3::create_exception!(
    atomic_compute,
    SqlTimeoutError,
    SqlError,
    "The query ran longer than `timeout_ms`."
);
pyo3::create_exception!(
    atomic_compute,
    SqlDriverOnlyError,
    SqlError,
    "The query reads data that exists only in driver memory, such as an RDD-backed table."
);
pyo3::create_exception!(
    atomic_compute,
    SqlUnsupportedError,
    SqlError,
    "A plan node cannot be split into stages or serialized for a worker."
);
pyo3::create_exception!(
    atomic_compute,
    SqlNotAllowedError,
    SqlError,
    "The statement is DDL, DML, COPY or a session statement; only queries are accepted."
);
pyo3::create_exception!(
    atomic_compute,
    SqlCancelledError,
    SqlError,
    "The job was cancelled."
);
pyo3::create_exception!(
    atomic_compute,
    SqlStageError,
    SqlError,
    "A stage task failed on a worker."
);
pyo3::create_exception!(
    atomic_compute,
    SqlDistributedError,
    SqlError,
    "The cluster could not run the job: no worker could take a task, or retries ran out."
);

/// A distributed query waits on worker connections, so it runs on a multi-thread runtime of its
/// own instead of the one-shot current-thread runtime the other SQL paths use.
static DISTRIBUTED_RT: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("atomic-py-sql")
        .enable_all()
        .build()
});

fn runtime() -> PyResult<&'static Runtime> {
    DISTRIBUTED_RT
        .as_ref()
        .map_err(|e| SqlError::new_err(format!("cannot start the SQL runtime: {e}")))
}

/// The Python exception for `error`, with its category in `kind`.
fn to_sql_err(py: Python<'_>, error: &AtomicSqlError) -> PyErr {
    let kind = error.kind();
    let message = error.to_string();
    let err = match kind {
        SqlErrorKind::MemoryLimit => SqlMemoryLimitError::new_err(message),
        SqlErrorKind::RowLimit => SqlRowLimitError::new_err(message),
        SqlErrorKind::Timeout => SqlTimeoutError::new_err(message),
        SqlErrorKind::DriverOnly => SqlDriverOnlyError::new_err(message),
        SqlErrorKind::Unsupported => SqlUnsupportedError::new_err(message),
        SqlErrorKind::NotAllowed => SqlNotAllowedError::new_err(message),
        SqlErrorKind::Cancelled => SqlCancelledError::new_err(message),
        SqlErrorKind::Stage => SqlStageError::new_err(message),
        SqlErrorKind::Distributed => SqlDistributedError::new_err(message),
        SqlErrorKind::ScriptUdf | SqlErrorKind::CodeShippingDisabled => {
            return crate::sql_script_udf::script_err(py, error);
        }
        SqlErrorKind::Sql | SqlErrorKind::Other => SqlError::new_err(message),
    };
    // An attribute that cannot be set must not mask the error itself.
    let _ = err.value(py).setattr("kind", kind.as_str());
    err
}

fn limits_from(
    memory_bytes: Option<u64>,
    max_rows: Option<u64>,
    timeout_ms: Option<u64>,
) -> PyResult<QueryLimits> {
    let positive = |value: Option<u64>, name: &str| match value {
        Some(0) => Err(PyValueError::new_err(format!(
            "{name} must be a positive integer"
        ))),
        Some(v) => usize::try_from(v)
            .map(Some)
            .map_err(|_| PyValueError::new_err(format!("{name} is too large"))),
        None => Ok(None),
    };
    let mut limits = QueryLimits::default();
    if let Some(bytes) = positive(memory_bytes, "memory_bytes")? {
        limits = limits.with_memory_bytes(bytes);
    }
    if let Some(rows) = positive(max_rows, "max_rows")? {
        limits = limits.with_max_rows(rows);
    }
    if let Some(ms) = timeout_ms {
        if ms == 0 {
            return Err(PyValueError::new_err(
                "timeout_ms must be a positive integer",
            ));
        }
        limits = limits.with_timeout(Duration::from_millis(ms));
    }
    Ok(limits)
}

fn to_py_result<'py>(py: Python<'py>, query: &DistributedQuery) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    let schema = PyList::empty(py);
    for field in query.schema.fields() {
        schema.append((field.name().clone(), field.data_type().to_string()))?;
    }
    result.set_item("schema", schema)?;
    result.set_item("rows", batches_to_py_list(py, &query.batches)?)?;
    result.set_item("row_count", query.num_rows())?;
    result.set_item(
        "placement",
        match query.placement {
            Placement::Workers => "workers",
            Placement::Driver => "driver",
        },
    )?;
    result.set_item("plan", &query.plan)?;
    let stages = PyList::empty(py);
    for stage in &query.stages {
        let entry = PyDict::new(py);
        entry.set_item("stage_id", stage.stage_id)?;
        entry.set_item("task_count", stage.task_count)?;
        entry.set_item("dispatched", stage.dispatched)?;
        entry.set_item("reruns", stage.reruns)?;
        entry.set_item("workers", &stage.workers)?;
        entry.set_item("bytes_to_driver", stage.bytes_to_driver)?;
        stages.append(entry)?;
    }
    result.set_item("stages", stages)?;
    Ok(result)
}

#[pymethods]
impl PySqlContext {
    /// Run a read-only query as stages of tasks on the workers of the `Context` this SQL
    /// context was built with.
    ///
    /// Scans read their own files on the workers (every worker must open the same paths),
    /// partial aggregates and joins run there, and only the final stage's rows return. Without
    /// workers the staged plan runs in this process (`placement == "driver"`). Tables registered
    /// from an RDD live in driver memory, so a query that reads one raises `SqlDriverOnlyError`.
    ///
    /// Statements get the same read-only check as every untrusted query: DDL, DML,
    /// `COPY ... TO` and session statements raise `SqlNotAllowedError`.
    ///
    /// Returns a dict: `rows` (the list of dicts `sql(...).collect()` returns), `schema`
    /// (`[(name, type)]`), `row_count`, `placement`, `plan` (the stage plan text) and `stages`
    /// (a dict of `stage_id`, `task_count`, `dispatched`, `reruns`, `workers`, `bytes_to_driver`
    /// per stage; empty when `placement == "driver"`).
    ///
    /// Raises a subclass of `SqlError`, each with a `kind` attribute: `memory_limit`,
    /// `row_limit`, `timeout`, `driver_only`, `unsupported`, `not_allowed`, `cancelled`, `stage`
    /// or `distributed`; any other failure is a plain `SqlError`.
    ///
    /// ```python
    /// result = ctx.sql_distributed("SELECT k, SUM(v) FROM t GROUP BY k", max_rows=1000)
    /// result["rows"], result["stages"]
    /// ```
    #[pyo3(signature = (query, *, memory_bytes=None, max_rows=None, timeout_ms=None))]
    pub fn sql_distributed<'py>(
        &self,
        py: Python<'py>,
        query: &str,
        memory_bytes: Option<u64>,
        max_rows: Option<u64>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let limits = limits_from(memory_bytes, max_rows, timeout_ms)?;
        let context = self.inner.clone();
        let runtime = runtime()?;
        let outcome = py.detach(|| {
            runtime.block_on(context.sql_distributed_with(query, &limits, read_only_options()))
        });
        match outcome {
            Ok(result) => to_py_result(py, &result),
            Err(error) => Err(to_sql_err(py, &error)),
        }
    }

    /// Describe how a read-only query splits into distributed stages: each stage's id, task
    /// count, inputs, output partitioning and plan, as text. Nothing is executed.
    pub fn explain_stages(&self, py: Python<'_>, query: &str) -> PyResult<String> {
        let context = self.inner.clone();
        let runtime = runtime()?;
        py.detach(|| runtime.block_on(context.explain_stages_with(query, read_only_options())))
            .map_err(|error| to_sql_err(py, &error))
    }
}

/// Registers the exception classes on the module.
pub(crate) fn add_exceptions(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add("SqlError", py.get_type::<SqlError>())?;
    module.add("SqlMemoryLimitError", py.get_type::<SqlMemoryLimitError>())?;
    module.add("SqlRowLimitError", py.get_type::<SqlRowLimitError>())?;
    module.add("SqlTimeoutError", py.get_type::<SqlTimeoutError>())?;
    module.add("SqlDriverOnlyError", py.get_type::<SqlDriverOnlyError>())?;
    module.add("SqlUnsupportedError", py.get_type::<SqlUnsupportedError>())?;
    module.add("SqlNotAllowedError", py.get_type::<SqlNotAllowedError>())?;
    module.add("SqlCancelledError", py.get_type::<SqlCancelledError>())?;
    module.add("SqlStageError", py.get_type::<SqlStageError>())?;
    module.add("SqlDistributedError", py.get_type::<SqlDistributedError>())?;
    Ok(())
}
