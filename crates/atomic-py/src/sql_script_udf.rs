//! Script UDFs on `SqlContext`: scalar functions written in Python or JavaScript, shipped as
//! source and evaluated in the engine's sandbox.
//!
//! Python runs in a hardened subprocess, so the GIL is released while a function runs. This
//! wheel does not embed V8: registering a JavaScript UDF fails with kind `unavailable`, and a
//! plan that reaches a JavaScript UDF is refused the same way. Use the Node binding for those.

use atomic_compute::sandbox::SandboxLimits;
use atomic_sql::script_udf::{Language, ScriptUdfSpec, parse_type, type_name};
use atomic_sql::{AtomicSqlError, ScriptUdfError};
use datafusion::logical_expr::Volatility;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::sql::PySqlContext;
use crate::sql_distributed::SqlError;

pyo3::create_exception!(
    atomic_compute,
    SqlScriptUdfError,
    SqlError,
    "A script UDF was rejected or failed. `kind` is `script_udf`; `script_kind` is the sandbox \
     tag (`syntax`, `rejected`, `runtime`, `timeout`, `memory_limit`, `bad_value`, ...); `line`, \
     `column` and `row_index` are set where known."
);
pyo3::create_exception!(
    atomic_compute,
    SqlCodeShippingError,
    SqlError,
    "A worker refused a plan with a script UDF because code shipping is not enabled on it. \
     `kind` is `code_shipping_disabled`; `script_kind` says whether the gate is off \
     (`code_shipping_disabled`) or the token is missing (`code_shipping_no_token`)."
);

/// The Python exception for a script UDF failure, with `kind` and the location attributes.
pub(crate) fn script_err(py: Python<'_>, error: &AtomicSqlError) -> PyErr {
    let message = error.to_string();
    let kind = error.kind().as_str();
    let err = if kind == "code_shipping_disabled" {
        SqlCodeShippingError::new_err(message)
    } else {
        SqlScriptUdfError::new_err(message)
    };
    let (line, column, row) = error.script_location();
    let value = err.value(py);
    // An attribute that cannot be set must not mask the error itself.
    let _ = value.setattr("kind", kind);
    let _ = value.setattr("script_kind", error.script_kind());
    let _ = value.setattr("line", line);
    let _ = value.setattr("column", column);
    let _ = value.setattr("row_index", row);
    err
}

fn bad_declaration(py: Python<'_>, name: &str, error: ScriptUdfError) -> PyErr {
    let _ = name;
    script_err(py, &AtomicSqlError::from(error))
}

/// The sandbox limits a caller asked for; fields it leaves out keep the engine defaults.
fn limits_from(py: Python<'_>, json: Option<&str>) -> PyResult<SandboxLimits> {
    let Some(json) = json else {
        return Ok(SandboxLimits::default());
    };
    SandboxLimits::from_json(SandboxLimits::default(), json).map_err(|e| {
        bad_declaration(
            py,
            "limits",
            ScriptUdfError::invalid(
                "limits",
                format!("limits_json is not a valid limits object: {e}"),
            ),
        )
    })
}

fn spec_from(
    name: &str,
    language: &str,
    source: &str,
    arg_types: &[String],
    return_type: &str,
    volatility: &str,
) -> Result<ScriptUdfSpec, ScriptUdfError> {
    let language: Language =
        language
            .parse()
            .map_err(|e: atomic_compute::sandbox::SandboxError| {
                ScriptUdfError::invalid(name, e.to_string())
            })?;
    let volatility = match volatility.to_ascii_lowercase().as_str() {
        "immutable" => Volatility::Immutable,
        "stable" => Volatility::Stable,
        "volatile" => Volatility::Volatile,
        other => {
            return Err(ScriptUdfError::invalid(
                name,
                format!("unknown volatility `{other}`; expected immutable, stable or volatile"),
            ));
        }
    };
    Ok(ScriptUdfSpec {
        name: name.to_string(),
        language,
        source: source.to_string(),
        arg_types: arg_types
            .iter()
            .map(|t| parse_type(t))
            .collect::<Result<_, _>>()?,
        return_type: parse_type(return_type)?,
        volatility,
    })
}

#[pymethods]
impl PySqlContext {
    /// Register a scalar UDF written in Python or JavaScript, so SQL run through this context
    /// (`sql`, `sql_distributed`) can call it by name. Returns the registered signature as a
    /// dict (`name`, `language`, `arg_types`, `return_type`).
    ///
    /// The source is validated in the sandbox first: size, syntax and, for Python, the import
    /// allowlist. The function is then evaluated once per Arrow batch in the sandbox, with the
    /// sandbox limits and an audit record per batch. Arguments arrive positionally
    /// (`lambda a, b: a + b`, or a `def fn(a, b)`); SQL `NULL` is `None`. Type names:
    /// `boolean`, `int8`..`int64`, `uint8`..`uint64`, `float32`, `float64`, `utf8`,
    /// `large_utf8`, `binary` and `large_binary` (base64 strings), `date32` and
    /// `timestamp(us[, tz])` (ISO-8601 strings), `decimal(p, s)` (decimal strings).
    ///
    /// In `sql_distributed` the plan carries the source, and a worker runs it only when
    /// `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token are set on it; otherwise the query
    /// raises `SqlCodeShippingError`. Registering a name again replaces the function.
    ///
    /// Raises `SqlScriptUdfError` (with `kind`, and `line` and `column` where known).
    ///
    /// `limits_json` is an optional JSON object `{timeoutMs, heapMb, maxOutputBytes,
    /// maxSourceBytes}` (any subset) that lowers the sandbox limits for this function.
    #[pyo3(signature = (name, language, source, arg_types, return_type, *, volatility="immutable", limits_json=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the Python keyword signature"
    )]
    pub fn register_script_udf<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        language: &str,
        source: &str,
        arg_types: Vec<String>,
        return_type: &str,
        volatility: &str,
        limits_json: Option<&str>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let limits = limits_from(py, limits_json)?;
        let spec = spec_from(name, language, source, &arg_types, return_type, volatility)
            .map_err(|e| bad_declaration(py, name, e))?;
        let signature = PyDict::new(py);
        signature.set_item("name", &spec.name)?;
        signature.set_item("language", spec.language.as_str())?;
        let names = |types: &[datafusion::arrow::datatypes::DataType]| {
            types
                .iter()
                .map(|t| type_name(t).map_err(|e| bad_declaration(py, name, e)))
                .collect::<PyResult<Vec<_>>>()
        };
        signature.set_item("arg_types", names(&spec.arg_types)?)?;
        signature.set_item(
            "return_type",
            names(std::slice::from_ref(&spec.return_type))?.remove(0),
        )?;
        let context = self.inner.clone();
        py.detach(|| context.register_script_udf_with(spec, &limits))
            .map_err(|error| script_err(py, &error))?;
        Ok(signature)
    }

    /// Run a declared script UDF on sample rows and return the JSON array of what it returned
    /// (a string), each result checked against the declared return type. `rows_json` is a JSON
    /// array of argument arrays, one per row. Nothing is registered or stored.
    ///
    /// Raises `SqlScriptUdfError` with `script_kind` and, for a failing row, `row_index`.
    #[pyo3(signature = (name, language, source, arg_types, return_type, rows_json, *, volatility="immutable", limits_json=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the Python keyword signature"
    )]
    pub fn dry_run_script_udf(
        &self,
        py: Python<'_>,
        name: &str,
        language: &str,
        source: &str,
        arg_types: Vec<String>,
        return_type: &str,
        rows_json: &str,
        volatility: &str,
        limits_json: Option<&str>,
    ) -> PyResult<String> {
        let limits = limits_from(py, limits_json)?;
        let spec = spec_from(name, language, source, &arg_types, return_type, volatility)
            .map_err(|e| bad_declaration(py, name, e))?;
        let rows: Vec<Vec<serde_json::Value>> = serde_json::from_str(rows_json).map_err(|e| {
            PyException::new_err(format!(
                "rows_json must be a JSON array of argument arrays: {e}"
            ))
        })?;
        let context = self.inner.clone();
        let values = py
            .detach(|| context.dry_run_script_udf_with(spec, &rows, &limits))
            .map_err(|error| script_err(py, &error))?;
        serde_json::to_string(&values).map_err(|e| PyException::new_err(e.to_string()))
    }
}

/// Registers the exception classes on the module.
pub(crate) fn add_exceptions(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add("SqlScriptUdfError", py.get_type::<SqlScriptUdfError>())?;
    module.add(
        "SqlCodeShippingError",
        py.get_type::<SqlCodeShippingError>(),
    )?;
    Ok(())
}
