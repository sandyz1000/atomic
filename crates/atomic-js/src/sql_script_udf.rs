//! Script UDFs on `SqlContext`: scalar functions written in JavaScript or Python, shipped as
//! source and evaluated in the engine's sandbox.
//!
//! Registration validates the source in the sandbox, so it runs on the libuv thread pool and
//! never blocks the event loop; a failure rejects with `kind` and, where the sandbox knows
//! them, `line`, `column` and `rowIndex`.

use std::sync::Arc;

use atomic_compute::sandbox::SandboxLimits;
use atomic_sql::context::AtomicSqlContext;
use atomic_sql::script_udf::{Language, ScriptUdfSpec, parse_type, type_name};
use atomic_sql::{AtomicSqlError, ScriptUdfError};
use datafusion::logical_expr::Volatility;
use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::sql::JsSqlContext;

/// A script UDF to register; see `SqlContext.registerScriptUdf`.
#[napi(object)]
pub struct ScriptUdfDeclaration {
    /// SQL name: lowercase letters, digits and underscores, at most 64 characters.
    pub name: String,
    /// `"js"` or `"python"`.
    pub language: String,
    /// One function. JavaScript: `(a, b) => a + b` or `function (a, b) { ... }`. Python: a
    /// lambda, or source that defines `def fn(a, b): ...` (else the last `def`).
    pub source: String,
    /// One type name per argument, at least one: `boolean`, `int8`..`int64`, `uint8`..`uint64`,
    /// `float32`, `float64`, `utf8`, `large_utf8`, `binary`, `large_binary`, `date32`,
    /// `timestamp(us)` or `timestamp(us, UTC)` (units `s`, `ms`, `us`, `ns`), `decimal(10, 2)`.
    pub arg_types: Vec<String>,
    /// The return type, from the same list.
    pub return_type: String,
    /// `"immutable"` (default), `"stable"` or `"volatile"`.
    pub volatility: Option<String>,
}

/// The signature a script UDF was registered with, with canonical type names.
#[napi(object)]
pub struct ScriptUdfInfo {
    pub name: String,
    pub language: String,
    pub arg_types: Vec<String>,
    pub return_type: String,
}

fn spec_from(
    declaration: ScriptUdfDeclaration,
) -> std::result::Result<ScriptUdfSpec, ScriptUdfError> {
    let name = declaration.name.clone();
    let language: Language =
        declaration
            .language
            .parse()
            .map_err(|e: atomic_compute::sandbox::SandboxError| {
                ScriptUdfError::invalid(&name, e.to_string())
            })?;
    let volatility = match declaration
        .volatility
        .as_deref()
        .unwrap_or("immutable")
        .to_ascii_lowercase()
        .as_str()
    {
        "immutable" => Volatility::Immutable,
        "stable" => Volatility::Stable,
        "volatile" => Volatility::Volatile,
        other => {
            return Err(ScriptUdfError::invalid(
                &name,
                format!("unknown volatility `{other}`; expected immutable, stable or volatile"),
            ));
        }
    };
    Ok(ScriptUdfSpec {
        name: declaration.name,
        language,
        source: declaration.source,
        arg_types: declaration
            .arg_types
            .iter()
            .map(|t| parse_type(t))
            .collect::<std::result::Result<_, _>>()?,
        return_type: parse_type(&declaration.return_type)?,
        volatility,
    })
}

fn info_of(spec: &ScriptUdfSpec) -> std::result::Result<ScriptUdfInfo, ScriptUdfError> {
    Ok(ScriptUdfInfo {
        name: spec.name.clone(),
        language: spec.language.as_str().to_string(),
        arg_types: spec
            .arg_types
            .iter()
            .map(type_name)
            .collect::<std::result::Result<_, _>>()?,
        return_type: type_name(&spec.return_type)?,
    })
}

/// The sandbox limits a caller asked for; fields it leaves out keep the engine defaults.
fn limits_from(json: Option<&str>) -> std::result::Result<SandboxLimits, AtomicSqlError> {
    let Some(json) = json else {
        return Ok(SandboxLimits::default());
    };
    SandboxLimits::from_json(SandboxLimits::default(), json).map_err(|e| {
        AtomicSqlError::from(ScriptUdfError::invalid(
            "limits",
            format!("limitsJson is not a valid limits object: {e}"),
        ))
    })
}

/// What a rejected call carries onto the JavaScript `Error`: `kind` is the category
/// (`script_udf` or `code_shipping_disabled`), `scriptKind` the specific tag.
struct Failure {
    kind: String,
    script_kind: Option<String>,
    line: Option<u32>,
    column: Option<u32>,
    row_index: Option<u32>,
}

impl Failure {
    fn of(error: &AtomicSqlError) -> Self {
        let (line, column, row) = error.script_location();
        Self {
            kind: error.kind().as_str().to_string(),
            script_kind: error.script_kind().map(str::to_string),
            line,
            column,
            row_index: row.and_then(|r| u32::try_from(r).ok()),
        }
    }
}

fn reject_with(env: Env, err: Error, failure: Option<&Failure>) -> Result<Error> {
    let Some(failure) = failure else {
        return Ok(err);
    };
    let mut error = env.create_error(err)?;
    error.set("kind", failure.kind.as_str())?;
    error.set(
        "code",
        format!("ATOMIC_SQL_{}", failure.kind.to_ascii_uppercase()),
    )?;
    if let Some(tag) = &failure.script_kind {
        error.set("scriptKind", tag.as_str())?;
    }
    if let Some(line) = failure.line {
        error.set("line", line)?;
    }
    if let Some(column) = failure.column {
        error.set("column", column)?;
    }
    if let Some(row) = failure.row_index {
        error.set("rowIndex", row)?;
    }
    Ok(Error::from(error.into_unknown(&env)?))
}

/// Registers one script UDF on the libuv thread pool.
pub struct RegisterScriptUdfTask {
    context: Arc<AtomicSqlContext>,
    declaration: Option<ScriptUdfDeclaration>,
    limits_json: Option<String>,
    failure: Option<Failure>,
}

impl Task for RegisterScriptUdfTask {
    type Output = ScriptUdfInfo;
    type JsValue = ScriptUdfInfo;

    fn compute(&mut self) -> Result<Self::Output> {
        let declaration = self
            .declaration
            .take()
            .ok_or_else(|| Error::from_reason("the task already ran"))?;
        let outcome = spec_from(declaration)
            .and_then(|spec| info_of(&spec).map(|info| (spec, info)))
            .map_err(AtomicSqlError::from)
            .and_then(|(spec, info)| {
                let limits = limits_from(self.limits_json.as_deref())?;
                self.context
                    .register_script_udf_with(spec, &limits)
                    .map(|()| info)
            });
        outcome.map_err(|error| {
            self.failure = Some(Failure::of(&error));
            Error::from_reason(error.to_string())
        })
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }

    fn reject(&mut self, env: Env, err: Error) -> Result<Self::JsValue> {
        Err(reject_with(env, err, self.failure.as_ref())?)
    }
}

/// Runs a declared script UDF on sample rows on the libuv thread pool.
pub struct DryRunScriptUdfTask {
    context: Arc<AtomicSqlContext>,
    declaration: Option<ScriptUdfDeclaration>,
    limits_json: Option<String>,
    rows_json: String,
    failure: Option<Failure>,
}

impl Task for DryRunScriptUdfTask {
    type Output = String;
    type JsValue = String;

    fn compute(&mut self) -> Result<Self::Output> {
        let rows: Vec<Vec<serde_json::Value>> =
            serde_json::from_str(&self.rows_json).map_err(|e| {
                Error::new(
                    Status::InvalidArg,
                    format!("rows must be a JSON array of argument arrays: {e}"),
                )
            })?;
        let declaration = self
            .declaration
            .take()
            .ok_or_else(|| Error::from_reason("the task already ran"))?;
        let outcome = spec_from(declaration)
            .map_err(AtomicSqlError::from)
            .and_then(|spec| {
                let limits = limits_from(self.limits_json.as_deref())?;
                self.context.dry_run_script_udf_with(spec, &rows, &limits)
            });
        match outcome {
            Ok(values) => {
                serde_json::to_string(&values).map_err(|e| Error::from_reason(e.to_string()))
            }
            Err(error) => {
                self.failure = Some(Failure::of(&error));
                Err(Error::from_reason(error.to_string()))
            }
        }
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }

    fn reject(&mut self, env: Env, err: Error) -> Result<Self::JsValue> {
        Err(reject_with(env, err, self.failure.as_ref())?)
    }
}

#[napi]
impl JsSqlContext {
    /// Register a scalar UDF written in JavaScript or Python, so SQL run through this context
    /// (`sql`, `queryReadOnly`, `sqlDistributed`) can call it by name.
    ///
    /// The source is validated in the sandbox first: size, syntax and, for Python, the import
    /// allowlist. The function is then evaluated once per Arrow batch in the sandbox (a fresh V8
    /// isolate or a hardened subprocess per call), under its limits and with an audit record per
    /// batch. In `sqlDistributed` the plan carries the source, and a worker runs it only when
    /// `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token are set on it; otherwise the query
    /// rejects with kind `code_shipping_disabled`. Registering a name again replaces the
    /// function.
    ///
    /// Arguments reach the function positionally: `(a, b) => ...` receives the row's first two
    /// columns. SQL `NULL` is `null`; return `null` for a NULL result. JSON mapping: integers and
    /// floats are numbers, `utf8` a string, `binary` a base64 string, `date32` and `timestamp`
    /// ISO-8601 strings, `decimal` a decimal string. 64-bit integers beyond 2^53 - 1 do not fit
    /// a JavaScript number and fail with kind `bad_value`.
    ///
    /// Resolves with the registered signature. A rejection carries `kind` (`script_udf`), the
    /// specific `scriptKind` (`syntax`, `rejected`, `source_too_large`, `unsupported_type`,
    /// `invalid_spec`, `unavailable`, ...), and `line` and `column` where the sandbox found them.
    ///
    /// @param declaration - The UDF's name, language, source and signature.
    /// @param limitsJson - Optional JSON `{timeoutMs, heapMb, maxOutputBytes, maxSourceBytes}`
    ///   (any subset) that lowers the sandbox limits for this function; it cannot raise them.
    #[napi(ts_return_type = "Promise<ScriptUdfInfo>")]
    pub fn register_script_udf(
        &self,
        declaration: ScriptUdfDeclaration,
        limits_json: Option<String>,
    ) -> AsyncTask<RegisterScriptUdfTask> {
        AsyncTask::new(RegisterScriptUdfTask {
            context: Arc::clone(&self.inner),
            declaration: Some(declaration),
            limits_json,
            failure: None,
        })
    }

    /// Run a declared script UDF on sample rows and resolve with the JSON array of what it
    /// returned, each result checked against the declared return type. Nothing is registered
    /// or stored, so an agent can try a function before it becomes callable from SQL.
    ///
    /// A rejection carries `kind` (`script_udf`), `scriptKind` (`runtime`, `timeout`,
    /// `bad_value`, ...) and `rowIndex`.
    ///
    /// @param declaration - The UDF's name, language, source and signature.
    /// @param rowsJson - A JSON array of argument arrays, one per sample row.
    /// @param limitsJson - Optional sandbox limits, as for `registerScriptUdf`.
    #[napi(ts_return_type = "Promise<string>")]
    pub fn dry_run_script_udf(
        &self,
        declaration: ScriptUdfDeclaration,
        rows_json: String,
        limits_json: Option<String>,
    ) -> AsyncTask<DryRunScriptUdfTask> {
        AsyncTask::new(DryRunScriptUdfTask {
            context: Arc::clone(&self.inner),
            declaration: Some(declaration),
            limits_json,
            rows_json,
            failure: None,
        })
    }
}
