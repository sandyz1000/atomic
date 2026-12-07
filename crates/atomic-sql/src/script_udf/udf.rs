use std::hash::{Hash, Hasher};

use atomic_compute::sandbox::{SandboxError, SandboxLimits, SandboxOp, SandboxRunner};
use datafusion::arrow::array::{ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use tokio::runtime::{Handle, RuntimeFlavor};

use super::ScriptUdfSpec;
use super::convert::{arguments_json, results_array};
use super::error::ScriptUdfError;

/// A scalar UDF whose body is Python or JavaScript source, evaluated in the sandbox.
///
/// Equality and hashing cover the spec only; the limits are a property of the process that
/// evaluates, not of the function.
#[derive(Debug)]
pub struct ScriptScalarUdf {
    spec: ScriptUdfSpec,
    signature: Signature,
    limits: SandboxLimits,
    runner: SandboxRunner,
}

impl PartialEq for ScriptScalarUdf {
    fn eq(&self, other: &Self) -> bool {
        self.spec == other.spec
    }
}

impl Eq for ScriptScalarUdf {}

impl Hash for ScriptScalarUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.spec.hash(state);
    }
}

impl ScriptScalarUdf {
    /// Build the UDF after checking the declaration. Nothing runs yet.
    pub fn new(spec: ScriptUdfSpec, limits: SandboxLimits) -> Result<Self, ScriptUdfError> {
        spec.check()?;
        if spec.source.len() > limits.max_source_bytes {
            return Err(ScriptUdfError::Sandbox {
                name: spec.name.clone(),
                source: Box::new(SandboxError::SourceTooLarge {
                    len: spec.source.len(),
                    max: limits.max_source_bytes,
                }),
            });
        }
        let signature = Signature::exact(spec.arg_types.clone(), spec.volatility);
        Ok(Self {
            spec,
            signature,
            limits,
            runner: SandboxRunner::new(),
        })
    }

    pub fn spec(&self) -> &ScriptUdfSpec {
        &self.spec
    }

    pub fn limits(&self) -> &SandboxLimits {
        &self.limits
    }

    /// Check that the source compiles to a function, in the sandbox, without calling it.
    pub fn validate(&self) -> Result<(), ScriptUdfError> {
        self.runner
            .validate(self.spec.language, &self.spec.source, &self.limits)
            .map_err(|source| self.sandbox_error(source))
    }

    /// Run the function on `rows` (each an array of argument values) and return what it
    /// returned, after both directions are checked against the declared types. A dry run: it
    /// shows what a query would compute, without a table.
    pub fn dry_run(
        &self,
        rows: &[Vec<serde_json::Value>],
    ) -> Result<Vec<serde_json::Value>, ScriptUdfError> {
        let name = &self.spec.name;
        let language = self.spec.language;
        let mut columns = Vec::with_capacity(self.spec.arg_types.len());
        for (position, data_type) in self.spec.arg_types.iter().enumerate() {
            let values = rows
                .iter()
                .enumerate()
                .map(|(row, args)| {
                    args.get(position)
                        .cloned()
                        .ok_or_else(|| ScriptUdfError::Value {
                            name: name.clone(),
                            row,
                            reason: format!("expected {} arguments", self.spec.arg_types.len()),
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            columns.push(results_array(name, language, &values, data_type)?);
        }
        let rows_json = arguments_json(name, language, &columns, rows.len())?;
        let output = blocking(|| {
            self.runner.run(
                language,
                SandboxOp::Apply,
                &self.spec.source,
                &rows_json,
                &self.limits,
            )
        })
        .map_err(|source| self.sandbox_error(source))?;
        let values: Vec<serde_json::Value> =
            serde_json::from_str(&output.rows_json).map_err(|e| ScriptUdfError::BadResult {
                name: name.clone(),
                reason: format!("the function's output is not a JSON array: {e}"),
            })?;
        results_array(name, language, &values, &self.spec.return_type)?;
        Ok(values)
    }

    /// Wrap as a DataFusion function.
    pub fn into_udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(self)
    }

    /// Evaluate one batch: the function is called once per row inside one sandbox job.
    pub fn evaluate(&self, columns: &[ArrayRef], rows: usize) -> Result<ArrayRef, ScriptUdfError> {
        let name = &self.spec.name;
        if rows == 0 {
            return Ok(new_empty_array(&self.spec.return_type));
        }
        let language = self.spec.language;
        let rows_json = arguments_json(name, language, columns, rows)?;
        let output = blocking(|| {
            self.runner.run(
                language,
                SandboxOp::Apply,
                &self.spec.source,
                &rows_json,
                &self.limits,
            )
        })
        .map_err(|source| self.sandbox_error(source))?;
        drop(rows_json);
        let values: Vec<serde_json::Value> =
            serde_json::from_str(&output.rows_json).map_err(|e| ScriptUdfError::BadResult {
                name: name.clone(),
                reason: format!("the function's output is not a JSON array: {e}"),
            })?;
        if values.len() != rows {
            return Err(ScriptUdfError::BadResult {
                name: name.clone(),
                reason: format!("expected {rows} results, got {}", values.len()),
            });
        }
        results_array(name, language, &values, &self.spec.return_type)
    }

    fn sandbox_error(&self, source: SandboxError) -> ScriptUdfError {
        ScriptUdfError::Sandbox {
            name: self.spec.name.clone(),
            source: Box::new(source),
        }
    }
}

/// The sandbox call blocks until the function finishes; on a multi-threaded runtime the worker
/// thread is handed back to the scheduler meanwhile.
fn blocking<T>(work: impl FnOnce() -> T) -> T {
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(work)
        }
        _ => work(),
    }
}

impl ScalarUDFImpl for ScriptScalarUdf {
    fn name(&self) -> &str {
        &self.spec.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.spec.return_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let columns = args
            .args
            .iter()
            .map(|argument| argument.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        self.evaluate(&columns, rows)
            .map(ColumnarValue::Array)
            .map_err(|error| DataFusionError::External(Box::new(error)))
    }
}
