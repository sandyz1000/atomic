//! Scalar UDFs written in Python or JavaScript and shipped as source inside the plan.
//!
//! Unlike a UDF registered with `register_scalar_udf!`, a script UDF is data: the plan carries
//! its language, source and signature (a tagged reference, see [`wire`]), and the worker rebuilds
//! a [`ScriptScalarUdf`] from them. It is therefore not part of the registry fingerprint.
//!
//! The function runs in the same sandbox as agent code (`atomic_compute::sandbox`): a fresh V8
//! isolate per call for JavaScript, a hardened subprocess per call for Python, with the sandbox
//! limits (timeout, memory, output size, source size) and an audit record per batch. One call
//! evaluates a whole Arrow batch, so the batch size of the session is the knob that trades call
//! overhead against per-call memory.
//!
//! Function contract, per language. Every row's argument values are passed positionally:
//!
//! - JavaScript: one function expression, `(a, b) => a + b` or `function (a, b) { return a + b; }`.
//!   There are no globals (no `require`, `process`, `fetch`, timers or async).
//! - Python: a lambda (`lambda a, b: a + b`), or source defining `def fn(a, b): ...` (named `fn`,
//!   otherwise the last `def`). Imports are limited to the sandbox allowlist.
//!
//! SQL `NULL` arrives as `null` / `None`; return `null` / `None` for a null result. The
//! argument and result type mapping is in [`convert`].

mod convert;
mod error;
mod types;
mod udf;
pub mod wire;

use atomic_compute::runtimes::code_policy::check_code_shipping;
pub use atomic_compute::sandbox::Language;
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::Volatility;

pub use error::{ScriptUdfError, kind_in_message};
pub use types::{parse_type, type_name};
pub use udf::ScriptScalarUdf;

/// Longest script UDF name.
pub const MAX_NAME_LEN: usize = 64;

/// Most arguments a script UDF may take.
pub const MAX_ARGS: usize = 16;

/// A script UDF: what to run and the SQL signature to expose it under.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScriptUdfSpec {
    /// SQL name: lowercase letters, digits and underscores, starting with a letter or underscore.
    pub name: String,
    pub language: Language,
    /// The function's source text; see the [module docs](self) for the per-language contract.
    pub source: String,
    /// Declared argument types, at least one. Only the scalar types in [`types`] are accepted.
    pub arg_types: Vec<DataType>,
    pub return_type: DataType,
    pub volatility: Volatility,
}

impl ScriptUdfSpec {
    /// Check the declaration without running anything: name, arity and types.
    pub fn check(&self) -> Result<(), ScriptUdfError> {
        let invalid = |reason: &str| ScriptUdfError::invalid(&self.name, reason);
        let valid_name = !self.name.is_empty()
            && self.name.len() <= MAX_NAME_LEN
            && self
                .name
                .starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
            && self
                .name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !valid_name {
            return Err(invalid(
                "the name must be 1-64 characters: lowercase letters, digits and underscores, \
                 not starting with a digit",
            ));
        }
        if self.source.trim().is_empty() {
            return Err(invalid("the source is empty"));
        }
        if self.arg_types.is_empty() || self.arg_types.len() > MAX_ARGS {
            return Err(invalid("a script UDF takes between 1 and 16 arguments"));
        }
        for data_type in self.arg_types.iter().chain([&self.return_type]) {
            type_name(data_type)?;
        }
        Ok(())
    }
}

/// Whether a process that decodes a script UDF reference must pass the code-shipping gate.
///
/// A worker decodes plans under [`ScriptPolicy::Gated`]: shipped code runs only when
/// `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token are set, and otherwise decoding fails with
/// the typed `code_shipping_disabled` (or `code_shipping_no_token`) error. In-process execution,
/// where the driver evaluates through the sandbox itself, is [`ScriptPolicy::Open`]: the sandbox
/// limits still apply.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScriptPolicy {
    #[default]
    Open,
    Gated,
}

impl ScriptPolicy {
    pub fn check(self) -> Result<(), ScriptUdfError> {
        match self {
            Self::Open => Ok(()),
            Self::Gated => check_code_shipping().map_err(ScriptUdfError::from),
        }
    }
}
