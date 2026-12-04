use std::time::Instant;

use serde::de::{DeserializeSeed, IgnoredAny, SeqAccess, Visitor};
use serde_json::value::RawValue;

use super::audit::{AuditEntry, AuditLog, AuditOrigin};
use super::reply::Reply;
use super::{
    Language, SandboxError, SandboxLimits, SandboxOp, SandboxOutput, SandboxResult, py_subprocess,
};

/// Default number of rows a dry run executes.
pub const DEFAULT_DRY_RUN_ROWS: usize = 100;

/// Runs agent-written JavaScript or Python over rows of JSON, under the code-execution
/// policy: a fresh V8 isolate per JS job, a hardened subprocess per Python job, resource
/// limits, typed errors and an audit record per execution.
///
/// This is the same machinery workers use for shipped steps, so there is one implementation
/// of the limits. Use it wherever untrusted code must not run inside the calling process (for
/// example the MCP server's local mode).
///
/// The runner is cheap to construct and holds no per-job state; share one freely.
#[derive(Debug, Clone, Default)]
pub struct SandboxRunner {
    audit: AuditLog,
}

impl SandboxRunner {
    /// A runner whose audit log is `ATOMIC_AUDIT_LOG` (disabled when unset).
    pub fn new() -> Self {
        Self {
            audit: AuditLog::from_env(),
        }
    }

    pub fn with_audit(mut self, audit: AuditLog) -> Self {
        self.audit = audit;
        self
    }

    /// Apply `source` as `op` to every row of `rows_json` (a JSON array).
    ///
    /// `source` is a single function: a JavaScript function expression such as `x => x * 2`, or
    /// a Python lambda or `def` (named `fn`, otherwise the last `def`). The function sees only
    /// the row (and, for `reduce`, the accumulator); it has no handle to anything else. Return
    /// values are validated against `op` and never coerced: a `filter` that returns a string
    /// is a [`SandboxError::WrongReturnType`].
    pub fn run(
        &self,
        language: Language,
        op: SandboxOp,
        source: &str,
        rows_json: &str,
        limits: &SandboxLimits,
    ) -> SandboxResult<SandboxOutput> {
        self.execute("run", language, op, source, rows_json, limits)
    }

    /// Run on the first `sample_rows` rows (default [`DEFAULT_DRY_RUN_ROWS`]) in the same
    /// sandbox, so a faulty function fails in milliseconds with a located error instead of
    /// costing a cluster job.
    pub fn dry_run(
        &self,
        language: Language,
        op: SandboxOp,
        source: &str,
        rows_json: &str,
        sample_rows: Option<usize>,
        limits: &SandboxLimits,
    ) -> SandboxResult<SandboxOutput> {
        let sample = take_first_rows(rows_json, sample_rows.unwrap_or(DEFAULT_DRY_RUN_ROWS))?;
        self.execute("dry_run", language, op, source, &sample, limits)
    }

    /// Check `source` without running it on data: size limit, syntax, and for Python the
    /// import allowlist. The function body is not executed, though the module-level code of
    /// the source is (a lambda or `def` has none worth running).
    pub fn validate(
        &self,
        language: Language,
        source: &str,
        limits: &SandboxLimits,
    ) -> SandboxResult<()> {
        let started = Instant::now();
        let result = match language {
            Language::Python => {
                py_subprocess::run_job(py_subprocess::PyJob::Validate { source }, limits)
                    .map(|_| ())
            }
            Language::JavaScript => check_js_syntax(source, limits),
        };
        self.record(
            "validate",
            language,
            None,
            source,
            None,
            started.elapsed(),
            &result,
        );
        result
    }

    fn execute(
        &self,
        mode: &str,
        language: Language,
        op: SandboxOp,
        source: &str,
        rows_json: &str,
        limits: &SandboxLimits,
    ) -> SandboxResult<SandboxOutput> {
        let started = Instant::now();
        let result = check_rows(rows_json)
            .and_then(|()| dispatch(language, op, source, rows_json, limits))
            .map(|reply| SandboxOutput {
                rows_json: reply.body,
                rows_in: reply.rows_in,
                rows_out: reply.rows_out,
                duration: started.elapsed(),
            });
        let input_rows = result.as_ref().ok().map(|o| o.rows_in);
        self.record(
            mode,
            language,
            Some(op),
            source,
            input_rows,
            started.elapsed(),
            &result,
        );
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn record<T>(
        &self,
        mode: &str,
        language: Language,
        op: Option<SandboxOp>,
        source: &str,
        input_rows: Option<usize>,
        duration: std::time::Duration,
        result: &SandboxResult<T>,
    ) {
        self.audit.record(&AuditEntry {
            origin: AuditOrigin::Sandbox,
            mode,
            language: language.as_str(),
            op: op.map(SandboxOp::as_str),
            source,
            source_sha256_of: None,
            input_rows,
            duration,
            outcome: match result {
                Ok(_) => "ok",
                Err(e) => e.kind(),
            },
        });
    }
}

fn dispatch(
    language: Language,
    op: SandboxOp,
    source: &str,
    rows_json: &str,
    limits: &SandboxLimits,
) -> SandboxResult<Reply> {
    match language {
        Language::Python => py_subprocess::run_job(
            py_subprocess::PyJob::Op {
                op,
                source,
                rows_json,
            },
            limits,
        ),
        Language::JavaScript => run_js(op, source, rows_json, limits),
    }
}

crate::cfg_js! {
    fn run_js(
        op: SandboxOp,
        source: &str,
        rows_json: &str,
        limits: &SandboxLimits,
    ) -> SandboxResult<Reply> {
        super::js_isolate::run_job(
            super::js_isolate::JsJob::Op { op, source, rows_json },
            limits,
        )
    }

    fn check_js_syntax(source: &str, limits: &SandboxLimits) -> SandboxResult<()> {
        super::js_isolate::check_syntax(source, limits)
    }
}

crate::cfg_not_js! {
    fn run_js(
        _op: SandboxOp,
        _source: &str,
        _rows_json: &str,
        _limits: &SandboxLimits,
    ) -> SandboxResult<Reply> {
        Err(js_unavailable())
    }

    fn check_js_syntax(_source: &str, _limits: &SandboxLimits) -> SandboxResult<()> {
        Err(js_unavailable())
    }

    fn js_unavailable() -> SandboxError {
        SandboxError::Unavailable {
            language: "js".into(),
            reason: "this build does not include the V8 runtime (`js` feature)".into(),
        }
    }
}

/// Reject input that is not a well-formed JSON array before any code sees it.
fn check_rows(rows_json: &str) -> SandboxResult<()> {
    if !rows_json.trim_start().starts_with('[') {
        return Err(SandboxError::InvalidInput(
            "rows must be a JSON array".into(),
        ));
    }
    serde_json::from_str::<IgnoredAny>(rows_json)
        .map(|_| ())
        .map_err(|e| SandboxError::InvalidInput(format!("rows are not valid JSON: {e}")))
}

/// The first `n` elements of a JSON array, re-serialized as a JSON array, without building
/// a value for the rest.
fn take_first_rows(rows_json: &str, n: usize) -> SandboxResult<String> {
    struct FirstN(usize);

    impl<'de> Visitor<'de> for FirstN {
        type Value = Vec<Box<RawValue>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON array")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut kept = Vec::with_capacity(self.0.min(1024));
            while kept.len() < self.0 {
                match seq.next_element::<Box<RawValue>>()? {
                    Some(row) => kept.push(row),
                    None => return Ok(kept),
                }
            }
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(kept)
        }
    }

    struct Seed(usize);

    impl<'de> DeserializeSeed<'de> for Seed {
        type Value = Vec<Box<RawValue>>;

        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_seq(FirstN(self.0))
        }
    }

    let mut de = serde_json::Deserializer::from_str(rows_json);
    let rows = DeserializeSeed::deserialize(Seed(n), &mut de)
        .map_err(|e| SandboxError::InvalidInput(format!("rows are not a JSON array: {e}")))?;
    serde_json::to_string(&rows).map_err(|e| SandboxError::Internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_first_rows() {
        let sample = take_first_rows(r#"[1, {"a": [2]}, "x", 4]"#, 2).unwrap();
        assert_eq!(sample, r#"[1,{"a": [2]}]"#);
    }

    #[test]
    fn test_first_rows_short() {
        assert_eq!(take_first_rows("[1,2]", 10).unwrap(), "[1,2]");
    }

    #[test]
    fn test_not_array() {
        assert!(take_first_rows("{}", 5).is_err());
    }
}
