use std::time::Instant;

use crate::error::{ComputeError, ComputeResult};
use crate::runtimes::Dispatcher;
use crate::runtimes::code_policy::{self, CodeShippingError};
use crate::sandbox::js_isolate::{JsJob, run_job};
use crate::sandbox::{AuditEntry, AuditLog, AuditOrigin, SandboxError, SandboxLimits};
use atomic_data::distributed::JsTaskPayload;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum JsTaskError {
    #[error("payload decode: {0}")]
    PayloadDecode(#[from] serde_json::Error),
    #[error("partition data is not valid UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("JS runtime error: {0}")]
    Sandbox(#[from] SandboxError),
    #[error(transparent)]
    Policy(#[from] CodeShippingError),
}

impl From<JsTaskError> for ComputeError {
    fn from(e: JsTaskError) -> Self {
        ComputeError::InvalidPayload(e.to_string())
    }
}

/// [`Dispatcher`] for `TaskRuntime::JavaScript` steps.
///
/// Decodes the [`JsTaskPayload`] from `op.payload` and evaluates the partition in a **fresh
/// V8 isolate**, discarded when the step ends: globals set by one job are never visible to the
/// next. The isolate is a bare `deno_core` runtime with no file-system, network, environment or
/// process ops, bounded by a heap limit and a wall-clock watchdog
/// (see [`crate::sandbox::SandboxLimits`], overridable with the `ATOMIC_CODE_*` variables).
///
/// # Context capture
///
/// The caller may pass a `context_json` string (a JSON object). It is injected as
/// `globalThis.__ctx` before the task function runs, allowing functions written as
/// `(x, ctx) => x > ctx.threshold` to access driver-side values without closure serialization.
///
/// Steps are refused with a typed [`CodeShippingError`] unless the worker has code shipping
/// enabled and an auth token (see [`code_policy`]).
pub(crate) struct JsDispatcher {
    limits: SandboxLimits,
    audit: AuditLog,
}

impl JsDispatcher {
    pub(crate) fn new() -> Self {
        Self {
            limits: SandboxLimits::from_env(),
            audit: AuditLog::from_env(),
        }
    }

    /// Initialise the V8 platform on the calling thread's behalf. Isolates are created per job,
    /// so nothing is kept; the worker calls this at start-up to pay the one-time V8 cost early.
    pub(crate) fn with_runtime<F, R>(f: F) -> R
    where
        F: FnOnce(&mut deno_core::JsRuntime) -> R,
    {
        let mut runtime = deno_core::JsRuntime::new(deno_core::RuntimeOptions::default());
        f(&mut runtime)
    }

    /// Evaluate one partition: `fn_source` is a JavaScript function expression taking the
    /// partition array; `data_str` is the JSON-encoded partition. Returns JSON result bytes.
    fn eval_partition(
        &self,
        fn_source: &str,
        context_json: Option<&str>,
        data_str: &str,
    ) -> Result<Vec<u8>, JsTaskError> {
        let started = Instant::now();
        let result = run_job(
            JsJob::Partition {
                source: fn_source,
                context_json,
                data_json: data_str,
            },
            &self.limits,
        );
        self.audit.record(&AuditEntry {
            origin: AuditOrigin::Worker,
            mode: "partition",
            language: "js",
            op: None,
            source: fn_source,
            source_sha256_of: None,
            input_rows: None,
            duration: started.elapsed(),
            outcome: match &result {
                Ok(_) => "ok",
                Err(e) => e.kind(),
            },
        });
        Ok(result?.body.into_bytes())
    }

    fn dispatch_impl(
        &self,
        op: &atomic_data::distributed::Step,
        data: &[u8],
    ) -> Result<Vec<u8>, JsTaskError> {
        code_policy::check_code_shipping()?;
        let spec: JsTaskPayload = serde_json::from_slice(&op.payload)?;
        let data_str = std::str::from_utf8(data)?;
        self.eval_partition(&spec.fn_source, spec.context_json.as_deref(), data_str)
    }
}

impl Dispatcher for JsDispatcher {
    fn dispatch(
        &self,
        op: &atomic_data::distributed::Step,
        _partition_id: usize,
        data: &[u8],
    ) -> ComputeResult<Vec<u8>> {
        Ok(self.dispatch_impl(op, data)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dispatcher() -> JsDispatcher {
        JsDispatcher::new()
    }

    #[test]
    fn map_doubles_integers() {
        let d = dispatcher();
        let result = d
            .eval_partition("(partition) => partition.map(x => x * 2)", None, "[1,2,3]")
            .expect("eval ok");
        let parsed: Vec<i64> = serde_json::from_slice(&result).unwrap();
        assert_eq!(parsed, vec![2, 4, 6]);
    }

    #[test]
    fn filter_context_json() {
        let d = dispatcher();
        let result = d
            .eval_partition(
                "(partition) => partition.filter(x => x > globalThis.__ctx.threshold)",
                Some(r#"{"threshold": 2}"#),
                "[1,2,3,4,5]",
            )
            .expect("eval ok");
        let parsed: Vec<i64> = serde_json::from_slice(&result).unwrap();
        assert_eq!(parsed, vec![3, 4, 5]);
    }

    #[test]
    fn runtime_fresh() {
        let d = dispatcher();
        d.eval_partition(
            "(partition) => partition.map(x => { globalThis.__marker = 99; return x; })",
            None,
            "[1]",
        )
        .unwrap();
        let r2 = d
            .eval_partition(
                "(partition) => partition.map(x => typeof globalThis.__marker)",
                None,
                "[0]",
            )
            .unwrap();
        let v2: Vec<String> = serde_json::from_slice(&r2).unwrap();
        assert_eq!(v2, vec!["undefined"]);
    }

    #[test]
    fn same_fn_repeated() {
        let d = dispatcher();
        let source = "(p) => p.map(x => x + 1)";
        for (input, expected) in [("[10]", 11), ("[20]", 21), ("[99]", 100)] {
            let r = d.eval_partition(source, None, input).unwrap();
            let v: Vec<i64> = serde_json::from_slice(&r).unwrap();
            assert_eq!(v, vec![expected]);
        }
    }

    #[test]
    fn scope_fresh_call() {
        let d = dispatcher();
        for i in 0..10i64 {
            let data = format!("[{}]", i);
            let r = d
                .eval_partition("(p) => p.map(x => x * x)", None, &data)
                .unwrap();
            let v: Vec<i64> = serde_json::from_slice(&r).unwrap();
            assert_eq!(v, vec![i * i]);
        }
    }

    #[test]
    fn scope_large_result() {
        let d = dispatcher();
        let data = "[1,2,3,4,5,6,7,8,9,10]";
        let r = d
            .eval_partition("(p) => p.map(x => x.toString().repeat(100))", None, data)
            .unwrap();
        let v: Vec<String> = serde_json::from_slice(&r).unwrap();
        assert_eq!(v.len(), 10);
        assert_eq!(v[0].len(), 100);
    }

    #[test]
    fn scope_context_switch() {
        let d = dispatcher();
        let r1 = d
            .eval_partition(
                "(p) => p.map(x => x + globalThis.__ctx.offset)",
                Some(r#"{"offset": 10}"#),
                "[1, 2]",
            )
            .unwrap();
        let r2 = d
            .eval_partition(
                "(p) => p.map(x => x + globalThis.__ctx.offset)",
                Some(r#"{"offset": 20}"#),
                "[1, 2]",
            )
            .unwrap();
        let v1: Vec<i64> = serde_json::from_slice(&r1).unwrap();
        let v2: Vec<i64> = serde_json::from_slice(&r2).unwrap();
        assert_eq!(v1, vec![11, 12]);
        assert_eq!(v2, vec![21, 22]);
    }

    #[test]
    fn scope_clears_context() {
        let d = dispatcher();
        d.eval_partition("(p) => p", Some(r#"{"secret": 42}"#), "[1]")
            .unwrap();
        let r = d
            .eval_partition("(p) => p.map(x => typeof globalThis.__ctx)", None, "[0]")
            .unwrap();
        let v: Vec<String> = serde_json::from_slice(&r).unwrap();
        assert_eq!(v, vec!["undefined"]);
    }

    #[test]
    fn syntax_error_located() {
        let d = dispatcher();
        let err = d.eval_partition("(p) => p.map(", None, "[1]").unwrap_err();
        let JsTaskError::Sandbox(err) = err else {
            panic!("expected a sandbox error");
        };
        assert_eq!(err.kind(), "syntax");
    }
}
