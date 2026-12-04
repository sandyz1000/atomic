//! Python task execution on workers.
//!
//! Each step runs in its own hardened subprocess (see [`crate::sandbox::py_subprocess`]):
//! cleared environment, no inherited descriptors, scratch working directory, resource limits,
//! a parent-enforced deadline, and on Linux a seccomp filter. The embedded in-process
//! interpreter this module used to host is gone; a hostile or runaway function can no longer
//! stall or corrupt the worker.
//!
//! The wire format is unchanged: [`PythonTaskPayload`] carries a cloudpickled partition-level
//! callable and the partition travels as JSON. `cloudpickle` is required in the interpreter the
//! subprocess runs (`ATOMIC_PYTHON`, else `python3`); there is no fallback to plain `pickle`.
//! Steps are refused with a typed [`CodeShippingError`] unless the worker has code shipping
//! enabled and an auth token (see [`code_policy`]).

use std::time::Instant;

use thiserror::Error;

use crate::error::{ComputeError, ComputeResult};
use crate::runtimes::code_policy::{self, CodeShippingError};
use crate::sandbox::py_subprocess::{PyJob, run_job};
use crate::sandbox::{AuditEntry, AuditLog, AuditOrigin, SandboxError, SandboxLimits};
use atomic_data::distributed::PythonTaskPayload;

#[derive(Debug, Error)]
pub enum PythonTaskError {
    #[error("payload decode: {0}")]
    PayloadDecode(#[from] serde_json::Error),
    #[error("Python error: {0}")]
    Sandbox(#[from] SandboxError),
    #[error(transparent)]
    Policy(#[from] CodeShippingError),
}

impl From<PythonTaskError> for ComputeError {
    fn from(e: PythonTaskError) -> Self {
        ComputeError::InvalidPayload(e.to_string())
    }
}

/// [`Dispatcher`](crate::runtimes::Dispatcher) for `TaskRuntime::Python` steps.
pub(crate) struct PythonDispatcher {
    limits: SandboxLimits,
    audit: AuditLog,
}

impl PythonDispatcher {
    pub(crate) fn new() -> Self {
        Self {
            limits: SandboxLimits::from_env(),
            audit: AuditLog::from_env(),
        }
    }

    /// Run one cloudpickled partition function over a JSON-encoded partition.
    pub(crate) fn execute(&self, fn_bytes: &[u8], data: &[u8]) -> Result<Vec<u8>, PythonTaskError> {
        let started = Instant::now();
        let result = run_job(
            PyJob::Pickled {
                fn_bytes,
                data_json: data,
            },
            &self.limits,
        );
        self.audit.record(&AuditEntry {
            origin: AuditOrigin::Worker,
            mode: "partition",
            language: "python",
            op: None,
            source: &format!("<cloudpickle {} bytes>", fn_bytes.len()),
            source_sha256_of: Some(fn_bytes),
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
    ) -> Result<Vec<u8>, PythonTaskError> {
        code_policy::check_code_shipping()?;
        let spec: PythonTaskPayload = serde_json::from_slice(&op.payload)?;
        self.execute(&spec.fn_bytes, data)
    }
}

impl crate::runtimes::Dispatcher for PythonDispatcher {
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

    /// Pickle `expr` (a Python expression) with cloudpickle; `None` when it is unavailable.
    pub(crate) fn pickled(expr: &str) -> Option<Vec<u8>> {
        let script = format!(
            "import cloudpickle, sys; sys.stdout.buffer.write(cloudpickle.dumps({expr}))"
        );
        let out = std::process::Command::new("python3")
            .args(["-c", &script])
            .output()
            .ok()?;
        (out.status.success() && !out.stdout.is_empty()).then_some(out.stdout)
    }

    #[test]
    fn test_map_roundtrip() {
        let Some(fn_bytes) = pickled("lambda p: [x*2 for x in p]") else {
            eprintln!("skipping test_map_roundtrip: cloudpickle not available");
            return;
        };
        let result = PythonDispatcher::new()
            .execute(&fn_bytes, b"[1, 2, 3]")
            .expect("map succeeded");
        let parsed: Vec<i64> = serde_json::from_slice(&result).unwrap();
        assert_eq!(parsed, vec![2, 4, 6]);
    }

    #[test]
    fn test_bad_pickle() {
        // Garbage bytes are not a pickle: the runner reports an unpickle failure, not a panic.
        let err = PythonDispatcher::new()
            .execute(b"not a pickle", b"[1]")
            .unwrap_err();
        assert!(matches!(err, PythonTaskError::Sandbox(_)), "{err}");
    }
}
