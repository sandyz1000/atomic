//! Sandboxed execution of agent-written Python over rows of JSON.
//!
//! The function runs in a hardened subprocess (cleared environment, no inherited descriptors,
//! scratch working directory, resource limits, deadline), never in this interpreter. The GIL is
//! released while it runs. JavaScript sources are served by the Node binding, which embeds V8;
//! this module reports `unavailable` for them.

use atomic_compute::sandbox::SandboxRunner;
use pyo3::prelude::*;

/// Run agent-written code over rows inside the sandbox.
///
/// `source` is a Python lambda or `def` (named `fn`, else the last `def`); `op` is one of
/// `map`, `filter`, `flat_map`, `reduce`, `key_by`, and return values are checked against it
/// and never coerced. Returns a JSON string: `{"ok": true, "rows": [...], "rowsIn": N,
/// "rowsOut": M, "durationMs": D}` or `{"ok": false, "error": {"kind", "message", "line",
/// "column", "rowIndex"}}`.
///
/// `limits_json` is an optional JSON object `{timeoutMs, heapMb, maxOutputBytes,
/// maxSourceBytes}` (any subset). The import allowlist is a readable speed bump, not the
/// security boundary; the process limits are.
#[pyfunction]
#[pyo3(signature = (language, op, source, rows_json, limits_json=None))]
pub fn sandbox_transform(
    py: Python<'_>,
    language: &str,
    op: &str,
    source: &str,
    rows_json: &str,
    limits_json: Option<&str>,
) -> String {
    py.detach(|| SandboxRunner::new().transform_json(language, op, source, rows_json, limits_json))
}

/// Like `sandbox_transform`, on the first `sample_rows` rows (default 100) only.
#[pyfunction]
#[pyo3(signature = (language, op, source, rows_json, sample_rows=None, limits_json=None))]
pub fn sandbox_dry_run(
    py: Python<'_>,
    language: &str,
    op: &str,
    source: &str,
    rows_json: &str,
    sample_rows: Option<usize>,
    limits_json: Option<&str>,
) -> String {
    py.detach(|| {
        SandboxRunner::new().dry_run_json(language, op, source, rows_json, sample_rows, limits_json)
    })
}

/// Check source size, syntax and the import allowlist without running it on data.
/// Returns `{"ok": true}` or the error envelope.
#[pyfunction]
#[pyo3(signature = (language, source, limits_json=None))]
pub fn sandbox_validate(
    py: Python<'_>,
    language: &str,
    source: &str,
    limits_json: Option<&str>,
) -> String {
    py.detach(|| SandboxRunner::new().validate_json(language, source, limits_json))
}
