//! Sandboxed execution of agent-written JavaScript and Python over rows of JSON.
//!
//! The functions run off the libuv thread (and off the Node process: JS in a fresh V8 isolate
//! with a heap limit and watchdog, Python in a hardened subprocess), so a hostile or runaway
//! function cannot block the event loop or reach the host. See `atomic_compute::sandbox`.

use atomic_compute::sandbox::SandboxRunner;
use napi::bindgen_prelude::*;
use napi_derive::napi;

enum Call {
    Transform,
    DryRun { sample_rows: Option<usize> },
    Validate,
}

/// One sandbox call, executed on the libuv thread pool.
pub struct SandboxTask {
    call: Call,
    language: String,
    op: String,
    source: String,
    rows_json: String,
    limits_json: Option<String>,
}

impl Task for SandboxTask {
    type Output = String;
    type JsValue = String;

    fn compute(&mut self) -> Result<Self::Output> {
        let runner = SandboxRunner::new();
        let limits = self.limits_json.as_deref();
        Ok(match self.call {
            Call::Transform => runner.transform_json(
                &self.language,
                &self.op,
                &self.source,
                &self.rows_json,
                limits,
            ),
            Call::DryRun { sample_rows } => runner.dry_run_json(
                &self.language,
                &self.op,
                &self.source,
                &self.rows_json,
                sample_rows,
                limits,
            ),
            Call::Validate => runner.validate_json(&self.language, &self.source, limits),
        })
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }
}

/// Run agent-written code over rows inside the sandbox.
///
/// `source` is one function: a JavaScript function expression such as `x => x * 2`, or a
/// Python lambda or `def` (named `fn`, else the last `def`). `op` is `map`, `filter`,
/// `flat_map`, `reduce` or `key_by`; return values are checked against it and never coerced.
///
/// The promise always resolves with a JSON string: `{"ok":true,"rows":[...],"rowsIn":N,
/// "rowsOut":M,"durationMs":D}` or `{"ok":false,"error":{"kind","message","line","column",
/// "rowIndex"}}`. Python source is limited to a small import allowlist; that check is a
/// readable speed bump, and the process limits are the boundary.
///
/// @param language - `"js"` or `"python"`.
/// @param op - `"map" | "filter" | "flat_map" | "reduce" | "key_by"`.
/// @param source - The function's source text (at most 64 KiB by default).
/// @param rowsJson - A JSON array of input rows.
/// @param limitsJson - Optional JSON `{timeoutMs, heapMb, maxOutputBytes, maxSourceBytes}`
///   (any subset). Defaults: 60 s, 256 MiB, 64 MiB, 64 KiB.
#[napi(ts_return_type = "Promise<string>")]
pub fn sandbox_transform(
    language: String,
    op: String,
    source: String,
    rows_json: String,
    limits_json: Option<String>,
) -> AsyncTask<SandboxTask> {
    AsyncTask::new(SandboxTask {
        call: Call::Transform,
        language,
        op,
        source,
        rows_json,
        limits_json,
    })
}

/// Like `sandboxTransform`, on the first `sampleRows` rows (default 100) only.
///
/// @param sampleRows - Number of leading rows to run.
#[napi(ts_return_type = "Promise<string>")]
pub fn sandbox_dry_run(
    language: String,
    op: String,
    source: String,
    rows_json: String,
    sample_rows: Option<u32>,
    limits_json: Option<String>,
) -> AsyncTask<SandboxTask> {
    AsyncTask::new(SandboxTask {
        call: Call::DryRun {
            sample_rows: sample_rows.map(|n| n as usize),
        },
        language,
        op,
        source,
        rows_json,
        limits_json,
    })
}

/// Check source size and syntax (and, for Python, the import allowlist) without running it on
/// data. Resolves with `{"ok":true}` or the error envelope.
#[napi(ts_return_type = "Promise<string>")]
pub fn sandbox_validate(
    language: String,
    source: String,
    limits_json: Option<String>,
) -> AsyncTask<SandboxTask> {
    AsyncTask::new(SandboxTask {
        call: Call::Validate,
        language,
        op: String::new(),
        source,
        rows_json: String::new(),
        limits_json,
    })
}
