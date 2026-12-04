//! Fresh-V8-isolate-per-job JavaScript execution.
//!
//! Every job builds a new bare `deno_core` runtime (no extensions, so no ops for the file
//! system, network, environment or processes), runs the harness and the agent's function in
//! it, and drops it. Nothing survives from one job to the next.
//!
//! Limits: a V8 heap limit with a near-limit callback that terminates execution, and a
//! watchdog thread that calls `terminate_execution` at the wall-clock deadline. Both leave
//! the host process intact; the isolate is discarded either way.

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::sync::mpsc;
use std::time::Duration;

use deno_core::{JsRuntime, RuntimeOptions, v8};

use super::reply::{Reply, parse_reply};
use super::{SandboxError, SandboxLimits, SandboxOp, SandboxResult, SourceLocation};

const HARNESS: &str = include_str!("js_harness.js");
/// The harness hands the agent's function over through `__set_fn(<source>)`, so the source
/// starts this many characters into line 1 of the script.
const SOURCE_PREFIX: &str = "__set_fn(";
const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

pub(crate) enum JsJob<'a> {
    Op {
        op: SandboxOp,
        source: &'a str,
        rows_json: &'a str,
    },
    /// Worker path: the function takes the whole partition array and may read `globalThis.__ctx`.
    Partition {
        source: &'a str,
        context_json: Option<&'a str>,
        data_json: &'a str,
    },
}

/// Run one job in a fresh isolate on a dedicated thread.
pub(crate) fn run_job(job: JsJob<'_>, limits: &SandboxLimits) -> SandboxResult<Reply> {
    let source = match &job {
        JsJob::Op { source, .. } | JsJob::Partition { source, .. } => *source,
    };
    limits.check_source(source)?;
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("atomic-js-sandbox".into())
            .stack_size(WORKER_STACK_BYTES)
            .spawn_scoped(scope, || execute(job, limits))
            .map_err(|e| SandboxError::Internal(format!("failed to spawn sandbox thread: {e}")))?
            .join()
            .unwrap_or_else(|_| Err(SandboxError::Internal("sandbox thread panicked".into())))
    })
}

/// Check that `source` compiles to a function, without running it on any data.
pub(crate) fn check_syntax(source: &str, limits: &SandboxLimits) -> SandboxResult<()> {
    let job = JsJob::Op {
        op: SandboxOp::Map,
        source,
        rows_json: "[]",
    };
    run_job(job, limits).map(|_| ())
}

/// Budget for `ArrayBuffer` backing stores, which live outside the V8 heap and so escape the
/// heap limit. An allocation past the budget fails with a JavaScript `RangeError` instead of
/// reaching V8's own (fatal) size checks.
struct BufferBudget {
    used: AtomicUsize,
    limit: usize,
}

unsafe extern "C" fn buffer_allocate(budget: &BufferBudget, len: usize) -> *mut c_void {
    if budget.used.fetch_add(len, Ordering::SeqCst).saturating_add(len) > budget.limit {
        budget.used.fetch_sub(len, Ordering::SeqCst);
        return std::ptr::null_mut();
    }
    // SAFETY: calloc with a non-zero size; a null return is reported to V8 as a failure.
    let ptr = unsafe { libc::calloc(1, len.max(1)) };
    if ptr.is_null() {
        budget.used.fetch_sub(len, Ordering::SeqCst);
    }
    ptr
}

unsafe extern "C" fn buffer_allocate_uninit(budget: &BufferBudget, len: usize) -> *mut c_void {
    // SAFETY: same contract as `buffer_allocate`; zeroed memory is a valid "uninitialized" buffer.
    unsafe { buffer_allocate(budget, len) }
}

unsafe extern "C" fn buffer_free(budget: &BufferBudget, data: *mut c_void, len: usize) {
    budget.used.fetch_sub(len, Ordering::SeqCst);
    // SAFETY: `data` came from `buffer_allocate` (calloc) and is freed exactly once by V8.
    unsafe { libc::free(data) };
}

unsafe extern "C" fn buffer_drop(budget: *const BufferBudget) {
    // SAFETY: reclaims the `Arc` leaked in `capped_allocator`.
    drop(unsafe { Arc::from_raw(budget) });
}

static BUFFER_VTABLE: v8::RustAllocatorVtable<BufferBudget> = v8::RustAllocatorVtable {
    allocate: buffer_allocate,
    allocate_uninitialized: buffer_allocate_uninit,
    free: buffer_free,
    drop: buffer_drop,
};

fn capped_allocator(limit: usize) -> v8::UniqueRef<v8::Allocator> {
    let budget = Arc::new(BufferBudget {
        used: AtomicUsize::new(0),
        limit,
    });
    // SAFETY: the vtable is 'static and its functions match the handle type.
    unsafe { v8::new_rust_allocator(Arc::into_raw(budget), &BUFFER_VTABLE) }
}

struct Flags {
    timed_out: AtomicBool,
    out_of_memory: AtomicBool,
}

/// V8 posts delayed tasks (idle GC) that `deno_core` can only honor inside a tokio runtime
/// context, and aborts the process otherwise. One shared small runtime serves every isolate,
/// whichever thread created it.
fn tokio_handle() -> SandboxResult<&'static tokio::runtime::Handle> {
    static RT: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("atomic-js-timers")
            .enable_time()
            .build()
            .map_err(|e| e.to_string())
    })
    .as_ref()
    .map(|rt| rt.handle())
    .map_err(|e| SandboxError::Internal(format!("timer runtime: {e}")))
}

fn execute(job: JsJob<'_>, limits: &SandboxLimits) -> SandboxResult<Reply> {
    let _enter = tokio_handle()?.enter();
    let flags = Arc::new(Flags {
        timed_out: AtomicBool::new(false),
        out_of_memory: AtomicBool::new(false),
    });
    let initial = limits.heap_bytes.min(16 * 1024 * 1024);
    let params = v8::CreateParams::default()
        .heap_limits(initial, limits.heap_bytes)
        .array_buffer_allocator(capped_allocator(limits.heap_bytes).make_shared());
    let mut runtime = JsRuntime::new(RuntimeOptions {
        create_params: Some(params),
        ..RuntimeOptions::default()
    });
    let handle = runtime.v8_isolate().thread_safe_handle();

    {
        let handle = handle.clone();
        let flags = Arc::clone(&flags);
        runtime.add_near_heap_limit_callback(move |current, _initial| {
            flags.out_of_memory.store(true, Ordering::SeqCst);
            handle.terminate_execution();
            // Headroom so V8 can unwind the termination instead of aborting the process.
            current + current / 4
        });
    }

    let (done_tx, done_rx) = mpsc::channel::<()>();
    let watchdog = {
        let handle = handle.clone();
        let flags = Arc::clone(&flags);
        let timeout = limits.timeout;
        std::thread::spawn(move || {
            if done_rx.recv_timeout(timeout) == Err(mpsc::RecvTimeoutError::Timeout) {
                flags.timed_out.store(true, Ordering::SeqCst);
                handle.terminate_execution();
            }
        })
    };

    let outcome = run_scripts(&mut runtime, &job, limits);
    drop(done_tx);
    let _ = watchdog.join();

    match outcome {
        Ok(reply) => Ok(reply),
        Err(_) if flags.timed_out.load(Ordering::SeqCst) => Err(SandboxError::Timeout {
            limit_ms: duration_ms(limits.timeout),
        }),
        Err(_) if flags.out_of_memory.load(Ordering::SeqCst) => Err(SandboxError::MemoryLimit {
            limit_bytes: limits.heap_bytes,
        }),
        Err(e) => Err(e),
    }
}

fn duration_ms(d: Duration) -> u64 {
    d.as_millis().min(u128::from(u64::MAX)) as u64
}

fn run_scripts(
    runtime: &mut JsRuntime,
    job: &JsJob<'_>,
    limits: &SandboxLimits,
) -> SandboxResult<Reply> {
    runtime
        .execute_script("harness.js", HARNESS)
        .map_err(|e| SandboxError::Internal(format!("harness failed to load: {e}")))?;

    let source = match job {
        JsJob::Op { source, .. } | JsJob::Partition { source, .. } => source,
    };
    runtime
        .execute_script("user.js", format!("{SOURCE_PREFIX}{source}\n)"))
        .map_err(|e| script_error(&e, source))?;

    let call = match job {
        JsJob::Op { op, rows_json, .. } => format!(
            "__run_op({}, {})",
            json_literal(op.as_str()),
            json_literal(rows_json)
        ),
        JsJob::Partition {
            context_json,
            data_json,
            ..
        } => format!(
            "__run_partition({}, {})",
            json_literal(context_json.unwrap_or("")),
            json_literal(data_json)
        ),
    };
    let result = runtime
        .execute_script("run.js", call)
        .map_err(|e| script_error(&e, source))?;
    let raw = global_to_string(runtime, result);
    parse_reply(raw, SOURCE_PREFIX.len() as u32, limits.max_output_bytes)
}

fn json_literal(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

/// Convert an uncaught script error (compile failures, errors thrown outside the harness'
/// own `try`) into a typed error with a location.
fn script_error(e: &deno_core::error::JsError, source: &str) -> SandboxError {
    let frame = e
        .frames
        .iter()
        .find(|f| f.file_name.as_deref().is_some_and(|n| n.ends_with("user.js")));
    let (line, mut column) = frame
        .map(|f| {
            (
                f.line_number.map(|v| v as u32),
                f.column_number.map(|v| v as u32),
            )
        })
        .unwrap_or((None, None));
    if line == Some(1) {
        column = column.map(|c| c.saturating_sub(SOURCE_PREFIX.len() as u32).max(1));
    }
    let mut message = e
        .message
        .clone()
        .unwrap_or_else(|| e.exception_message.clone());
    let mut at = SourceLocation {
        line,
        column,
        row_index: None,
    };
    if e.name.as_deref() == Some("SyntaxError") {
        // The closing parenthesis the harness appends sits on the line after the source: an
        // error there means the source ended too early.
        let source_lines = source.split('\n').count() as u32;
        if at.line.is_some_and(|l| l > source_lines) {
            let last = source.split('\n').next_back().unwrap_or("");
            at.line = Some(source_lines);
            at.column = Some(last.chars().count() as u32 + 1);
            message = "Unexpected end of input".to_string();
        }
        return SandboxError::Syntax {
            message: format!("SyntaxError: {message}"),
            at,
        };
    }
    SandboxError::Runtime { message, at }
}

fn global_to_string(runtime: &mut JsRuntime, value: v8::Global<v8::Value>) -> String {
    let context = runtime.main_context();
    let mut hs = v8::HandleScope::new(runtime.v8_isolate());
    // SAFETY: `hs` stays on this stack frame and is shadowed by the pinned reference below, so
    // it is never moved after `init`.
    let mut hs = {
        let pinned = unsafe { std::pin::Pin::new_unchecked(&mut hs) };
        pinned.init()
    };
    let hs = &mut hs;
    let ctx_local = v8::Local::new(&*hs, context);
    let cs = v8::ContextScope::new(hs, ctx_local);
    let local = v8::Local::new(&cs, value);
    local.to_rust_string_lossy(&cs)
}
