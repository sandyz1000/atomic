//! Sandboxed execution of agent-written JavaScript and Python.
//!
//! The code is untrusted: an LLM wrote it, and the data it reads may carry prompt injection.
//! This module limits what that code can reach and how much it can consume. It does not claim
//! to stop a determined attacker.
//!
//! - **JavaScript** runs in a fresh V8 isolate per job (`js_isolate`): a bare runtime with no
//!   file-system, network, environment or process access, a heap limit, and a watchdog that
//!   terminates execution at the wall-clock deadline.
//! - **Python** runs in a hardened subprocess per job (`py_subprocess`): cleared environment,
//!   no inherited descriptors, scratch working directory, resource limits, a parent-enforced
//!   deadline and memory check, and on Linux `no_new_privs` plus a seccomp filter. On macOS
//!   there is no network or file-system deny. CPython cannot restrict a function that is
//!   already running, so for untrusted environments run workers in containers or VMs.
//! - The Python source allowlist (imports, `eval`, `open`, ...) is a speed bump that gives
//!   readable errors. It is not the security boundary; the process limits are.
//!
//! [`SandboxRunner`] is the entry point for local mode. Workers use the same engines through
//! `runtimes::{js, py}`, after the policy gate in `runtimes::code_policy`.
//!
//! Every execution is appended to the audit log named by `ATOMIC_AUDIT_LOG` (see
//! [`AuditLog`]); row data is never logged.

mod audit;
mod envelope;
mod error;
mod limits;
mod op;
mod reply;
mod runner;

pub(crate) mod py_subprocess;
pub(crate) mod seccomp;

crate::cfg_js! {
    pub(crate) mod js_isolate;
}

pub use audit::{AuditLog, AuditOrigin};
pub use error::{ErrorReport, SandboxError, SandboxResult, SourceLocation};
pub use limits::{
    DEFAULT_HEAP_BYTES, DEFAULT_MAX_OUTPUT_BYTES, DEFAULT_MAX_SOURCE_BYTES, DEFAULT_TIMEOUT,
    SandboxLimits,
};
pub use op::{Language, SandboxOp, SandboxOutput};
pub use runner::{DEFAULT_DRY_RUN_ROWS, SandboxRunner};

// Used by the worker dispatchers, which exist only with the `js` or `python` feature.
#[cfg_attr(not(any(feature = "js", feature = "python")), allow(unused_imports))]
pub(crate) use audit::AuditEntry;
