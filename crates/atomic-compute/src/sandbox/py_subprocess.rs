//! Python execution in a hardened subprocess, one per job.
//!
//! Each job runs `python -I -c <runner>` with:
//! - a cleared environment (no tokens, no `PYTHON*` variables) and `-I` (isolated mode);
//! - fds 0 to 2 only (every other inherited descriptor is closed before `exec`);
//! - an empty scratch working directory, deleted afterwards;
//! - its own process group, killed as a whole at the end of the job (fork children included);
//! - `RLIMIT_CPU`, `RLIMIT_NOFILE`, `RLIMIT_NPROC` (zero: no forks), `RLIMIT_FSIZE`,
//!   `RLIMIT_CORE`, and on Linux `RLIMIT_AS`;
//! - a parent-enforced wall-clock deadline, a resident-memory check (the only memory limit on
//!   macOS, where `RLIMIT_AS` is not enforced), and a stdout cap;
//! - on Linux, `PR_SET_NO_NEW_PRIVS` and a seccomp filter denying sockets, `execve`, `ptrace`
//!   and `io_uring`, installed by the runner before the agent's code starts.
//!
//! This is process isolation with resource limits, not a complete sandbox. On macOS there is
//! no network or file-system deny; a determined attacker with code execution is not contained.
//! The `ast` import allowlist in the runner gives agents readable errors for the common escape
//! routes and is a speed bump, not a boundary.
//!
//! A pool of warm interpreters would cut the roughly 20 ms start-up per job; this
//! implementation spawns one interpreter per job, so nothing carries over between jobs.

use std::io::{Read, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use super::reply::{Reply, parse_reply};
use super::{SandboxError, SandboxLimits, SandboxOp, SandboxResult};

const RUNNER: &str = include_str!("py_runner.py");
const STDERR_CAP: usize = 64 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(2);
const RSS_CHECK_EVERY: u32 = 2;
const NOFILE_LIMIT: u64 = 64;
const FSIZE_LIMIT: u64 = 8 * 1024 * 1024;
/// Address-space headroom over the memory limit for the interpreter and its libraries.
const AS_HEADROOM: u64 = 160 * 1024 * 1024;

pub(crate) enum PyJob<'a> {
    Op {
        op: SandboxOp,
        source: &'a str,
        rows_json: &'a str,
    },
    /// Compile and check the source (allowlist included) without calling the function.
    Validate { source: &'a str },
    /// Worker path: a cloudpickled function taking the partition list. Only the `python`
    /// feature's dispatcher builds it.
    #[cfg_attr(not(feature = "python"), allow(dead_code))]
    Pickled {
        fn_bytes: &'a [u8],
        data_json: &'a [u8],
    },
}

pub(crate) fn run_job(job: PyJob<'_>, limits: &SandboxLimits) -> SandboxResult<Reply> {
    let request = build_request(&job, limits)?;
    let collected = run_process(&["-I", "-c", RUNNER], &request, limits)?;
    collected.into_reply(limits)
}

fn build_request(job: &PyJob<'_>, limits: &SandboxLimits) -> SandboxResult<Vec<u8>> {
    let seccomp = seccomp_field();
    let mut out = Vec::new();
    match job {
        PyJob::Op {
            op,
            source,
            rows_json,
        } => {
            limits.check_source(source)?;
            out.extend_from_slice(br#"{"mode":"op","op":"#);
            out.extend_from_slice(json_string(op.as_str()).as_bytes());
            out.extend_from_slice(br#","source":"#);
            out.extend_from_slice(json_string(source).as_bytes());
            out.extend_from_slice(br#","rows":"#);
            out.extend_from_slice(rows_json.trim().as_bytes());
        }
        PyJob::Validate { source } => {
            limits.check_source(source)?;
            out.extend_from_slice(br#"{"mode":"validate","source":"#);
            out.extend_from_slice(json_string(source).as_bytes());
        }
        PyJob::Pickled {
            fn_bytes,
            data_json,
        } => {
            out.extend_from_slice(br#"{"mode":"pickle","fn_b64":"#);
            out.extend_from_slice(json_string(&base64_encode(fn_bytes)).as_bytes());
            out.extend_from_slice(br#","data":"#);
            out.extend_from_slice(data_json.trim_ascii());
        }
    }
    out.extend_from_slice(seccomp.as_bytes());
    out.push(b'}');
    Ok(out)
}

fn json_string(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Extra request fields enabling the seccomp filter (Linux only). `ATOMIC_PYTHON_SECCOMP`:
/// `off` disables it, `required` fails the job when it cannot be installed, anything else
/// (default) installs it when possible and warns otherwise.
fn seccomp_field() -> String {
    if !cfg!(target_os = "linux") {
        return String::new();
    }
    let mode = std::env::var("ATOMIC_PYTHON_SECCOMP").unwrap_or_default();
    if mode == "off" {
        return String::new();
    }
    match super::seccomp::filter_hex() {
        Some(hex) => format!(
            r#","seccomp":"{hex}","seccomp_required":{}"#,
            mode == "required"
        ),
        None => String::new(),
    }
}

fn interpreter() -> SandboxResult<&'static Path> {
    static PYTHON: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    PYTHON
        .get_or_init(find_interpreter)
        .as_deref()
        .map_err(|reason| SandboxError::Unavailable {
            language: "python".into(),
            reason: reason.clone(),
        })
}

/// Resolve the real interpreter path once, with the parent's environment, so the hardened
/// child can run it with an empty environment (version-manager shims need one).
fn find_interpreter() -> Result<PathBuf, String> {
    let mut candidates: Vec<String> = Vec::new();
    if let Ok(p) = std::env::var("ATOMIC_PYTHON") {
        candidates.push(p);
    }
    candidates.push("python3".into());
    candidates.push("python".into());
    for candidate in &candidates {
        let out = Command::new(candidate)
            .args(["-I", "-c", "import sys; print(sys.executable)"])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output();
        if let Ok(out) = out
            && out.status.success()
        {
            let path = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !path.is_empty() {
                return Ok(PathBuf::from(path));
            }
        }
    }
    Err("no Python interpreter found (set ATOMIC_PYTHON or put python3 on PATH)".into())
}

struct Collected {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    status: std::process::ExitStatus,
    timed_out: bool,
    memory_exceeded: bool,
    output_exceeded: bool,
}

impl Collected {
    fn into_reply(self, limits: &SandboxLimits) -> SandboxResult<Reply> {
        if self.timed_out {
            return Err(SandboxError::Timeout {
                limit_ms: limits.timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            });
        }
        if self.memory_exceeded {
            return Err(SandboxError::MemoryLimit {
                limit_bytes: limits.heap_bytes,
            });
        }
        if self.output_exceeded {
            return Err(SandboxError::OutputTooLarge {
                limit_bytes: limits.max_output_bytes,
            });
        }
        if self.stdout.is_empty() {
            return Err(self.crash(limits));
        }
        let raw = String::from_utf8(self.stdout)
            .map_err(|_| SandboxError::Internal("runner reply is not UTF-8".into()))?;
        parse_reply(raw, 0, limits.max_output_bytes).map_err(|e| match e {
            SandboxError::MemoryLimit { .. } => SandboxError::MemoryLimit {
                limit_bytes: limits.heap_bytes,
            },
            other => other,
        })
    }

    fn crash(&self, limits: &SandboxLimits) -> SandboxError {
        const SIGXCPU: i32 = 24;
        if self.status.signal() == Some(SIGXCPU) {
            return SandboxError::Timeout {
                limit_ms: limits.timeout.as_millis().min(u128::from(u64::MAX)) as u64,
            };
        }
        let tail = String::from_utf8_lossy(&self.stderr);
        let tail = tail.trim();
        let how = match (self.status.signal(), self.status.code()) {
            (Some(sig), _) => format!("killed by signal {sig}"),
            (None, Some(code)) => format!("exited with status {code} without a reply"),
            (None, None) => "terminated without a reply".to_string(),
        };
        if tail.is_empty() {
            SandboxError::Crashed(how)
        } else {
            let tail: String = tail.chars().take(400).collect();
            SandboxError::Crashed(format!("{how}: {tail}"))
        }
    }
}

fn run_process(
    args: &[&str],
    stdin_bytes: &[u8],
    limits: &SandboxLimits,
) -> SandboxResult<Collected> {
    let python = interpreter()?;
    let scratch = tempfile::Builder::new()
        .prefix("atomic-sandbox-")
        .tempdir()
        .map_err(|e| SandboxError::Internal(format!("scratch directory: {e}")))?;

    let cpu_secs = limits.timeout.as_secs().saturating_add(2);
    let address_space = limits.heap_bytes as u64 + AS_HEADROOM;

    let mut command = Command::new(python);
    command
        .args(args)
        .env_clear()
        .current_dir(scratch.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // SAFETY: the closure runs between fork and exec and calls only async-signal-safe libc
    // functions on values captured by copy; it does not allocate or take locks.
    unsafe {
        command.pre_exec(move || harden_child(cpu_secs, address_space));
    }

    let mut child = command
        .spawn()
        .map_err(|e| SandboxError::Internal(format!("failed to start Python: {e}")))?;
    let pid = child.id() as i32;
    let started = Instant::now();

    let mut stdin = child.stdin.take();
    let payload = stdin_bytes.to_vec();
    let writer = std::thread::spawn(move || {
        if let Some(mut stdin) = stdin.take() {
            let _ = stdin.write_all(&payload);
        }
    });

    let output_exceeded = Arc::new(AtomicBool::new(false));
    let stdout_reader = spawn_reader(
        child.stdout.take(),
        limits.max_output_bytes.saturating_add(1024),
        Some(Arc::clone(&output_exceeded)),
    );
    let stderr_reader = spawn_reader(child.stderr.take(), STDERR_CAP, None);

    let mut timed_out = false;
    let mut memory_exceeded = false;
    let mut ticks = 0u32;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(e) => {
                kill_group(pid);
                return Err(SandboxError::Internal(format!("wait failed: {e}")));
            }
        }
        timed_out = started.elapsed() >= limits.timeout;
        ticks += 1;
        if !timed_out
            && ticks.is_multiple_of(RSS_CHECK_EVERY)
            && rss_bytes(pid).is_some_and(|rss| rss > limits.heap_bytes as u64)
        {
            memory_exceeded = true;
        }
        if timed_out || memory_exceeded || output_exceeded.load(Ordering::SeqCst) {
            kill_group(pid);
            break child
                .wait()
                .map_err(|e| SandboxError::Internal(format!("wait failed: {e}")))?;
        }
        std::thread::sleep(POLL_INTERVAL);
    };
    // Reap anything the job left behind (forked children) before joining the pipe readers.
    kill_group(pid);

    let _ = writer.join();
    let stdout = stdout_reader.join().unwrap_or_default();
    let stderr = stderr_reader.join().unwrap_or_default();
    drop(scratch);

    Ok(Collected {
        stdout,
        stderr,
        status,
        timed_out,
        memory_exceeded,
        output_exceeded: output_exceeded.load(Ordering::SeqCst),
    })
}

fn spawn_reader<R: Read + Send + 'static>(
    pipe: Option<R>,
    cap: usize,
    exceeded: Option<Arc<AtomicBool>>,
) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut kept = Vec::new();
        let Some(mut pipe) = pipe else { return kept };
        let mut buf = [0u8; 16 * 1024];
        loop {
            match pipe.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if kept.len() + n > cap {
                        if let Some(flag) = &exceeded {
                            flag.store(true, Ordering::SeqCst);
                            break;
                        }
                        // stderr: keep the head, keep draining so the child never blocks.
                        continue;
                    }
                    kept.extend_from_slice(&buf[..n]);
                }
            }
        }
        kept
    })
}

fn kill_group(pid: i32) {
    // SAFETY: plain signal delivery to the child's own process group (it called setsid).
    unsafe {
        libc::kill(-pid, libc::SIGKILL);
    }
}

fn clamp_limit(resource: libc::c_int, want: u64) -> std::io::Result<()> {
    // SAFETY: getrlimit/setrlimit on a local struct are async-signal-safe.
    unsafe {
        let mut current = std::mem::zeroed::<libc::rlimit>();
        if libc::getrlimit(resource as _, &mut current) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let value = want.min(current.rlim_max as u64) as libc::rlim_t;
        let new = libc::rlimit {
            rlim_cur: value,
            rlim_max: value,
        };
        if libc::setrlimit(resource as _, &new) != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Runs in the forked child before `exec`. Only async-signal-safe calls.
fn harden_child(cpu_secs: u64, address_space: u64) -> std::io::Result<()> {
    // SAFETY: setsid has no memory-safety preconditions.
    if unsafe { libc::setsid() } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    close_inherited_fds();
    clamp_limit(libc::RLIMIT_CPU as _, cpu_secs)?;
    clamp_limit(libc::RLIMIT_NOFILE as _, NOFILE_LIMIT)?;
    clamp_limit(libc::RLIMIT_NPROC as _, 0)?;
    clamp_limit(libc::RLIMIT_FSIZE as _, FSIZE_LIMIT)?;
    clamp_limit(libc::RLIMIT_CORE as _, 0)?;
    #[cfg(target_os = "linux")]
    clamp_limit(libc::RLIMIT_AS as _, address_space)?;
    #[cfg(not(target_os = "linux"))]
    let _ = address_space;
    Ok(())
}

fn close_inherited_fds() {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: close_range(3, ~0, 0) closes every descriptor from 3 up.
        let rc = unsafe { libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32) };
        if rc == 0 {
            return;
        }
    }
    // SAFETY: closing arbitrary descriptor numbers is safe; unused ones just return EBADF.
    for fd in 3..4096 {
        unsafe {
            libc::close(fd);
        }
    }
}

#[cfg(target_os = "linux")]
fn rss_bytes(pid: i32) -> Option<u64> {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf has no preconditions.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Some(pages * page.max(1) as u64)
}

#[cfg(target_os = "macos")]
fn rss_bytes(pid: i32) -> Option<u64> {
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: proc_pidinfo writes at most `size` bytes into the zeroed struct we own.
    unsafe {
        let mut info = std::mem::zeroed::<libc::proc_taskinfo>();
        let n = libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTASKINFO,
            0,
            (&mut info as *mut libc::proc_taskinfo).cast(),
            size,
        );
        (n == size).then_some(info.pti_resident_size)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rss_bytes(_pid: i32) -> Option<u64> {
    None
}

/// Run an arbitrary script under the same hardening, for tests of the isolation itself.
#[cfg(test)]
pub(crate) fn run_script(script: &str, limits: &SandboxLimits) -> SandboxResult<String> {
    let collected = run_process(&["-I", "-c", script], b"", limits)?;
    if collected.timed_out {
        return Err(SandboxError::Timeout { limit_ms: 0 });
    }
    Ok(String::from_utf8_lossy(&collected.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> SandboxLimits {
        SandboxLimits {
            timeout: Duration::from_secs(10),
            ..SandboxLimits::default()
        }
    }

    #[test]
    fn test_env_cleared() {
        // SAFETY: test-only; no other test reads this variable.
        unsafe { std::env::set_var("ATOMIC_SANDBOX_SENTINEL", "secret") };
        let out = run_script(
            "import os; print(','.join(sorted(os.environ)), end='')",
            &limits(),
        )
        .unwrap();
        // The interpreter itself may add locale variables; nothing of ours survives.
        for name in out.split(',').filter(|n| !n.is_empty()) {
            assert!(
                matches!(name, "LC_CTYPE" | "__CF_USER_TEXT_ENCODING"),
                "leaked variable {name}"
            );
        }
    }

    #[test]
    fn test_fds_closed() {
        let script = "import os\nprint(sorted(int(x) for x in os.listdir('/dev/fd')), end='')";
        let out = run_script(script, &limits()).unwrap();
        let fds: Vec<i32> = serde_json::from_str(&out).unwrap_or_default();
        assert!(
            fds.iter().all(|fd| *fd <= 3),
            "unexpected descriptors: {out}"
        );
    }

    #[test]
    fn test_scratch_cwd() {
        let out = run_script(
            "import os; print(os.getcwd(), os.listdir('.'), end='')",
            &limits(),
        )
        .unwrap();
        assert!(out.contains("atomic-sandbox-"), "{out}");
        assert!(out.ends_with("[]"), "{out}");
    }

    #[test]
    fn test_fork_denied() {
        let script = "import os\ntry:\n    os.fork()\n    print('forked', end='')\nexcept OSError:\n    print('denied', end='')";
        assert_eq!(run_script(script, &limits()).unwrap(), "denied");
    }

    #[test]
    fn test_timeout_kills() {
        let limits = SandboxLimits {
            timeout: Duration::from_millis(300),
            ..SandboxLimits::default()
        };
        let started = Instant::now();
        let err = run_script("while True: pass", &limits).unwrap_err();
        assert_eq!(err.kind(), "timeout");
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
