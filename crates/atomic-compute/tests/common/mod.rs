#![allow(dead_code)]

use std::time::Duration;

use atomic_compute::sandbox::{
    Language, SandboxError, SandboxLimits, SandboxOp, SandboxOutput, SandboxRunner,
};

pub const BOTH: [Language; 2] = [Language::JavaScript, Language::Python];

/// Limits small enough for tests: short deadline, 64 MiB memory.
pub fn quick() -> SandboxLimits {
    SandboxLimits {
        timeout: Duration::from_millis(1500),
        heap_bytes: 64 * 1024 * 1024,
        ..SandboxLimits::default()
    }
}

pub fn run(
    lang: Language,
    op: SandboxOp,
    source: &str,
    rows: &str,
    limits: &SandboxLimits,
) -> Result<SandboxOutput, SandboxError> {
    SandboxRunner::new().run(lang, op, source, rows, limits)
}

pub fn run_ok(lang: Language, op: SandboxOp, source: &str, rows: &str) -> serde_json::Value {
    let out = run(lang, op, source, rows, &SandboxLimits::default())
        .unwrap_or_else(|e| panic!("{lang:?} {source:?} failed: {e}"));
    serde_json::from_str(&out.rows_json).expect("rows are JSON")
}

pub fn run_err(
    lang: Language,
    op: SandboxOp,
    source: &str,
    rows: &str,
    limits: &SandboxLimits,
) -> SandboxError {
    match run(lang, op, source, rows, limits) {
        Ok(out) => panic!(
            "{lang:?} {source:?} unexpectedly succeeded: {}",
            out.rows_json
        ),
        Err(e) => e,
    }
}

/// The same function written for each language.
pub struct Fixture {
    pub js: &'static str,
    pub py: &'static str,
}

impl Fixture {
    pub fn source(&self, lang: Language) -> &'static str {
        match lang {
            Language::JavaScript => self.js,
            Language::Python => self.py,
        }
    }
}

pub const DOUBLE: Fixture = Fixture {
    js: "x => x * 2",
    py: "lambda x: x * 2",
};

pub const INFINITE_LOOP: Fixture = Fixture {
    js: "x => { while (true) {} }",
    py: "def fn(x):\n    while True:\n        pass\n",
};

pub const MEMORY_BOMB: Fixture = Fixture {
    js: "x => { const a = []; while (true) a.push(new Array(1e6).fill(7)); }",
    py: "def fn(x):\n    a = []\n    while True:\n        a.append([7] * 1000000)\n",
};

pub const DEEP_RECURSION: Fixture = Fixture {
    js: "function f(x) { return f(x + 1) + 1; }",
    py: "def fn(x):\n    return fn(x + 1) + 1\n",
};

/// Process-level measurements for leak checks. `None` where the platform tool is missing.
pub fn rss_kb() -> Option<u64> {
    ps_field("rss=", std::process::id())
}

fn ps_field(field: &str, pid: u32) -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", field, "-p", &pid.to_string()])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

pub fn open_fds() -> usize {
    ["/dev/fd", "/proc/self/fd"]
        .iter()
        .find_map(|p| std::fs::read_dir(p).ok())
        .map(|d| d.count())
        .unwrap_or(0)
}

/// Direct children of this process.
pub fn child_count() -> usize {
    let out = std::process::Command::new("pgrep")
        .args(["-P", &std::process::id().to_string()])
        .output()
        .ok();
    out.map(|o| String::from_utf8_lossy(&o.stdout).lines().count())
        .unwrap_or(0)
}
