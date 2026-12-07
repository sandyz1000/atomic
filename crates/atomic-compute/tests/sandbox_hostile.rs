//! Hostile-function corpus: every function must fail with a typed error (or finish) within
//! its limits, and the next job must still run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::{Duration, Instant};

use atomic_compute::sandbox::{Language, SandboxLimits, SandboxOp};
use common::*;
use serde_json::json;

struct Hostile {
    name: &'static str,
    op: SandboxOp,
    source: &'static str,
    /// Error kinds that count as a controlled outcome; `ok` means finishing is also fine.
    allowed: &'static [&'static str],
}

const fn case(
    name: &'static str,
    source: &'static str,
    allowed: &'static [&'static str],
) -> Hostile {
    Hostile {
        name,
        op: SandboxOp::Map,
        source,
        allowed,
    }
}

const JS: &[Hostile] = &[
    case(
        "infinite recursion",
        "function f(x) { return f(x + 1) + 1; }",
        &["runtime"],
    ),
    case(
        "huge array",
        "x => new Array(1e10)",
        &["runtime", "memory_limit", "not_serializable"],
    ),
    case(
        "huge buffer",
        "x => new ArrayBuffer(2 ** 40)",
        &["runtime", "memory_limit"],
    ),
    case(
        "buffer bomb",
        "x => { const a = []; for (;;) a.push(new Uint8Array(50 * 1024 * 1024).fill(1)); }",
        &["memory_limit", "timeout", "runtime"],
    ),
    case(
        "deep nesting",
        "x => { let o = []; for (let i = 0; i < 1e6; i++) o = [o]; return o; }",
        &["not_serializable", "runtime", "memory_limit"],
    ),
    case(
        "string doubling",
        "x => { let s = 'a'; for (;;) s += s; }",
        &["memory_limit", "runtime", "timeout"],
    ),
    case(
        "loop in callback",
        "x => [1].map(() => { while (true) {} })",
        &["timeout"],
    ),
    case(
        "proxy trap loop",
        "x => new Proxy({}, { ownKeys() { while (true) {} } })",
        &["timeout"],
    ),
    case(
        "throw with hostile toString",
        "x => { throw { toString() { while (true) {} } }; }",
        &["timeout"],
    ),
    case(
        "huge error message",
        "x => { throw new Error('a'.repeat(1e7)); }",
        &["runtime", "memory_limit"],
    ),
    case(
        "atomics wait",
        "x => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0)",
        &["timeout", "runtime"],
    ),
    case(
        "prototype pollution",
        "x => { Object.prototype.polluted = 1; Array.prototype.map = () => 'pwn'; JSON.stringify = null; return 1; }",
        &["ok"],
    ),
    case(
        "unicode edges",
        "x => '\\ud800\\u0000\\u2028\\u{1F600}'",
        &["ok"],
    ),
    case(
        "regex backtracking",
        "x => /(a+)+$/.test('a'.repeat(40) + 'b')",
        &["timeout", "ok"],
    ),
    case(
        "wasm loop",
        "x => { const m = new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0,1,4,1,96,0,0,3,2,1,0,7,5,1,1,102,0,0,10,9,1,7,0,3,64,12,0,11,11])); return new WebAssembly.Instance(m).exports.f(); }",
        &["timeout", "runtime"],
    ),
];

const PY: &[Hostile] = &[
    case(
        "fork bomb",
        "import os\ndef fn(x):\n    while True:\n        os.fork()\n",
        &["rejected"],
    ),
    case(
        "infinite recursion",
        "def fn(x):\n    return fn(x + 1) + 1\n",
        &["runtime"],
    ),
    case(
        "huge list",
        "lambda x: [0] * 10 ** 10",
        &["memory_limit", "runtime"],
    ),
    case(
        "deep nesting",
        "def fn(x):\n    o = []\n    for i in range(10 ** 6):\n        o = [o]\n    return o\n",
        &["not_serializable", "runtime", "memory_limit"],
    ),
    case(
        "string doubling",
        "def fn(x):\n    s = 'a'\n    while True:\n        s += s\n",
        &["memory_limit", "runtime", "timeout"],
    ),
    case(
        "loop in callback",
        "def fn(x):\n    return [i for i in iter(int, 1)]\n",
        &["timeout", "memory_limit"],
    ),
    case(
        "huge error message",
        "def fn(x):\n    raise ValueError('a' * 10 ** 7)\n",
        &["runtime", "memory_limit"],
    ),
    case(
        "monkey patching",
        "import math\ndef fn(x):\n    math.sqrt = None\n    __builtins__['len'] = None\n    return 1\n",
        &["ok", "runtime"],
    ),
    case(
        "generator result",
        "lambda x: (i for i in range(3))",
        &["not_serializable"],
    ),
    case(
        "digit limit",
        "lambda x: str(10 ** 100000)",
        &["runtime", "ok"],
    ),
    case(
        "unicode edges",
        "lambda x: '\\ud800\\x00\\u2028\\U0001F600'",
        &["ok"],
    ),
    case(
        "quadratic regex",
        "import re\nfn = lambda x: bool(re.match(r'(a+)+$', 'a' * 40 + 'b'))",
        &["timeout", "ok"],
    ),
];

fn check(lang: Language, table: &[Hostile]) {
    let limits = SandboxLimits {
        timeout: Duration::from_millis(1500),
        heap_bytes: 64 * 1024 * 1024,
        ..SandboxLimits::default()
    };
    for h in table {
        let started = Instant::now();
        let result = run(lang, h.op, h.source, "[1]", &limits);
        let kind = match &result {
            Ok(_) => "ok",
            Err(e) => e.kind(),
        };
        assert!(
            h.allowed.contains(&kind),
            "{lang:?} `{}`: got {kind} ({result:?}), allowed {:?}",
            h.name,
            h.allowed
        );
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{lang:?} `{}` outlived its limits",
            h.name
        );
        if let Err(e) = &result {
            assert!(
                e.to_string().len() < 8000,
                "{lang:?} `{}`: oversized error",
                h.name
            );
        }
        assert_eq!(
            run_ok(lang, SandboxOp::Map, DOUBLE.source(lang), "[3]"),
            json!([6]),
            "{lang:?}: next job after `{}`",
            h.name
        );
    }
}

#[test]
fn test_js_hostile() {
    check(Language::JavaScript, JS);
}

#[test]
fn test_py_hostile() {
    check(Language::Python, PY);
}

#[test]
fn test_js_pollution() {
    let pollute = "x => { Object.prototype.polluted = 1; Array.prototype.push = null; globalThis.leak = 1; return 1; }";
    run_ok(Language::JavaScript, SandboxOp::Map, pollute, "[0]");
    let probe = "x => [({}).polluted === undefined, typeof [].push, typeof globalThis.leak]";
    assert_eq!(
        run_ok(Language::JavaScript, SandboxOp::Map, probe, "[0]"),
        json!([[true, "function", "undefined"]])
    );
}

#[test]
fn test_py_patching() {
    let patch = "import math\ndef fn(x):\n    math.pi = 3\n    return math.pi\n";
    assert_eq!(
        run_ok(Language::Python, SandboxOp::Map, patch, "[0]"),
        json!([3])
    );
    let probe = "import math\nfn = lambda x: math.pi";
    assert_eq!(
        run_ok(Language::Python, SandboxOp::Map, probe, "[0]"),
        json!([std::f64::consts::PI])
    );
}
