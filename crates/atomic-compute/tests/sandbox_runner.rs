//! T6: code-execution policy tests, run for JavaScript and Python against the same fixtures.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::{Duration, Instant};

use atomic_compute::sandbox::{
    AuditLog, Language, SandboxError, SandboxLimits, SandboxOp, SandboxRunner,
};
use common::*;
use serde_json::json;

#[test]
fn test_ops_both() {
    for lang in BOTH {
        let (map, filter, flat, key, reduce) = match lang {
            Language::JavaScript => (
                "x => x + 1",
                "x => x % 2 === 0",
                "x => [x, x * 10]",
                "x => x % 2 === 0 ? 'even' : 'odd'",
                "(a, b) => a + b",
            ),
            Language::Python => (
                "lambda x: x + 1",
                "lambda x: x % 2 == 0",
                "lambda x: [x, x * 10]",
                "lambda x: 'even' if x % 2 == 0 else 'odd'",
                "lambda a, b: a + b",
            ),
        };
        let rows = "[1,2,3,4]";
        assert_eq!(run_ok(lang, SandboxOp::Map, map, rows), json!([2, 3, 4, 5]));
        assert_eq!(run_ok(lang, SandboxOp::Filter, filter, rows), json!([2, 4]));
        assert_eq!(
            run_ok(lang, SandboxOp::FlatMap, flat, "[1,2]"),
            json!([1, 10, 2, 20])
        );
        assert_eq!(
            run_ok(lang, SandboxOp::KeyBy, key, "[1,2]"),
            json!([["odd", 1], ["even", 2]])
        );
        assert_eq!(run_ok(lang, SandboxOp::Reduce, reduce, rows), json!([10]));
        assert_eq!(run_ok(lang, SandboxOp::Reduce, reduce, "[]"), json!([]));
    }
}

#[test]
fn test_row_counts() {
    for lang in BOTH {
        let out = run(
            lang,
            SandboxOp::Filter,
            match lang {
                Language::JavaScript => "x => x > 1",
                Language::Python => "lambda x: x > 1",
            },
            "[1,2,3]",
            &quick(),
        )
        .unwrap();
        assert_eq!((out.rows_in, out.rows_out), (3, 2));
    }
}

#[test]
fn test_invalid_rows() {
    for lang in BOTH {
        let e = run_err(lang, SandboxOp::Map, DOUBLE.source(lang), "{}", &quick());
        assert_eq!(e.kind(), "invalid_input", "{lang:?}: {e}");
        let e = run_err(lang, SandboxOp::Map, DOUBLE.source(lang), "[1,", &quick());
        assert_eq!(e.kind(), "invalid_input", "{lang:?}: {e}");
    }
}

#[test]
fn test_timeout_next() {
    for lang in BOTH {
        let limits = SandboxLimits {
            timeout: Duration::from_millis(400),
            ..quick()
        };
        let started = Instant::now();
        let e = run_err(
            lang,
            SandboxOp::Map,
            INFINITE_LOOP.source(lang),
            "[1]",
            &limits,
        );
        assert_eq!(e.kind(), "timeout", "{lang:?}: {e}");
        assert!(started.elapsed() < Duration::from_secs(10), "{lang:?} hung");
        assert_eq!(
            run_ok(lang, SandboxOp::Map, DOUBLE.source(lang), "[2]"),
            json!([4]),
            "{lang:?} next job"
        );
    }
}

#[test]
fn test_memory_bomb() {
    for lang in BOTH {
        let limits = SandboxLimits {
            timeout: Duration::from_secs(30),
            heap_bytes: 64 * 1024 * 1024,
            ..SandboxLimits::default()
        };
        let e = run_err(
            lang,
            SandboxOp::Map,
            MEMORY_BOMB.source(lang),
            "[1]",
            &limits,
        );
        assert_eq!(e.kind(), "memory_limit", "{lang:?}: {e}");
        assert_eq!(
            run_ok(lang, SandboxOp::Map, DOUBLE.source(lang), "[2]"),
            json!([4]),
            "{lang:?} next job"
        );
    }
}

#[test]
fn test_globals_fresh() {
    let set = (
        "x => { globalThis.leaked = (globalThis.leaked || 0) + 1; return globalThis.leaked; }",
        "counter = 0\ndef fn(x):\n    global counter\n    counter += 1\n    return counter\n",
    );
    for (lang, src) in [(Language::JavaScript, set.0), (Language::Python, set.1)] {
        let first = run_ok(lang, SandboxOp::Map, src, "[0,0]");
        let second = run_ok(lang, SandboxOp::Map, src, "[0,0]");
        assert_eq!(first, json!([1, 2]), "{lang:?}");
        assert_eq!(second, json!([1, 2]), "{lang:?} state survived the job");
    }
}

#[test]
fn test_js_host_access() {
    // A bare V8 isolate: no ops for files, sockets, environment or processes.
    let probe = "x => [typeof Deno, typeof process, typeof require, typeof fetch, \
                 typeof XMLHttpRequest, typeof WebSocket, typeof Worker, typeof Buffer, \
                 typeof module, typeof navigator]";
    let out = run_ok(Language::JavaScript, SandboxOp::Map, probe, "[0]");
    assert_eq!(out, json!([vec!["undefined"; 10]]));

    let names = "x => Object.getOwnPropertyNames(globalThis)";
    let out = run_ok(Language::JavaScript, SandboxOp::Map, names, "[0]");
    let globals: Vec<&str> = out[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    for forbidden in [
        "Deno",
        "process",
        "require",
        "fetch",
        "readFile",
        "op_read_file",
    ] {
        assert!(!globals.contains(&forbidden), "global {forbidden} exposed");
    }

    for (what, src) in [
        ("fs via eval", "x => eval('require(\"fs\")')"),
        ("fs via Deno", "x => Deno.readTextFileSync('/etc/passwd')"),
        ("env", "x => process.env.HOME"),
        ("socket", "x => new WebSocket('ws://127.0.0.1:1')"),
        ("fetch", "x => fetch('http://127.0.0.1:1')"),
        ("spawn", "x => Deno.run({cmd: ['true']})"),
        ("core ops", "x => Deno.core.ops.op_read_file('/etc/passwd')"),
    ] {
        let e = run_err(Language::JavaScript, SandboxOp::Map, src, "[0]", &quick());
        assert_eq!(e.kind(), "runtime", "{what}: {e}");
    }
}

#[test]
fn test_py_speed_bump() {
    for (src, needle) in [
        ("import os\nfn = lambda x: 1", "os"),
        ("import subprocess\nfn = lambda x: 1", "subprocess"),
        ("import socket\nfn = lambda x: 1", "socket"),
        ("import ctypes\nfn = lambda x: 1", "ctypes"),
        ("import sys\nfn = lambda x: 1", "sys"),
        ("from os import path\nfn = lambda x: 1", "os"),
        ("def fn(x):\n    return __import__('os')", "__import__"),
        ("def fn(x):\n    return eval('1')", "eval"),
        ("def fn(x):\n    exec('1')", "exec"),
        ("def fn(x):\n    return open('/etc/passwd').read()", "open"),
        (
            "def fn(x):\n    return compile('1', 'f', 'eval')",
            "compile",
        ),
        ("def fn(x):\n    return ().__class__.__bases__", "__bases__"),
    ] {
        let e = run_err(Language::Python, SandboxOp::Map, src, "[1]", &quick());
        assert_eq!(e.kind(), "rejected", "{src:?}: {e}");
        assert!(e.to_string().contains(needle), "{src:?}: {e}");
        assert!(e.location().unwrap().line.is_some(), "{src:?} has no line");
    }
    let allowed = "import math, json, re, datetime, statistics, collections, itertools, functools, decimal, fractions, string, operator\nfn = lambda x: math.sqrt(x)";
    assert_eq!(
        run_ok(Language::Python, SandboxOp::Map, allowed, "[4]"),
        json!([2.0])
    );
}

#[test]
fn test_output_cap() {
    let limits = SandboxLimits {
        max_output_bytes: 1000,
        ..quick()
    };
    for lang in BOTH {
        let src = match lang {
            Language::JavaScript => "x => 'a'.repeat(5000)",
            Language::Python => "lambda x: 'a' * 5000",
        };
        let e = run_err(lang, SandboxOp::Map, src, "[1]", &limits);
        assert_eq!(e.kind(), "output_too_large", "{lang:?}: {e}");
    }
}

#[test]
fn test_source_cap() {
    let limits = SandboxLimits {
        max_source_bytes: 32,
        ..quick()
    };
    for lang in BOTH {
        let src = format!("{} # {}", DOUBLE.source(lang), "x".repeat(100));
        let e = run_err(lang, SandboxOp::Map, &src, "[1]", &limits);
        assert_eq!(e.kind(), "source_too_large", "{lang:?}: {e}");
    }
}

#[test]
fn test_syntax_located() {
    let cases = [
        (Language::JavaScript, "x => {\n  return x +;\n}", 2u32),
        (Language::JavaScript, "x => x *", 1),
        (Language::Python, "def fn(x):\n    return x +\n", 2),
        (Language::Python, "def fn(x:\n    return x", 1),
    ];
    for (lang, src, line) in cases {
        let e = run_err(lang, SandboxOp::Map, src, "[1]", &quick());
        assert_eq!(e.kind(), "syntax", "{lang:?} {src:?}: {e}");
        let at = e.location().unwrap();
        assert_eq!(at.line, Some(line), "{lang:?} {src:?}: {e}");
        assert!(at.column.is_some(), "{lang:?} {src:?} has no column");
    }
}

#[test]
fn test_runtime_located() {
    let cases = [
        (
            Language::JavaScript,
            "x => {\n  if (x === 2) {\n    throw new Error('boom');\n  }\n  return x;\n}",
            3u32,
        ),
        (
            Language::Python,
            "def fn(x):\n    if x == 2:\n        raise ValueError('boom')\n    return x\n",
            3,
        ),
    ];
    for (lang, src, line) in cases {
        let e = run_err(lang, SandboxOp::Map, src, "[1,2,3]", &quick());
        assert_eq!(e.kind(), "runtime", "{lang:?}: {e}");
        assert!(e.to_string().contains("boom"), "{lang:?}: {e}");
        let at = e.location().unwrap();
        assert_eq!(at.row_index, Some(1), "{lang:?} failing row");
        assert_eq!(at.line, Some(line), "{lang:?}");
        assert!(at.column.is_some(), "{lang:?} has no column");
    }
}

#[test]
fn test_not_serializable() {
    let cases = [
        (Language::JavaScript, "x => () => 1"),
        (Language::JavaScript, "x => undefined"),
        (Language::JavaScript, "x => NaN"),
        (Language::JavaScript, "x => 10n"),
        (Language::JavaScript, "x => new Set([1])"),
        (
            Language::JavaScript,
            "x => { const o = {}; o.self = o; return o; }",
        ),
        (Language::Python, "lambda x: {1, 2}"),
        (Language::Python, "lambda x: float('nan')"),
        (Language::Python, "lambda x: b'bytes'"),
        (Language::Python, "lambda x: {1: 'int key'}"),
        (Language::Python, "lambda x: (lambda: 1)"),
        (
            Language::Python,
            "import datetime\nfn = lambda x: datetime.date(2020, 1, 1)",
        ),
    ];
    for (lang, src) in cases {
        let e = run_err(lang, SandboxOp::Map, src, "[1]", &quick());
        assert_eq!(e.kind(), "not_serializable", "{lang:?} {src:?}: {e}");
        assert_eq!(e.location().unwrap().row_index, Some(0), "{lang:?} {src:?}");
    }
}

#[test]
fn test_wrong_return() {
    let cases = [
        (
            Language::JavaScript,
            SandboxOp::Filter,
            "x => 'yes'",
            "wrong_return_type",
        ),
        (
            Language::JavaScript,
            SandboxOp::Filter,
            "x => 1",
            "wrong_return_type",
        ),
        (
            Language::JavaScript,
            SandboxOp::Filter,
            "x => null",
            "wrong_return_type",
        ),
        (
            Language::JavaScript,
            SandboxOp::FlatMap,
            "x => x",
            "wrong_return_type",
        ),
        (
            Language::JavaScript,
            SandboxOp::FlatMap,
            "x => ({a: 1})",
            "wrong_return_type",
        ),
        (
            Language::JavaScript,
            SandboxOp::KeyBy,
            "x => [x]",
            "unsupported_key",
        ),
        (
            Language::JavaScript,
            SandboxOp::KeyBy,
            "x => ({k: x})",
            "unsupported_key",
        ),
        (
            Language::JavaScript,
            SandboxOp::Map,
            "async x => x",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::Filter,
            "lambda x: 'yes'",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::Filter,
            "lambda x: 1",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::Filter,
            "lambda x: None",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::FlatMap,
            "lambda x: x",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::FlatMap,
            "lambda x: {'a': 1}",
            "wrong_return_type",
        ),
        (
            Language::Python,
            SandboxOp::KeyBy,
            "lambda x: (x,)",
            "unsupported_key",
        ),
        (
            Language::Python,
            SandboxOp::KeyBy,
            "lambda x: [x]",
            "unsupported_key",
        ),
        (
            Language::Python,
            SandboxOp::Map,
            "async def fn(x):\n    return x\n",
            "wrong_return_type",
        ),
    ];
    for (lang, op, src, kind) in cases {
        let e = run_err(lang, op, src, "[1]", &quick());
        assert_eq!(e.kind(), kind, "{lang:?} {op:?} {src:?}: {e}");
        assert_eq!(e.location().unwrap().row_index, Some(0), "{lang:?} {src:?}");
    }
}

#[test]
fn test_key_types() {
    for lang in BOTH {
        let src = match lang {
            Language::JavaScript => "x => x",
            Language::Python => "lambda x: x",
        };
        let out = run_ok(lang, SandboxOp::KeyBy, src, r#"[1,"1",true,null,1.5]"#);
        assert_eq!(
            out,
            json!([[1, 1], ["1", "1"], [true, true], [null, null], [1.5, 1.5]]),
            "{lang:?}: key types must survive"
        );
    }
}

#[test]
fn test_dry_run() {
    let runner = SandboxRunner::new();
    let rows = serde_json::to_string(&(0..500).collect::<Vec<_>>()).unwrap();
    for lang in BOTH {
        let out = runner
            .dry_run(
                lang,
                SandboxOp::Map,
                DOUBLE.source(lang),
                &rows,
                None,
                &quick(),
            )
            .unwrap();
        assert_eq!(
            (out.rows_in, out.rows_out),
            (100, 100),
            "{lang:?} default sample"
        );
        let out = runner
            .dry_run(
                lang,
                SandboxOp::Map,
                DOUBLE.source(lang),
                &rows,
                Some(7),
                &quick(),
            )
            .unwrap();
        assert_eq!(out.rows_in, 7, "{lang:?}");
    }
}

#[test]
fn test_validate_source() {
    let runner = SandboxRunner::new();
    for lang in BOTH {
        runner
            .validate(lang, DOUBLE.source(lang), &quick())
            .unwrap();
    }
    let e = runner
        .validate(Language::JavaScript, "x => (", &quick())
        .unwrap_err();
    assert_eq!(e.kind(), "syntax");
    let e = runner
        .validate(Language::Python, "import os\nfn = lambda x: x", &quick())
        .unwrap_err();
    assert_eq!(e.kind(), "rejected");
}

#[test]
fn test_audit_records() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.jsonl");
    let runner = SandboxRunner::new().with_audit(AuditLog::to_path(&path));
    for lang in BOTH {
        runner
            .run(lang, SandboxOp::Map, DOUBLE.source(lang), "[21]", &quick())
            .unwrap();
        let _ = runner.run(
            lang,
            SandboxOp::Map,
            match lang {
                Language::JavaScript => "x => x.missing.deeper",
                Language::Python => "lambda x: x.missing.deeper",
            },
            r#"["secret-row-value"]"#,
            &quick(),
        );
    }
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(
        !text.contains("secret-row-value"),
        "row data must never be logged"
    );
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);
    for line in &lines {
        for key in [
            "ts_ms",
            "language",
            "source_sha256",
            "source",
            "input_rows",
            "duration_ms",
            "outcome",
        ] {
            assert!(line.get(key).is_some(), "missing {key}: {line}");
        }
    }
    assert_eq!(lines[0]["outcome"], "ok");
    assert_eq!(lines[1]["outcome"], "runtime");
    assert_eq!(lines[0]["source"], "x => x * 2");
}

#[test]
fn test_unknown_names() {
    let e = "cobol".parse::<Language>().unwrap_err();
    assert!(matches!(e, SandboxError::InvalidInput(_)));
    let e = "sort".parse::<SandboxOp>().unwrap_err();
    assert!(matches!(e, SandboxError::InvalidInput(_)));
}

#[test]
fn test_apply_args() {
    for lang in BOTH {
        let source = match lang {
            Language::JavaScript => "(a, b) => a + b",
            Language::Python => "lambda a, b: a + b",
        };
        assert_eq!(
            run_ok(lang, SandboxOp::Apply, source, "[[1,2],[3,4]]"),
            json!([3, 7])
        );
    }
}

#[test]
fn test_apply_not_array() {
    for lang in BOTH {
        let source = match lang {
            Language::JavaScript => "(a) => a",
            Language::Python => "lambda a: a",
        };
        let error = run_err(lang, SandboxOp::Apply, source, "[[1],2]", &quick());
        assert_eq!(error.kind(), "invalid_input", "{lang:?}: {error}");
    }
}

#[test]
fn test_apply_row_index() {
    for lang in BOTH {
        let source = match lang {
            Language::JavaScript => "(a) => { if (a === 2) throw new Error('boom'); return a; }",
            Language::Python => "lambda a: 1 // (a - 2)",
        };
        let error = run_err(lang, SandboxOp::Apply, source, "[[1],[2],[3]]", &quick());
        assert_eq!(error.to_report().row_index, Some(1), "{lang:?}: {error}");
    }
}
