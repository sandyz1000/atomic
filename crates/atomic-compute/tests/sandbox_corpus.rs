//! Differential check: about 100 typical agent transformations per language, run through the
//! sandbox and through plain direct evaluation (no harness, no limits), compared as JSON.
//! This catches serialization drift such as tuple/list and int/float changes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use atomic_compute::sandbox::{Language, SandboxLimits, SandboxOp};
use common::run;
use serde_json::Value;

const INTS: &str = "[1,2,3,4,5,-3,0,10,1000000007]";
const FLOATS: &str = "[1.5,2.25,-0.5,3.0,1000.0,0.1,2.5e-3]";
const STRINGS: &str = r#"["alpha","Beta"," gamma ","","delta,epsilon","MiXeD 123","unicode é中"]"#;
const RECORDS: &str = r#"[{"id":1,"name":"a","score":3.5,"tags":["x","y"]},{"id":2,"name":"B","score":null,"tags":[]},{"id":3,"name":"c","score":7,"tags":["z"]},{"id":4,"name":"a","score":0,"tags":["x"]}]"#;
const NESTED: &str = r#"[[1,2],[3],[],[4,[5,6]],{"a":[1,{"b":2}]}]"#;

fn rows(key: &str) -> &'static str {
    match key {
        "ints" => INTS,
        "floats" => FLOATS,
        "strings" => STRINGS,
        "records" => RECORDS,
        "nested" => NESTED,
        other => panic!("unknown rows {other}"),
    }
}

struct Case {
    op: SandboxOp,
    rows: &'static str,
    js: &'static str,
    py: &'static str,
}

const fn c(op: SandboxOp, rows: &'static str, js: &'static str, py: &'static str) -> Case {
    Case { op, rows, js, py }
}

use SandboxOp::{Filter, FlatMap, KeyBy, Map, Reduce};

#[rustfmt::skip]
fn corpus() -> Vec<Case> {
    vec![
        c(Map, "ints", "x => x + 1", "lambda x: x + 1"),
        c(Map, "ints", "x => x * x", "lambda x: x * x"),
        c(Map, "ints", "x => x / 2", "lambda x: x / 2"),
        c(Map, "ints", "x => x % 3", "lambda x: x % 3"),
        c(Map, "ints", "x => -x", "lambda x: -x"),
        c(Map, "ints", "x => x > 2", "lambda x: x > 2"),
        c(Map, "ints", "x => String(x)", "lambda x: str(x)"),
        c(Map, "ints", "x => [x, x * 2]", "lambda x: (x, x * 2)"),
        c(Map, "ints", "x => ({value: x, even: x % 2 === 0})", "lambda x: {'value': x, 'even': x % 2 == 0}"),
        c(Map, "ints", "x => Math.abs(x)", "lambda x: abs(x)"),
        c(Map, "ints", "x => x === 0 ? null : 100 / x", "lambda x: None if x == 0 else 100 / x"),
        c(Map, "ints", "x => Math.max(x, 2)", "lambda x: max(x, 2)"),
        c(Map, "ints", "x => x ** 2", "lambda x: x ** 2"),
        c(Map, "ints", "x => (x + 0.5) * 2", "lambda x: (x + 0.5) * 2"),
        c(Map, "ints", "x => x.toString(2)", "lambda x: bin(x)[2:] if x >= 0 else '-' + bin(-x)[2:]"),
        c(Map, "floats", "x => Math.round(x * 100) / 100", "lambda x: round(x * 100) / 100"),
        c(Map, "floats", "x => x * 2", "lambda x: x * 2"),
        c(Map, "floats", "x => x + 1", "lambda x: x + 1"),
        c(Map, "floats", "x => Math.floor(x)", "import math\nfn = lambda x: math.floor(x)"),
        c(Map, "floats", "x => Math.sqrt(Math.abs(x))", "import math\nfn = lambda x: math.sqrt(abs(x))"),
        c(Map, "floats", "x => x > 1", "lambda x: x > 1"),
        c(Map, "floats", "x => [x, -x]", "lambda x: [x, -x]"),
        c(Map, "floats", "x => Number.isInteger(x)", "lambda x: float(x).is_integer()"),
        c(Map, "floats", "x => x.toFixed(1)", "lambda x: '%.1f' % x"),
        c(Map, "floats", "x => ({v: x})", "lambda x: {'v': x}"),
        c(Map, "strings", "s => s.toUpperCase()", "lambda s: s.upper()"),
        c(Map, "strings", "s => s.trim()", "lambda s: s.strip()"),
        c(Map, "strings", "s => s.length", "lambda s: len(s)"),
        c(Map, "strings", "s => s.split(',')", "lambda s: s.split(',')"),
        c(Map, "strings", "s => s.toLowerCase().replace(/[^a-z]/g, '')", "import re\nfn = lambda s: re.sub(r'[^a-z]', '', s.lower())"),
        c(Map, "strings", "s => s + '!'", "lambda s: s + '!'"),
        c(Map, "strings", "s => s.slice(0, 3)", "lambda s: s[:3]"),
        c(Map, "strings", "s => s === ''", "lambda s: s == ''"),
        c(Map, "strings", "s => /\\d+/.test(s)", "import re\nfn = lambda s: re.search(r'\\d+', s) is not None"),
        c(Map, "strings", "s => s.split('').reverse().join('')", "lambda s: s[::-1]"),
        c(Map, "strings", "s => [s, s.length]", "lambda s: [s, len(s)]"),
        c(Map, "strings", "s => s.startsWith('a')", "lambda s: s.startswith('a')"),
        c(Map, "strings", "s => (s.match(/\\d+/g) || []).map(Number)", "import re\nfn = lambda s: [int(m) for m in re.findall(r'\\d+', s)]"),
        c(Map, "records", "r => r.name", "lambda r: r['name']"),
        c(Map, "records", "r => r.id * 10", "lambda r: r['id'] * 10"),
        c(Map, "records", "r => ({...r, ok: true})", "lambda r: {**r, 'ok': True}"),
        c(Map, "records", "r => r.tags.length", "lambda r: len(r['tags'])"),
        c(Map, "records", "r => r.score === null ? 0 : r.score", "lambda r: 0 if r['score'] is None else r['score']"),
        c(Map, "records", "r => `${r.id}:${r.name}`", "lambda r: '%d:%s' % (r['id'], r['name'])"),
        c(Map, "records", "r => ({id: r.id, upper: r.name.toUpperCase()})", "lambda r: {'id': r['id'], 'upper': r['name'].upper()}"),
        c(Map, "records", "r => r.tags.join('|')", "lambda r: '|'.join(r['tags'])"),
        c(Map, "records", "r => Object.keys(r).sort()", "lambda r: sorted(r.keys())"),
        c(Map, "records", "r => [r.id, r.score]", "lambda r: (r['id'], r['score'])"),
        c(Map, "nested", "x => Array.isArray(x)", "lambda x: isinstance(x, list)"),
        c(Map, "nested", "x => JSON.stringify(x)", "import json\nfn = lambda x: json.dumps(x, separators=(',', ':'))"),
        c(Filter, "ints", "x => x % 2 === 0", "lambda x: x % 2 == 0"),
        c(Filter, "ints", "x => x > 2", "lambda x: x > 2"),
        c(Filter, "ints", "x => x !== 0", "lambda x: x != 0"),
        c(Filter, "ints", "x => x < 0 || x > 5", "lambda x: x < 0 or x > 5"),
        c(Filter, "ints", "x => true", "lambda x: True"),
        c(Filter, "ints", "x => false", "lambda x: False"),
        c(Filter, "floats", "x => x >= 1", "lambda x: x >= 1"),
        c(Filter, "floats", "x => Number.isInteger(x)", "lambda x: float(x).is_integer()"),
        c(Filter, "strings", "s => s.length > 0", "lambda s: len(s) > 0"),
        c(Filter, "strings", "s => s.includes(',')", "lambda s: ',' in s"),
        c(Filter, "strings", "s => s === s.trim()", "lambda s: s == s.strip()"),
        c(Filter, "strings", "s => /^[A-Za-z]+$/.test(s)", "import re\nfn = lambda s: re.fullmatch(r'[A-Za-z]+', s) is not None"),
        c(Filter, "records", "r => r.score !== null && r.score > 1", "lambda r: r['score'] is not None and r['score'] > 1"),
        c(Filter, "records", "r => r.tags.length > 0", "lambda r: len(r['tags']) > 0"),
        c(Filter, "records", "r => r.name === 'a'", "lambda r: r['name'] == 'a'"),
        c(Filter, "records", "r => r.id % 2 === 1", "lambda r: r['id'] % 2 == 1"),
        c(Filter, "nested", "x => Array.isArray(x)", "lambda x: isinstance(x, list)"),
        c(FlatMap, "ints", "x => [x, x]", "lambda x: [x, x]"),
        c(FlatMap, "ints", "x => x > 0 ? [x] : []", "lambda x: [x] if x > 0 else []"),
        c(FlatMap, "ints", "x => Array.from({length: Math.max(0, Math.min(x, 3))}, (_, i) => i)", "lambda x: list(range(max(0, min(x, 3))))"),
        c(FlatMap, "ints", "x => [x, x * 0.5]", "lambda x: [x, x * 0.5]"),
        c(FlatMap, "floats", "x => [x, Math.round(x)]", "lambda x: [x, round(x)]"),
        c(FlatMap, "strings", "s => s.split(',')", "lambda s: s.split(',')"),
        c(FlatMap, "strings", "s => s.split('')", "lambda s: list(s)"),
        c(FlatMap, "strings", "s => s.split(/\\s+/).filter(w => w)", "lambda s: s.split()"),
        c(FlatMap, "records", "r => r.tags", "lambda r: r['tags']"),
        c(FlatMap, "records", "r => r.tags.map(t => ({id: r.id, tag: t}))", "lambda r: [{'id': r['id'], 'tag': t} for t in r['tags']]"),
        c(FlatMap, "nested", "x => Array.isArray(x) ? x : [x]", "lambda x: x if isinstance(x, list) else [x]"),
        c(KeyBy, "ints", "x => x % 3", "lambda x: x % 3"),
        c(KeyBy, "ints", "x => String(x % 2)", "lambda x: str(x % 2)"),
        c(KeyBy, "ints", "x => x > 2", "lambda x: x > 2"),
        c(KeyBy, "ints", "x => x", "lambda x: x"),
        c(KeyBy, "floats", "x => Math.floor(x)", "import math\nfn = lambda x: math.floor(x)"),
        c(KeyBy, "floats", "x => x > 1 ? 'big' : 'small'", "lambda x: 'big' if x > 1 else 'small'"),
        c(KeyBy, "strings", "s => s.length", "lambda s: len(s)"),
        c(KeyBy, "strings", "s => s.charAt(0)", "lambda s: s[:1]"),
        c(KeyBy, "strings", "s => s === ''  ? null : s[0]", "lambda s: None if s == '' else s[0]"),
        c(KeyBy, "records", "r => r.name", "lambda r: r['name']"),
        c(KeyBy, "records", "r => r.id", "lambda r: r['id']"),
        c(KeyBy, "records", "r => r.score === null", "lambda r: r['score'] is None"),
        c(Reduce, "ints", "(a, b) => a + b", "lambda a, b: a + b"),
        c(Reduce, "ints", "(a, b) => Math.max(a, b)", "lambda a, b: max(a, b)"),
        c(Reduce, "ints", "(a, b) => Math.min(a, b)", "lambda a, b: min(a, b)"),
        c(Reduce, "ints", "(a, b) => a * b % 1000003", "lambda a, b: a * b % 1000003"),
        c(Reduce, "floats", "(a, b) => a + b", "lambda a, b: a + b"),
        c(Reduce, "floats", "(a, b) => Math.max(a, b)", "lambda a, b: max(a, b)"),
        c(Reduce, "strings", "(a, b) => a + '|' + b", "lambda a, b: a + '|' + b"),
        c(Reduce, "strings", "(a, b) => a.length >= b.length ? a : b", "lambda a, b: a if len(a) >= len(b) else b"),
        c(Reduce, "records", "(a, b) => ({id: Math.max(a.id, b.id), n: (a.n || 1) + 1})", "lambda a, b: {'id': max(a['id'], b['id']), 'n': a.get('n', 1) + 1}"),
        c(Reduce, "records", "(a, b) => a.id > b.id ? a : b", "lambda a, b: a if a['id'] > b['id'] else b"),
        c(Reduce, "nested", "(a, b) => [].concat(a, b)", "lambda a, b: (a if isinstance(a, list) else [a]) + (b if isinstance(b, list) else [b])"),
        c(Map, "ints", "x => x * 1.0", "lambda x: x * 1.0"),
        c(Map, "ints", "x => 2 ** 53 + x", "lambda x: 2 ** 53 + x"),
        c(Map, "ints", "x => x / 3", "lambda x: x / 3"),
        c(Map, "floats", "x => x / 3", "lambda x: x / 3"),
        c(Map, "floats", "x => 0.1 + x", "lambda x: 0.1 + x"),
        c(Map, "strings", "s => s.normalize('NFD').length", "lambda s: len(s.encode())"),
    ]
}

fn sandbox_result(lang: Language, case: &Case) -> Value {
    let src = match lang {
        Language::JavaScript => case.js,
        Language::Python => case.py,
    };
    let out = run(
        lang,
        case.op,
        src,
        rows(case.rows),
        &SandboxLimits::default(),
    )
    .unwrap_or_else(|e| panic!("{lang:?} {src:?} on {}: {e}", case.rows));
    serde_json::from_str(&out.rows_json).unwrap()
}

fn direct_python(cases: &[&Case]) -> Vec<Value> {
    // No harness: plain eval of the same source, then the op semantics written out again.
    let script = r#"
import json, sys
cases = json.load(sys.stdin)
out = []
for c in cases:
    ns = {}
    tree_src = c["source"]
    try:
        fn = eval(tree_src, ns)
    except SyntaxError:
        exec(tree_src, ns)
        fn = ns.get("fn") or [v for k, v in ns.items() if callable(v) and not k.startswith("__")][-1]
    rows = c["rows"]
    op = c["op"]
    if op == "map":
        res = [fn(r) for r in rows]
    elif op == "filter":
        res = [r for r in rows if fn(r)]
    elif op == "flat_map":
        res = [y for r in rows for y in fn(r)]
    elif op == "key_by":
        res = [[fn(r), r] for r in rows]
    else:
        acc = rows[0]
        for r in rows[1:]:
            acc = fn(acc, r)
        res = [acc] if rows else []
    out.append(res)
print(json.dumps(out))
"#;
    let input: Vec<Value> = cases
        .iter()
        .map(|c| {
            serde_json::json!({
                "op": c.op.as_str(),
                "source": c.py,
                "rows": serde_json::from_str::<Value>(rows(c.rows)).unwrap(),
            })
        })
        .collect();
    let mut child = std::process::Command::new("python3")
        .args(["-I", "-c", script])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("python3");
    std::io::Write::write_all(
        child.stdin.as_mut().unwrap(),
        serde_json::to_string(&input).unwrap().as_bytes(),
    )
    .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "direct Python evaluation failed");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn test_python_corpus() {
    let corpus = corpus();
    assert!(corpus.len() >= 100, "corpus has {} cases", corpus.len());
    let refs: Vec<&Case> = corpus.iter().collect();
    let direct = direct_python(&refs);
    for (case, expected) in corpus.iter().zip(direct) {
        assert_eq!(
            sandbox_result(Language::Python, case),
            expected,
            "python {:?} on {}",
            case.py,
            case.rows
        );
    }
}

#[test]
fn test_js_corpus() {
    let corpus = corpus();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for case in &corpus {
        let expected = direct_js(case);
        assert_eq!(
            sandbox_result(Language::JavaScript, case),
            expected,
            "js {:?} on {}",
            case.js,
            case.rows
        );
    }
}

fn direct_js(case: &Case) -> Value {
    let op = case.op.as_str();
    let script = format!(
        r#"(() => {{
            const fn = ({src});
            const rows = JSON.parse({rows});
            let res;
            switch ({op:?}) {{
                case 'map': res = rows.map(r => fn(r)); break;
                case 'filter': res = rows.filter(r => fn(r)); break;
                case 'flat_map': res = rows.flatMap(r => fn(r)); break;
                case 'key_by': res = rows.map(r => [fn(r), r]); break;
                default: res = rows.length ? [rows.reduce((a, b) => fn(a, b))] : [];
            }}
            return JSON.stringify(res);
        }})()"#,
        src = case.js,
        rows = serde_json::to_string(rows(case.rows)).unwrap(),
    );
    let mut runtime = deno_core::JsRuntime::new(deno_core::RuntimeOptions::default());
    let value = runtime
        .execute_script("direct.js", script)
        .unwrap_or_else(|e| panic!("direct eval of {:?}: {e}", case.js));
    let context = runtime.main_context();
    let mut hs = deno_core::v8::HandleScope::new(runtime.v8_isolate());
    // SAFETY: `hs` stays on this stack frame and is shadowed by the pinned reference.
    let mut hs = {
        let pinned = unsafe { std::pin::Pin::new_unchecked(&mut hs) };
        pinned.init()
    };
    let hs = &mut hs;
    let ctx_local = deno_core::v8::Local::new(&*hs, context);
    let cs = deno_core::v8::ContextScope::new(hs, ctx_local);
    let local = deno_core::v8::Local::new(&cs, value);
    let text = local.to_rust_string_lossy(&cs);
    serde_json::from_str(&text).unwrap()
}
