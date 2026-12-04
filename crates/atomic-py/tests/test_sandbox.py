"""Sandboxed execution of agent-written Python (`sandbox_transform` and friends)."""

import json

import atomic_compute as ac


def run(op, source, rows, limits=None):
    out = ac.sandbox_transform("python", op, source, json.dumps(rows), limits)
    return json.loads(out)


def test_map_ok():
    result = run("map", "lambda x: x * 2", [1, 2, 3])
    assert result["ok"] is True
    assert result["rows"] == [2, 4, 6]
    assert (result["rowsIn"], result["rowsOut"]) == (3, 3)


def test_filter_wrong_type_is_error():
    result = run("filter", "lambda x: 'yes'", [1])
    assert result["ok"] is False
    assert result["error"]["kind"] == "wrong_return_type"
    assert result["error"]["rowIndex"] == 0


def test_runtime_error_located():
    source = "def fn(x):\n    if x == 2:\n        raise ValueError('boom')\n    return x\n"
    result = run("map", source, [1, 2, 3])
    error = result["error"]
    assert error["kind"] == "runtime"
    assert (error["line"], error["rowIndex"]) == (3, 1)
    assert error["column"] is not None


def test_import_allowlist():
    result = run("map", "import os\nfn = lambda x: os.getcwd()", [1])
    assert result["error"]["kind"] == "rejected"
    assert result["error"]["line"] == 1


def test_timeout_kills_job():
    source = "def fn(x):\n    while True:\n        pass\n"
    result = run("map", source, [1], json.dumps({"timeoutMs": 300}))
    assert result["error"]["kind"] == "timeout"
    assert run("map", "lambda x: x", [7])["rows"] == [7]


def test_dry_run_samples():
    rows = json.dumps(list(range(500)))
    out = json.loads(ac.sandbox_dry_run("python", "map", "lambda x: x", rows))
    assert out["rowsIn"] == 100
    out = json.loads(ac.sandbox_dry_run("python", "map", "lambda x: x", rows, 5))
    assert out["rowsIn"] == 5


def test_validate_source():
    assert json.loads(ac.sandbox_validate("python", "lambda x: x"))["ok"] is True
    bad = json.loads(ac.sandbox_validate("python", "def fn(:"))
    assert bad["error"]["kind"] == "syntax"


def test_unknown_op_is_error():
    result = run("sort", "lambda x: x", [1])
    assert result["error"]["kind"] == "invalid_input"
