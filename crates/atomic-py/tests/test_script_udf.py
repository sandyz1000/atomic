"""Script UDFs on SqlContext: scalar functions shipped as Python source, evaluated in the sandbox.

JavaScript UDFs need the V8 runtime, which this wheel does not embed: they are refused with
``script_kind == "unavailable"``. The Node binding runs them.

Run with:  maturin develop && pytest tests/test_script_udf.py -v
"""

import json

import pytest
from atomic_compute import SqlContext, SqlError, SqlScriptUdfError


@pytest.fixture
def orders(tmp_path):
    path = tmp_path / "orders.csv"
    lines = ["id,region,amount"]
    lines += [f"{i},{'east' if i % 2 == 0 else 'west'},{i * 10}" for i in range(1, 21)]
    path.write_text("\n".join(lines) + "\n")
    ctx = SqlContext()
    ctx.register_csv("orders", str(path))
    return ctx


def test_registers_and_returns_signature(orders):
    info = orders.register_script_udf(
        "taxed", "python", "lambda a, b: a * b", ["int64", "float64"], "float64"
    )
    assert info == {
        "name": "taxed",
        "language": "python",
        "arg_types": ["int64", "float64"],
        "return_type": "float64",
    }


def test_callable_from_sql_and_distributed(orders):
    orders.register_script_udf("bump", "python", "lambda a: a + 1", ["int64"], "int64")

    rows = orders.sql("SELECT bump(id) AS b FROM orders WHERE id <= 2 ORDER BY id").collect()
    staged = orders.sql_distributed("SELECT SUM(bump(id)) AS s FROM orders")

    assert rows == [{"b": 2}, {"b": 3}]
    assert staged["rows"] == [{"s": 230}]
    assert staged["placement"] == "driver"


def test_def_form_and_null(orders):
    orders.register_script_udf(
        "orzero",
        "python",
        "def fn(a):\n    return 0 if a is None else a\n",
        ["int64"],
        "int64",
    )
    result = orders.sql_distributed("SELECT orzero(CAST(NULL AS BIGINT)) AS z")
    assert result["rows"] == [{"z": 0}]


def test_syntax_error_has_position(orders):
    with pytest.raises(SqlScriptUdfError) as caught:
        orders.register_script_udf("broken", "python", "def fn(a):\n    return a +\n", ["int64"], "int64")
    assert caught.value.kind == "script_udf"
    assert caught.value.script_kind == "syntax"
    assert caught.value.line == 2


def test_import_allowlist(orders):
    with pytest.raises(SqlScriptUdfError) as caught:
        orders.register_script_udf(
            "peek", "python", "import os\nfn = lambda a: os.getcwd()", ["int64"], "int64"
        )
    assert caught.value.script_kind == "rejected"


def test_nested_type_and_bad_name(orders):
    with pytest.raises(SqlScriptUdfError) as nested:
        orders.register_script_udf("f", "python", "lambda a: a", ["list<int64>"], "int64")
    with pytest.raises(SqlScriptUdfError) as name:
        orders.register_script_udf("Bad Name", "python", "lambda a: a", ["int64"], "int64")
    assert nested.value.script_kind == "unsupported_type"
    assert name.value.script_kind == "invalid_spec"


def test_js_unavailable_here(orders):
    with pytest.raises(SqlScriptUdfError) as caught:
        orders.register_script_udf("js_fn", "js", "a => a", ["int64"], "int64")
    assert caught.value.script_kind == "unavailable"


def test_failing_row_is_typed(orders):
    orders.register_script_udf("half", "python", "lambda a: a / 2", ["int64"], "int64")
    with pytest.raises(SqlScriptUdfError) as caught:
        orders.sql_distributed("SELECT half(id) FROM orders")
    assert caught.value.script_kind == "bad_value"
    assert "row 0" in str(caught.value)


def test_hostile_function_keeps_serving(orders):
    orders.register_script_udf("fine", "python", "lambda a: a", ["int64"], "int64")
    orders.register_script_udf(
        "spin",
        "python",
        "def fn(a):\n    while True:\n        pass\n",
        ["int64"],
        "int64",
        limits_json='{"timeoutMs": 500}',
    )
    orders.register_script_udf("bomb", "python", "lambda a: 'x' * (10 ** 11)", ["int64"], "utf8")
    with pytest.raises(SqlScriptUdfError) as spun:
        orders.sql_distributed("SELECT spin(id) FROM orders")
    with pytest.raises(SqlScriptUdfError) as bombed:
        orders.sql_distributed("SELECT bomb(id) FROM orders")
    assert spun.value.script_kind == "timeout"
    assert bombed.value.script_kind == "memory_limit"
    assert orders.sql_distributed("SELECT fine(id) AS v FROM orders WHERE id = 1")["rows"] == [{"v": 1}]


def test_dry_run(orders):
    out = orders.dry_run_script_udf(
        "add", "python", "lambda a, b: a + b", ["int64", "int64"], "int64", "[[1, 2], [3, 4]]"
    )
    assert json.loads(out) == [3, 7]
    with pytest.raises(SqlScriptUdfError) as caught:
        orders.dry_run_script_udf("Bad", "python", "lambda a: a", ["int64"], "int64", "[[1]]")
    assert caught.value.script_kind == "invalid_spec"
    with pytest.raises(SqlScriptUdfError) as failing:
        orders.dry_run_script_udf("one", "python", "lambda a: 1 // a", ["int64"], "int64", "[[1], [0]]")
    assert failing.value.row_index == 1
    assert issubclass(SqlScriptUdfError, SqlError)
