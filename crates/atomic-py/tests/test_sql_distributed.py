"""Distributed SQL tests for atomic-py, run in local mode.

A context without workers runs the staged plan in this process (``placement == "driver"``).
A real cluster needs workers built from the same binary as the extension module, which the
Rust integration suite covers (``tests/test_sql_cluster.rs``).

Run with:  maturin develop && pytest tests/test_sql_distributed.py -v
"""

import atomic_compute
import pytest
from atomic_compute import (
    Context,
    SqlContext,
    SqlError,
    SqlMemoryLimitError,
    SqlNotAllowedError,
    SqlRowLimitError,
    SqlTimeoutError,
)


@pytest.fixture
def orders(tmp_path):
    path = tmp_path / "orders.csv"
    lines = ["id,region,amount"]
    lines += [f"{i},{'east' if i % 2 == 0 else 'west'},{i * 10}" for i in range(1, 101)]
    path.write_text("\n".join(lines) + "\n")
    ctx = SqlContext()
    ctx.register_csv("orders", str(path))
    return ctx


def test_result_shape(orders):
    result = orders.sql_distributed(
        "SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM orders GROUP BY region ORDER BY region"
    )
    assert result["rows"] == [
        {"region": "east", "total": 25500, "n": 50},
        {"region": "west", "total": 25000, "n": 50},
    ]
    assert result["row_count"] == 2
    assert [name for name, _ in result["schema"]] == ["region", "total", "n"]
    assert result["placement"] == "driver"
    assert "Stage 1" in result["plan"]
    assert result["stages"] == []


def test_rows_match_sql_collect(orders):
    query = "SELECT id, amount FROM orders WHERE amount > 500 ORDER BY id"
    assert orders.sql_distributed(query)["rows"] == orders.sql(query).collect()


def test_with_compute_context(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("k,v\na,1\nb,2\na,3\n")
    ctx = SqlContext(Context(default_parallelism=2))
    ctx.register_csv("t", str(path))
    result = ctx.sql_distributed("SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY k")
    assert result["rows"] == [{"k": "a", "s": 4}, {"k": "b", "s": 2}]
    assert result["placement"] == "driver"


def test_row_cap_raises_row_limit(orders):
    with pytest.raises(SqlRowLimitError) as caught:
        orders.sql_distributed("SELECT id FROM orders", max_rows=10)
    assert caught.value.kind == "row_limit"
    assert isinstance(caught.value, SqlError)


def test_row_cap_at_limit(orders):
    result = orders.sql_distributed("SELECT id FROM orders ORDER BY id LIMIT 10", max_rows=10)
    assert result["row_count"] == 10


def test_timeout_raises_timeout():
    with pytest.raises(SqlTimeoutError) as caught:
        SqlContext().sql_distributed(
            "SELECT sum(value) FROM generate_series(1, 50000000000)", timeout_ms=200
        )
    assert caught.value.kind == "timeout"


def test_memory_raises_memory_limit():
    with pytest.raises(SqlMemoryLimitError) as caught:
        SqlContext().sql_distributed(
            "SELECT value FROM generate_series(1, 2000000) ORDER BY value DESC",
            memory_bytes=16 * 1024,
        )
    assert caught.value.kind == "memory_limit"


@pytest.mark.parametrize("name", ["max_rows", "timeout_ms", "memory_bytes"])
def test_zero_limit_rejected(orders, name):
    with pytest.raises(ValueError, match=name):
        orders.sql_distributed("SELECT 1", **{name: 0})


def test_unknown_table_is_plain_sql_error(orders):
    with pytest.raises(SqlError) as caught:
        orders.sql_distributed("SELECT * FROM missing_table")
    assert caught.value.kind == "sql"


def test_read_only_policy(orders, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    for statement in [
        "CREATE TABLE copy_of AS SELECT * FROM orders",
        "DROP TABLE orders",
        "INSERT INTO orders VALUES (1, 'x', 1)",
        f"COPY (SELECT 1) TO '{out}/out.csv'",
        "SET datafusion.execution.batch_size = 1",
    ]:
        with pytest.raises(SqlNotAllowedError) as caught:
            orders.sql_distributed(statement)
        assert caught.value.kind == "not_allowed"
        with pytest.raises(SqlError):
            orders.explain_stages(statement)
    assert list(out.iterdir()) == []


def test_explain_stages(orders):
    plan = orders.explain_stages("SELECT region, SUM(amount) FROM orders GROUP BY region")
    assert "Stage 1" in plan
    assert "mode=Partial" in plan


def test_exceptions_exported():
    for name in [
        "SqlError",
        "SqlMemoryLimitError",
        "SqlRowLimitError",
        "SqlTimeoutError",
        "SqlDriverOnlyError",
        "SqlUnsupportedError",
        "SqlNotAllowedError",
        "SqlCancelledError",
        "SqlStageError",
        "SqlDistributedError",
    ]:
        assert issubclass(getattr(atomic_compute, name), atomic_compute.SqlError)
