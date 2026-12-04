"""Shuffle keys keep their type through the JSON wire format, or are rejected (C11)."""

import json

import pytest
import atomic_compute
from atomic_compute import _pair_helpers as helpers


def through_wire(rows):
    """What a worker sees: the partition after a JSON round trip."""
    return json.loads(json.dumps(rows))


def test_int_and_str_keys_stay_distinct():
    fn = helpers.make_partial_group_fn()
    result = dict(fn(through_wire([(1, "a"), ("1", "b"), (1, "c")])))
    assert result == {1: ["a", "c"], "1": ["b"]}


def test_reduce_keeps_key_types():
    fn = helpers.make_partial_reduce_fn(lambda a, b: a + b)
    result = dict(fn(through_wire([(1, 1), ("1", 10), (1, 2)])))
    assert result == {1: 3, "1": 10}


def test_tuple_key_rejected_clearly():
    fn = helpers.make_partial_reduce_fn(lambda a, b: a + b)
    with pytest.raises(TypeError, match="unsupported shuffle key of type list"):
        fn(through_wire([((1, 2), 1)]))


def test_join_rejects_tuple_key():
    with pytest.raises(TypeError, match="unsupported shuffle key"):
        helpers.make_join_fn(json.dumps([[[1, 2], "x"]]))


def test_local_tuple_keys_work():
    ctx = atomic_compute.Context(default_parallelism=2)
    pairs = ctx.parallelize([((1, 2), 1), ((1, 2), 2), ((3, 4), 5)])
    assert dict(pairs.reduce_by_key(lambda a, b: a + b).collect()) == {(1, 2): 3, (3, 4): 5}


def test_local_int_str_keys():
    ctx = atomic_compute.Context(default_parallelism=2)
    pairs = ctx.parallelize([(1, "a"), ("1", "b"), (1, "c")])
    grouped = dict(pairs.group_by_key().collect())
    assert grouped == {1: ["a", "c"], "1": ["b"]}


def test_group_by_key_n_partitions():
    ctx = atomic_compute.Context(default_parallelism=2)
    grouped = ctx.parallelize([(1, "a"), (2, "b")]).group_by_key_n(5)
    assert grouped.num_partitions() == 5


def test_sort_by_key_range():
    ctx = atomic_compute.Context(default_parallelism=2)
    ordered = ctx.parallelize([(3, "c"), (1, "a"), (2, "b")]).sort_by_key_range(2)
    assert ordered.collect() == [(1, "a"), (2, "b"), (3, "c")]
    assert ordered.num_partitions() == 2
