"""Partition-level aggregation helpers shipped to workers via cloudpickle.

Each function here is called on the driver to produce a closure that is then
cloudpickle-serialized and sent inside a PythonTaskPayload to workers. Workers
execute the closure against their local partition slice and return a compact
partial result, avoiding large intermediate data transfers to the driver.

Partitions travel as JSON, so a tuple key arrives on the worker as a list, which
is unhashable. Rather than let that surface as an opaque ``TypeError`` (or merge
keys wrongly), every helper checks its keys and raises a clear error for any key
that is not a string, number, boolean or ``None``. Strings and numbers keep their
type through the wire format, so ``1`` and ``"1"`` stay distinct keys.
"""


def _key_checker():
    """Build the key check as a local function.

    Closures shipped to workers are pickled by value only when their helpers are local;
    a module-level helper would be pickled by reference and require this package on the worker.
    """
    def check_key(key):
        if key is None or isinstance(key, (str, int, float, bool)):
            return key
        raise TypeError(
            "unsupported shuffle key of type %s: keys must be str, int, float, bool or None "
            "(tuples and lists become lists on workers and cannot be hashed); "
            "use a string key such as '|'.join(...) instead" % type(key).__name__
        )
    return check_key


check_key = _key_checker()


def make_partial_reduce_fn(f):
    """Return a partition fn that does local reduce_by_key, used as a Map op on workers."""
    check_key = _key_checker()

    def _partial_reduce(partition):
        acc = {}
        for pair in partition:
            k, v = check_key(pair[0]), pair[1]
            acc[k] = f(acc[k], v) if k in acc else v
        return list(acc.items())
    return _partial_reduce


def make_partial_group_fn():
    """Return a partition fn that does local group_by_key, used as a Map op on workers."""
    check_key = _key_checker()

    def _partial_group(partition):
        acc = {}
        for pair in partition:
            k, v = check_key(pair[0]), pair[1]
            if k in acc:
                acc[k].append(v)
            else:
                acc[k] = [v]
        return list(acc.items())
    return _partial_group


def _index_right(right_json, check_key):
    import json as _json
    right = {}
    for p in _json.loads(right_json):
        k = check_key(p[0])
        if k not in right:
            right[k] = []
        right[k].append(p[1])
    return right


def make_join_fn(right_json):
    """Return a partition fn that does inner join against a pre-serialized right side."""
    check_key = _key_checker()
    right = _index_right(right_json, check_key)

    def _join(left_partition):
        result = []
        for pair in left_partition:
            lk, lv = check_key(pair[0]), pair[1]
            if lk in right:
                for rv in right[lk]:
                    result.append([lk, [lv, rv]])
        return result
    return _join


def make_left_outer_join_fn(right_json):
    """Return a partition fn that does left outer join against a pre-serialized right side."""
    check_key = _key_checker()
    right = _index_right(right_json, check_key)

    def _left_outer_join(left_partition):
        result = []
        for pair in left_partition:
            lk, lv = check_key(pair[0]), pair[1]
            if lk in right:
                for rv in right[lk]:
                    result.append([lk, [lv, rv]])
            else:
                result.append([lk, [lv, None]])
        return result
    return _left_outer_join
