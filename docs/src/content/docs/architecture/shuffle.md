---
title: Shuffle
description: How Atomic redistributes data across partitions between stages.
---

A shuffle redistributes data so that all records with the same key land in the
same partition. Operations like `reduce_by_key`, `group_by_key`, `join`, and
`sort_by_key` need a shuffle. This page describes how the engine plans and runs
one.

## Lazy construction

Shuffle operations are lazy. `reduce_by_key` and `group_by_key` build a
`ShuffleDependency` and a `ShuffledRdd`, then return without doing work.
Execution starts when an action fires. The scheduler splits the DAG at the
shuffle boundary into a map stage and a reduce stage.

## Distributed flow

```text
1. Driver detects every ShuffleDependency in the RDD DAG and dispatches the stages map
   side first.
2. For each stage the driver builds the map tasks' input. A source the driver owns
   (parallelize, closures) is encoded as rkyv (K, V) bytes. The reduce side of an earlier
   shuffle is not encoded: each map task's input is its reduce partition number.
3. Driver sends one task per input partition: the staged steps, then ShuffleMap.
4. Worker: [ShuffleReduce] → staged steps → decode (K, V) → partition by key → write
   buckets to the shuffle cache.
5. Worker returns its shuffle server address in the task result.
6. Driver registers the addresses with the MapOutputTracker.
7. The reduce stage is one ShuffleReduce task per reduce partition. The scheduler binds the
   map output locations into each task when it dispatches it. The worker fetches its bucket
   from every map output through its own ShuffleFetcher and applies the registered reduce.
```

Shuffle data is stored in the worker's in-memory shuffle cache and served by a
per-worker HTTP server. A reduce task that a worker runs pulls its buckets from the other
workers over their shuffle servers; there is no push. With an auth token configured, the
shuffle server requires `Authorization: Bearer <token>`; with TLS configured, the server
requires a client certificate and fetches use `https`, and a fetch from an `http://` peer is
refused. The map-output lookup is secured the same way.

## Reduce kinds on workers

The registered reduce of a shuffle is selected by `ReduceKind` in the `ShuffleReduce` step
and run by a handler in the task registry, so it is part of the registry fingerprint.

| Kind | Operations | Registration |
|---|---|---|
| `Merge` | `reduce_by_key_task`, `fold_by_key_task`, `aggregate_by_key_task` (map-side combined form) | `register_shuffle_map!(K, V)` |
| `Group` | `group_by_key`, `group_by_key_n` | `register_shuffle_map!(K, V)` |
| `Passthrough` | `partition_by_named` | `register_shuffle_map!(K, V)` |
| `Sort` | `sort_by_key`, `sort_by_task`, `repartition_and_sort` | `register_sort_shuffle_map!(K, V)` |
| `Keys` | `distinct` | `register_shuffle_map!(T, ())` |
| `Join` | `join`, `left_outer_join`, `right_outer_join`, `full_outer_join`, `cogroup`, `subtract_by_key` | `register_join!(K, V, W)` |
| `Join` (set kinds) | `subtract`, `intersection` | `register_shuffle_map!(T, ())` |

A join task carries two inputs: the left shuffle in the payload's own fields and the right
shuffle in `others`. Both sides are hash-partitioned alike, so task `r` reads bucket `r` of
each and combines the values key by key.

Everything else reduces on the driver, in `ShuffledRdd::compute`: closure reducers
(`reduce_by_key`, `combine_by_key`, `aggregate_by_key` with closures), an unnamed
`partition_by`, the closure `sort_by`, joins of a type pair without `register_join!`, and
reducers whose registered task carries bound parameters. A closure cannot be shipped, so these
are on the driver by design.

## Chained shuffles

A shuffle whose input is the reduce side of an earlier shuffle, possibly through `_task`
steps, has a deferred input: `ShuffleDependency` holds a plan instead of encoded rows, and the
scheduler resolves it when it dispatches the stage, after the earlier stage has finished. The
map tasks of the later stage are `ShuffleReduce(k)`, the `_task` steps in between, and
`ShuffleMap(k + 1)`, one per reduce partition of `k`. They run on any worker, which fetches
the buckets it needs from the others. The rows of the intermediate stages never reach the
driver. Source rows the driver owns are still encoded on the driver, and a closure transform
between two shuffles puts that hop back on the driver.

`atomic_data::shuffle::traffic::snapshot()` counts the bytes of shuffle data a process
decodes and encodes. On the driver of a chain that stays on workers both counters stay at
zero; `tests/test_chain_cluster.rs` asserts it for a chain of three `reduce_by_key_task` shuffles and for a merge, join and sort chain.

A sort needs the key distribution before its map stage runs, so it samples up to 20 keys per
partition first. When a `_task` pipeline or an earlier shuffle feeds it, the workers sample
and return only those keys (`sampled` in the traffic counters); otherwise the driver reads
the partitions' heads.

Fetches reuse HTTP/1.1 keep-alive connections. A connection whose response was read
completely goes back to a process-wide pool keyed by server, up to 64 idle per server and
for at most 30 seconds, so a reduce stage dials each server about once rather than once per
bucket. A pooled connection that the server closed while idle is replaced at once without
using up a retry. A connect that fails because this process has no free port or descriptor
backs off and retries, and ends in a `local resource exhaustion` error instead of a lost
map output.

A map-output lookup waits up to `ATOMIC_MAP_OUTPUT_WAIT_SECS` (default 30) for a
registered shuffle to receive locations. A reduce partition that draws from more than
`ATOMIC_REDUCE_SPILL_THRESHOLD_RUNS` (default 64) map outputs reads them as
disk-spilled lazy runs.

## Shuffle types

| Type | Crate | Role |
|---|---|---|
| `ShuffleDependency` | `atomic-data` | Shuffle edge in the RDD DAG (erased; typed source is `TypedShuffle`) |
| `ShuffledRdd` | `atomic-compute` | Reduce-side RDD; fetches and merges on compute |
| `ShuffleManager` | `atomic-data` | Per-worker HTTP server for shuffle reads |
| `ShuffleFetcher` | `atomic-data` | HTTP client with exponential-backoff retry |
| `MapOutputTracker` | `atomic-data` | Tracks which worker holds which shuffle bucket |
| `DashMapShuffleCache` | `atomic-data` | Lock-free in-memory bucket store |

## Sort-based shuffle

Below a configurable threshold, each map task writes one bucket entry per reduce
partition. Above the threshold (`ATOMIC_SORT_SHUFFLE_THRESHOLD`, default 200),
each map task writes a consolidated layout instead — one data blob plus one
offset index — which avoids the file and entry explosion on wide shuffles. The
shuffle cache serves a partition's slice with a ranged read, so the reduce
client is unchanged.

When the key type is `Ord` (for example through `sort_by_key`), the map side
writes sorted runs and the reduce side sorts or k-way merges them instead of
building a hash map. For distributed sort, register the sorted handler with
`register_sort_shuffle_map!(K, V)`; the partitioner is shipped to workers as a
serializable spec, so workers partition with the RDD's real partitioner and the
output is globally ordered. The same registration adds the sort reduce, so each
range partition is also sorted on the worker that reduces it.

## Adaptive coalescing

When `ATOMIC_COALESCE_SHUFFLE_THRESHOLD_BYTES` is set, the scheduler queries the
shuffle cache for bucket sizes after the map stage and merges small reduce
partitions. The coalesced partition count is stored in the `MapOutputTracker`,
and `ShuffledRdd` uses it when computing the reduce stage.

## Fault recovery

A reduce task that cannot fetch a bucket from a dead worker reports `FetchFailed` for that
map id. A reduce task of the final stage reaches the scheduler's event loop, which
invalidates the map output, marks the producing map stage failed, and recomputes only the
lost partition on a live worker. A map task that starts with a `ShuffleReduce` (the later
stage of a chain) is handled inside the scheduler: it reruns every map output the dead server
held for the shuffle it was reading, from the recipe (steps and sources) recorded when that
stage was dispatched, then runs the reader again with fresh locations. A rerun task reads a
still earlier shuffle, so a lost output there is recovered the same way, down to the first
shuffle. A lost output reruns once however many readers failed on it, and a stage does not
restart as a whole. `Context::map_stage_stats()` reports, for each shuffle, its map tasks,
dispatches, recovered outputs and stage restarts.

When a heartbeat detects a worker death, the scheduler proactively unregisters every
map output that worker held, so the next reduce attempt recomputes from lineage
rather than retrying a dead address. Each map partition has one failure budget,
`max_task_failures`, shared by task retries and stage resubmits. A partition that spends
it fails the stage with `MaxTaskFailures`. A reader that keeps losing outputs gives up
after eight recoveries. If no live worker can recompute a lost partition, the job fails with
`JobAborted`.
