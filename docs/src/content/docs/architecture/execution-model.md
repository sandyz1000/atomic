---
title: Execution Model
description: How tasks are registered, dispatched, and protected against binary mismatch.
---

Distributed work in Atomic is a set of compiled functions registered at compile
time and dispatched by string identifier. This page explains how that works and
how the engine prevents a stale worker from producing wrong results.

## Tasks

A task is a plain Rust function annotated with `#[task]`:

```rust
use atomic_compute::task;

#[task]
fn double(x: i32) -> i32 { x * 2 }

rdd.map_task(Double).collect()?;
```

The macro generates a zero-sized struct (`Double`) and submits a `TaskEntry`
through `inventory::submit!`. At startup the engine collects every entry into a
`HashMap<op_id, handler>` named `TASK_REGISTRY`. At dispatch time the worker
looks up the op identifier and calls the handler:

```rust
TASK_REGISTRY.get("myapp::double::a1b2c3d4")(action, payload, data)
```

No closures are serialized. Only the op identifier and the `rkyv`-encoded
partition data travel over the wire.

### Inline tasks

For one-off functions, `task_fn!` produces the same dispatch entry with a
content-hash identifier:

```rust
rdd.map_task(task_fn!(|x: i32| -> i32 { x * 2 }));
```

The identifier is derived from the closure's normalized token text, so it stays
stable across line-number shifts and reformatting, and changes only when the
body changes.

### Captured state

A task can carry data by being a struct with fields:

```rust
#[task]
struct FilterAbove { threshold: f64 }

impl UnaryTask<f64, bool> for FilterAbove {
    fn call(&self, x: f64) -> bool { x > self.threshold }
}

let threshold = compute_on_driver(&data);
rdd.filter_task(FilterAbove { threshold });   // fields encoded in the op payload
```

## Staged pipelines

In distributed mode, narrow transformations do not execute immediately. Each
`_task` call appends an op to a `StagedPipeline`:

```text
parallelize_typed(data, n)
  └─ flat_map_task(Tokenize)  → StagedPipeline { source, ops: [FlatMap] }
       └─ map_task(PairOne)   → StagedPipeline { source, ops: [FlatMap, Map] }
            └─ collect()      → dispatch full chain to workers, collect on driver
```

When an action fires, the whole op chain is sent as one `TaskEnvelope` per
partition. The action methods (`collect`, `count`, `take`, `reduce_task`,
`fold_task`, and the rest) check for a staged pipeline and dispatch it with
`Context::dispatch_pipeline`.

A staged plan is also an RDD node. A transform that cannot run on workers, such as a
closure `map`, reads the plan's result on the driver, so the next `_task` transform
starts a new plan. The source partitions of a plan are encoded on the driver when an
action fires.

### Chained shuffles

A plan whose source is the reduce side of a shuffle does not read its result on the driver
when another shuffle follows. The next shuffle takes the plan as a deferred input and the
scheduler resolves it once the earlier stage has finished. The map tasks of the later
stage are the earlier shuffle's `ShuffleReduce`, the plan's steps and the next
`ShuffleMap`, one task per reduce partition:

```text
parallelize_typed(rows)      driver encodes the source rows once
  └─ map_task(Key)           map stage 1: steps, then ShuffleMap(1)
       └─ reduce_by_key_task
            └─ map_task(Bump)    map stage 2: ShuffleReduce(1), Bump, ShuffleMap(2)
                 └─ sort_by_task
                      └─ collect()   final stage: ShuffleReduce(2), then the rows to the driver
```

Only the source rows and the final result cross the driver. A lost map output of any
shuffle in the chain is rerun from the recipe the scheduler recorded for it, and the
reduce task that failed runs again. See [Shuffle](/architecture/shuffle/#chained-shuffles).

## Failure handling

A worker that panics inside a task fails that task only: the panic is caught and
reported as a `FatalFailure` result, and the worker keeps serving. A malformed frame is
answered with an `Error` frame and ends only its connection.

The driver counts failures per `(stage, partition)`. Task retries and stage resubmits
draw on one budget, `max_task_failures` (default 4); a partition that spends it fails
the job with `MaxTaskFailures`. `job_timeout` bounds a whole job and fails it with
`JobTimeout`. See [Configuration](/guides/configuration/#reliability).

## Dispatch connections

The driver keeps the connections it opens to each worker's task port and sends the next
task over an idle one: up to 64 idle connections per worker, closed after 30 seconds
unused. A worker serves any number of requests on one connection and closes it after 60
idle seconds. An idle connection holds no execution slot; a request takes one of the
worker's `max_tasks` slots only while its task runs. When a pooled connection turns out to
be closed before the worker has sent a byte of its reply, the task is sent again on a new
connection. A worker that closes after each reply, as older builds do, still works; it is
just dialed per task. With a TLS identity the handshake runs once per connection.

A failure to open a connection because this process has no free ephemeral port or file
descriptor is not counted as a worker failure. The dial backs off and retries for about 15
seconds, then fails with `LocalResourceExhausted`.

## Binary version safety

The driver and workers run the same binary, but a worker can be left running an
older build. Two mechanisms catch that.

**Op identifier body hash.** The last segment of every op identifier is a short
FNV-1a hash of the function body tokens, for example `myapp::double::a1b2c3d4`.
If the body changes, the identifier changes, and a worker running the old build
logs a "task not found" error instead of running stale code.

**Registry fingerprint.** `REGISTRY_FINGERPRINT` is a single `u64` computed at
startup by folding every sorted `(op_id, body_hash)` pair with FNV-1a. Workers
advertise their fingerprint in `WorkerCapabilities` during the TCP handshake.
The scheduler compares it against the driver's fingerprint when a worker
registers:

```text
driver fingerprint = 0xdeadbeef...
worker advertises  = 0xdeadbeef...  → proceed
worker advertises  = 0xbadcafe0...  → log error: fingerprint mismatch, redeploy workers
```

The check runs at registration, before any task is dispatched. The scheduler
refuses a worker whose fingerprint differs (`WorkerRejected`) and never sends it a
task. A worker that advertises fingerprint 0, meaning a binary with no version
information, is refused as well unless `allow_unversioned_workers` is set. Tasks
registered by hand (`register_*!`) and built-in tasks contribute a hash derived from
the crate version and the op name, so binaries from different releases disagree.

Two entries that share a task name but are different functions make the binary panic
at startup, instead of dispatching the wrong code.

## Cross-language tasks

Python and JavaScript tasks travel with the job and need no recompilation. They are
code execution on the worker by design; see
[`SECURITY.md`](https://github.com/sandyz1000/atomic/blob/main/SECURITY.md):

- Python functions are serialized with `cloudpickle` and run in a hardened Python
  subprocess on the worker, one per step.
- JavaScript functions are captured as source text and evaluated in a fresh V8
  isolate on the worker.

A worker runs either kind only when code shipping is enabled on it and an auth token is set
(`ATOMIC_ALLOW_CODE_SHIPPING=1`); the sandbox limits the time, memory and output of each step.

Both follow the same per-op dispatch path as native Rust tasks. Use a Rust
`#[task]` when you want native speed and the compile-time dispatch guarantee;
use the Python or JavaScript path for dynamic logic that changes often.

| Change | Requires worker redeploy? |
|---|---|
| Modify a Python task | No — sent in the task envelope |
| Modify a JavaScript task | No — sent in the task envelope |
| Modify a Rust `#[task]` | Yes — compiled into the binary |
| Add scheduler or shuffle code | Yes — compiled into the binary |

## Persist and cache

`cache()` and `persist(level)` wrap an RDD in a `CachedRdd<T>`. The first action
computes each partition and stores it; later actions read from the store instead
of recomputing the DAG.

```text
rdd.map_task(Double).cache()

action 1: collect()
  CachedRdd::compute(p0) → miss → compute → store → return
action 2: count()
  CachedRdd::compute(p0) → hit  → return from store, no recompute
```

The cached type needs only `Data + Clone + 'static` — no serialization bounds.
The partition store is a process-wide singleton keyed by `(rdd_id, partition)`;
RDD identifiers are globally unique, so multiple contexts in one process share
the store safely.
