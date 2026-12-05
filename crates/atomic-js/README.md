# @atomic-compute/js

Distributed RDD API for **Node.js** and **TypeScript**, backed by the Atomic Rust
engine via [napi-rs](https://napi.rs).

- **Full TypeScript support** — generic `RDD<T>` with end-to-end type inference
- **Local mode** — eager execution on Node.js threads; no worker setup required
- **Distributed mode** — lazy pipeline dispatch to Rust workers over TCP
- **V8 runtime on workers** — JavaScript functions are serialized as source strings and executed
  inside a V8 runtime embedded in the worker binary

> **Recommended runner for TypeScript jobs:** [`tsx`](https://tsx.is) or `ts-node`.
> Both transpile TypeScript before functions are captured, so TypeScript syntax never reaches
> workers — type-annotated functions work transparently.

---

## Build

```bash
# Recommended: build via napi CLI (produces atomic_js.node next to this file)
cd crates/atomic-js
npm install
npm run build

# Alternative: build via cargo (produces atomic_js.node in target/release/)
cargo build --release -p atomic-js
```

---

## Quick Start — TypeScript

```typescript
import { Context } from '@atomic-compute/js';

const ctx = new Context();

const result = ctx
  .parallelize([1, 2, 3, 4, 5, 6, 7, 8], 4)  // RDD<number>
  .filter((x: number) => x % 2 === 0)          // RDD<number>
  .map((x: number) => x * x)                   // RDD<number>
  .collect();                                   // number[]

console.log(result);  // [4, 16, 36, 64]
```

Run with `tsx` (no compile step needed):

```bash
npx tsx job.ts
```

---

## Quick Start — JavaScript

```javascript
const { Context } = require('@atomic-compute/js');

const ctx = new Context();
const result = ctx
  .parallelize([1, 2, 3, 4, 5, 6, 7, 8], 4)
  .filter(x => x % 2 === 0)
  .map(x => x * x)
  .collect();

console.log(result);  // [4, 16, 36, 64]
```

```bash
node job.js
```

---

## Job Submission (TypeScript)

Write a self-contained TypeScript file and run it with `tsx`.

```typescript
// word_count.ts
import { Context } from '@atomic-compute/js';

const ctx = new Context();

const wordCounts = ctx
  .textFile('data.txt')                                           // RDD<string>
  .flatMap((line: string) => line.split(/\s+/))                  // RDD<string>
  .map((word: string): [string, number] => [word, 1])            // RDD<[string, number]>
  .reduceByKey((a: number, b: number) => a + b)                  // RDD<[string, number]>
  .collect();                                                     // [string, number][]

wordCounts
  .sort(([a], [b]) => a.localeCompare(b))
  .forEach(([word, count]) => console.log(`${word.padEnd(20)} ${count}`));
```

**Local execution:**

```bash
npx tsx word_count.ts
```

**Distributed execution** (same code, different environment):

```bash
# Start workers first (each runs the same atomic-worker binary)
RUST_LOG=info ./target/release/atomic-worker --worker --port 10001 &
RUST_LOG=info ./target/release/atomic-worker --worker --port 10002 &

# Submit the job
# Workers are read from ~/hosts.conf:
#   master = "127.0.0.1:10000"
#   slaves = ["atomic@127.0.0.1:10001", "atomic@127.0.0.1:10002"]
ATOMIC_DEPLOYMENT_MODE=distributed \
ATOMIC_LOCAL_IP=127.0.0.1 \
npx tsx word_count.ts
```

TypeScript functions are transpiled to JavaScript by `tsx` before `.map()` / `.filter()` etc.
are called. The JavaScript source string — not TypeScript — is what the worker receives.

---

## TypeScript Type Inference

The generic `RDD<T>` class tracks element types through the full pipeline:

```typescript
const ctx = new Context();

// Type flows through transformations
const lines: RDD<string>         = ctx.textFile('data.txt');
const words: RDD<string>         = lines.flatMap(l => l.split(' '));
const pairs: RDD<[string,number]>= words.map(w => [w, 1] as [string, number]);
const counts: [string, number][] = pairs
  .reduceByKey((a, b) => a + b)
  .collect();

// Pair-specific operations are typed with conditional this-types
const rdd: RDD<readonly [string, number]> = ctx.parallelize([['a', 1], ['b', 2]] as const);
rdd.mapValues(v => v * 10)            // RDD<readonly [string, number]>
rdd.groupByKey()                      // RDD<readonly [string, readonly number[]]>
rdd.reduceByKey((a, b) => a + b)      // RDD<readonly [string, number]>
```

---

## API Reference

### `Context`

| Method | Returns | Description |
|--------|---------|-------------|
| `new Context(parallelism?)` | `Context` | Create a context. `parallelism` defaults to CPU count. |
| `.parallelize(data, partitions?)` | `RDD<T>` | Distribute a JS/TS array as an RDD |
| `.textFile(uri)` | `RDD<string>` | Read a local file or `s3://bucket/key` (requires `s3` feature) |
| `.range(start, end, step?, partitions?)` | `RDD<number>` | Integer range `[start, end)` |
| `.defaultParallelism()` | `number` | Default partition count |

### `Context` — Additional methods (Phase 4)

| Method | Returns | Description |
| --- | --- | --- |
| `.broadcast(value)` | `BroadcastVar` | Broadcast a JSON-serializable value to all tasks |
| `.accumulator(zero)` | `Accumulator` | Create a counter/accumulator starting at `zero` |
| `.stop()` | `void` | Graceful shutdown |

### `BroadcastVar`

```typescript
const bv = ctx.broadcast({ threshold: 10 });
rdd.filter(x => x > bv.value().threshold);
```

| Method | Returns | Description |
| --- | --- | --- |
| `.value()` | `unknown` | Return the broadcast value |

### `Accumulator`

```typescript
const acc = ctx.accumulator(0);
rdd.forEach(x => acc.add(x));
console.log(acc.value()); // sum of all elements
```

| Method | Returns | Description |
| --- | --- | --- |
| `.add(delta)` | `void` | Add delta (number, array append, or string concat) |
| `.value()` | `unknown` | Return the current accumulated value |
| `.reset()` | `void` | Reset to the initial zero value |

---

### `RDD<T>` — Transformations

All transformations return a new `RDD`. In local mode they execute eagerly; in distributed mode
they are staged and dispatched together when an action is called.

| Method | Returns | Description |
| --- | --- | --- |
| `.map<U>(f)` | `RDD<U>` | Apply `f` to each element |
| `.filter(predicate)` | `RDD<T>` | Keep elements where `predicate(x)` is truthy |
| `.flatMap<U>(f)` | `RDD<U>` | Apply `f` and flatten; `f` must return an array |
| `.mapValues<K,V,W>(f)` | `RDD<[K,W]>` | Map over value in `[key, value]` pairs |
| `.flatMapValues<K,V,W>(f)` | `RDD<[K,W]>` | FlatMap over value in `[key, value]` pairs |
| `.keyBy<K>(f)` | `RDD<[K, T]>` | Produce `[f(x), x]` pairs |
| `.groupBy<K>(f)` | `RDD<[K, T[]]>` | Group by `f(element)` |
| `.groupByKey<K,V>()` | `RDD<[K, V[]]>` | Group `[key, value]` pairs by key |
| `.reduceByKey<K,V>(f)` | `RDD<[K, V]>` | Aggregate values per key with `f(acc, v)` |
| `.join(other)` | `RDD<[K,[V1,V2]]>` | Inner join on pair RDDs |
| `.leftOuterJoin(other)` | `RDD<[K,[V1,V2\|null]]>` | Left outer join |
| `.sortByKey(ascending?)` | `RDD<T>` | Sort pair RDD by key |
| `.sortBy(keyFn, ascending?)` | `RDD<T>` | Sort by key function |
| `.glom()` | `T[][]` | Collect each partition as a sublist |
| `.union(other)` | `RDD<T>` | Concatenate two RDDs |
| `.zip<U>(other)` | `RDD<[T, U]>` | Zip two equal-length RDDs element-wise |
| `.cartesian<U>(other)` | `RDD<[T, U]>` | Cartesian product |
| `.distinct()` | `RDD<T>` | Remove duplicates |
| `.subtract(other)` | `RDD<T>` | Elements in self but not in other |
| `.intersection(other)` | `RDD<T>` | Elements in both RDDs |
| `.mapPartitions(f)` | `RDD<U>` | Apply `f` to each partition array |
| `.coalesce(n)` | `RDD<T>` | Reduce to `n` logical partitions |
| `.repartition(n)` | `RDD<T>` | Change partition count |
| `.cache()` / `.persist()` / `.unpersist()` | `RDD<T>` | Cache hints (no-op in local mode) |
| `.checkpoint(path)` | `RDD<T>` | Write to `{path}/checkpoint.json`; truncate lineage |

### `RDD<T>` — Actions

| Method | Returns | Description |
| --- | --- | --- |
| `.collect()` | `T[]` | Return all elements as an array |
| `.count()` | `number` | Count all elements |
| `.first()` | `T` | Return the first element |
| `.take(n)` | `T[]` | Return the first `n` elements |
| `.reduce(f)` | `T` | Aggregate with `f(acc, x)` |
| `.fold(zero, f)` | `T` | Aggregate with an initial value |
| `.aggregate(zero, seqFn, combFn)` | `T` | Two-phase aggregation |
| `.forEach(f)` | `void` | Call `f(x)` for each element |
| `.forEachPartition(f)` | `void` | Call `f(partition)` for each partition |
| `.countByValue()` | `Record<string, number>` | Count by value |
| `.countByKey()` | `Record<string, number>` | Count by key for pair RDDs |
| `.isEmtpy()` | `boolean` | `true` if the RDD is empty |
| `.max(comparator?)` / `.min(comparator?)` | `T` | Max/min element |
| `.top(n, comparator?)` / `.takeOrdered(n, comparator?)` | `T[]` | Top/bottom n |
| `.saveAsTextFile(uri)` | `void` | Write elements to a local file or `s3://bucket/prefix/part-0` (requires `s3` feature) |

### `RDD<T>` — Properties

| Property | Type | Description |
| --- | --- | --- |
| `.numPartitions` | `number` | Number of logical partitions |

---

### Graph

```typescript
import { Graph } from '@atomic-compute/js';

const g = new Graph(
  [[1, 1.0], [2, 1.0], [3, 1.0]],          // [id, weight]
  [[1, 2, 1.0], [2, 3, 1.0], [3, 1, 1.0]], // [src, dst, weight]
);

const ranks = g.pageRank(20, 0.15);
// { '1': 0.33, '2': 0.33, '3': 0.33 }
```

| Method | Returns | Description |
| --- | --- | --- |
| `new Graph(vertices, edges)` | `Graph` | Construct from `[[id,w]]` and `[[src,dst,w]]` |
| `.numVertices()` | `number` | Vertex count |
| `.numEdges()` | `number` | Edge count |
| `.pageRank(numIter, resetProb)` | `Record<string, number>` | PageRank score per vertex |
| `.connectedComponents()` | `Record<string, number>` | Component label per vertex |
| `.stronglyConnectedComponents()` | `Record<string, number>` | SCC label per vertex |
| `.labelPropagation(maxIter)` | `Record<string, number>` | Community label per vertex |
| `.triangleCount()` | `Record<string, number>` | Triangle count per vertex |
| `.shortestPath(landmarks)` | `Record<string, Record<string, number>>` | Distance from each landmark |
| `.runPregelF64(initialMsg, maxIter, vprog, sendMsg, mergeMsg)` | `Graph` | Custom Pregel computation (see below) |

> **Note:** Vertex IDs are returned as string keys in JS objects (e.g. `"1"`, `"2"`).

#### Custom Pregel programs

```typescript
// Propagate minimum vertex ID to all reachable vertices.
const result = g.runPregelF64(
  Infinity,
  10,
  (vid: number, vd: number, msg: number) => Math.min(vd, msg),
  // sendMsg(srcId, srcData, dstId, dstData, edgeData) => [targetId, message][]
  (_si: number, sd: number, di: number, dd: number) =>
    sd < dd ? [[di, sd]] : [],
  (a: number, b: number) => Math.min(a, b)
);
const verts = result.vertices();  // [number, number][] — [vertexId, weight]
```

All vertex data, edge data, and messages are `number`. `sendMsg` returns an array of
`[targetVertexId, message]` pairs; use `srcId` or `dstId` as the target.

---

### Streaming

```typescript
import { StreamingContext } from '@atomic-compute/js';

const ssc = new StreamingContext(0.1);
const [stream, queue] = ssc.testQueueStream();

const results: unknown[] = [];
ssc.foreachRdd(
  stream.map((x: number) => x * 2),
  (batch: unknown[]) => results.push(...batch),
);

queue.push([1, 2, 3]);
ssc.runOneBatch();
// results === [2, 4, 6]
```

**`StreamingContext` methods:**

| Method | Description |
| --- | --- |
| `new StreamingContext(batchSecs)` | Create a context with the given batch interval |
| `.socketTextStream(host, port)` | Read text lines from a TCP socket |
| `.textFileStream(directory)` | Watch a directory for new text files |
| `.testQueueStream()` | Returns `[DStream, BatchQueue]` for testing |
| `.testPairQueueStream()` | Same, but stream is marked as a pair stream |
| `.foreachRdd(stream, f)` | Register output op: `f(batch)` called each tick |
| `.runOneBatch()` | Execute one batch tick synchronously |
| `.start()` | Start the batch loop |
| `.stop()` | Signal the batch loop to stop |
| `.awaitTerminationOrTimeout(secs)` | Block until stopped or timeout |

**`DStream` transforms:**

| Method | Description |
| --- | --- |
| `.map(f)` | Apply `f` to each element |
| `.filter(f)` | Keep elements where `f` is truthy |
| `.flatMap(f)` | Apply `f` and flatten |
| `.reduceByKey(f)` | Aggregate `[k, v]` pairs per key per batch |
| `.groupByKey()` | Group `[k, v]` pairs → `[k, values[]]` per batch |
| `.join(other)` | Inner join two pair DStreams per batch |
| `.leftOuterJoin(other)` | Left outer join per batch |
| `.updateStateByKey(f)` | Stateful: `f(newValues, oldState) → newState` |
| `.mapValues(f)` | Apply `f` to value in `[k, v]` elements |

---

## Distributed Mode

The same TypeScript code runs in local or distributed mode based on environment variables:

```bash
# Local mode (default)
npx tsx job.ts

# Distributed mode
export ATOMIC_DEPLOYMENT_MODE=distributed
export ATOMIC_LOCAL_IP=10.0.0.100               # this machine, as workers reach it
# workers: ~/hosts.conf, slaves = ["atomic@host1:10001", "atomic@host2:10001"]
npx tsx job.ts
```

Workers run the `atomic-worker` binary (built with `cargo build --release -p atomic-worker`):

```bash
# On each worker machine
RUST_LOG=info ./atomic-worker --worker --port 10001
```

### How distributed dispatch works

1. Driver stages pipeline ops lazily (no data moves until an action)
2. On `collect()` / `count()` / etc., the driver sends one `TaskEnvelope` per partition over TCP
3. Each envelope carries: the JS function source strings + the JSON-encoded partition data
4. Workers execute the functions in V8, serialize results as JSON, and return them
5. Driver merges all partition results and returns the final array

### Cross-compilation and deployment

Use `atomic-cli` to cross-compile and ship the worker binary to remote machines:

```bash
cargo install --path crates/atomic-cli

atomic build --target x86_64-unknown-linux-musl
atomic ship --workers user@host1,user@host2
```

---

## Runtime Notes

- **V8 runtime** — Workers run JavaScript in a V8 engine embedded via `deno_core`. ES2020 is
  fully supported. Node.js built-in modules (`fs`, `path`, `require`, etc.) are not available
  inside worker functions because workers run in an isolated V8 context, not Node.js.
- **Function serialization** — Functions are captured via `Function.prototype.toString()` and the
  source string is sent to workers, so a bare closure must be pure over its arguments: variables
  captured from an outer scope are `undefined` on the worker in distributed mode. To send captured
  state across the wire, use the `*WithContext` variants (`mapWithContext`, `filterWithContext`,
  `flatMapWithContext`, `foldWithContext`, `reduceWithContext`, and the pair-op equivalents), which
  take `(ctx, (x, ctx) => …)` and serialize `ctx` alongside the function.
- **Native functions rejected at stage time** — A native or bound function (e.g. `map(Math.sqrt)`)
  stringifies to `function sqrt() { [native code] }`, which is not a valid expression on the worker.
  The binding rejects these when the op is staged, with a message to wrap them in an arrow function
  (`map(x => Math.sqrt(x))`), instead of failing mid-job on the worker.
- **TypeScript compatibility** — When using `tsx`, `ts-node`, or compiling with `tsc`, TypeScript
  is transpiled to JavaScript before functions are captured. The V8 worker runtime only receives
  valid JavaScript, so TypeScript type annotations have no effect on workers.
- **JSON wire format** — All element data is JSON-encoded. Elements must be JSON-serializable:
  numbers, strings, booleans, arrays, and plain objects. `Date`, `Map`, `Set`, `undefined`,
  `BigInt`, and functions cannot be stored in an RDD.
- **Shuffle keys** — Keys must be strings, numbers or booleans. They keep their type, so `1` and
  `"1"` are different keys; `1` and `1.0` are the same number. Arrays, objects and `null` are
  rejected with an error naming the type.
- **Worker policy** — Workers run shipped JavaScript or Python only when
  `ATOMIC_ALLOW_CODE_SHIPPING=1` and a non-empty `ATOMIC_AUTH_TOKEN` are set; otherwise the step
  fails with `code_shipping_disabled` or `code_shipping_no_token`. Each JavaScript step runs in a
  fresh V8 isolate (no state carries over) with limits from `ATOMIC_CODE_TIMEOUT_SECS` (60),
  `ATOMIC_CODE_HEAP_MB` (256), `ATOMIC_CODE_MAX_OUTPUT_MB` (64) and
  `ATOMIC_CODE_MAX_SOURCE_BYTES` (65536). Executions are appended to the JSONL file named by
  `ATOMIC_AUDIT_LOG`; row data is never logged.

## Distributed SQL

`new SqlContext(context?)` takes an optional `Context`. With one, `sqlDistributed` runs a
read-only query as stages of tasks on the workers of that `Context` (`ATOMIC_DEPLOYMENT_MODE=
distributed`), off the event loop. Without workers it runs the staged plan in this process.

```typescript
const sql = new SqlContext(new Context());
sql.registerParquet("events", "/shared/events");
const { rows, stages, plan, placement } = await sql.sqlDistributed(
  "SELECT user_id, COUNT(*) AS n FROM events GROUP BY user_id",
  { maxRows: 100_000, timeoutMs: 60_000, memoryBytes: 512 * 1024 * 1024 },
);
sql.explainStages("SELECT ..."); // the stage plan, nothing executed
```

DDL, DML, `COPY ... TO` and session statements reject (the same options as `queryReadOnly`).
A rejection carries `error.kind` (`memory_limit`, `row_limit`, `timeout`, `driver_only`,
`unsupported`, `not_allowed`, `cancelled`, `stage`, `distributed`, `script_udf`,
`code_shipping_disabled`, `sql`, `other`) and `error.code` (`ATOMIC_SQL_` plus the upper-cased
kind). `maxRows` fails the query; it never truncates. Every worker must open the same paths,
and workers must be built from the same binary as this addon, so a stock install without such
workers uses the in-process fallback. Tables from `registerRdd` are copied into driver memory
and embedded in the stage plans. The addon registers no compiled UDFs for workers; script UDFs
(below) travel in the plan instead.

## SQL functions written as source

`await sql.registerScriptUdf({ name, language, source, argTypes, returnType, volatility? },
limitsJson?)` defines a scalar function in JavaScript or Python that `sql`, `queryReadOnly` and
`sqlDistributed` can call by name. The function receives the SQL arguments positionally
(`(a, b) => a + b`, or `lambda a, b: a + b` in Python) and runs once per Arrow batch in the
sandbox described below, under the same limits and audit log. Types are `boolean`, `int8` to
`int64`, `uint8` to `uint64`, `float32`, `float64`, `utf8`, `large_utf8`, `binary`,
`large_binary` (base64 strings), `date32`, `timestamp(unit[, zone])` (ISO-8601 strings) and
`decimal(p, s)` (decimal strings); SQL NULL is `null`. JavaScript cannot carry a 64-bit
integer beyond 2^53 exactly, so those values fail with `scriptKind: "bad_value"`.
`await sql.dryRunScriptUdf(declaration, rowsJson, limitsJson?)` runs a declaration on sample
argument rows without registering it.

```typescript
await sql.registerScriptUdf({
  name: "net_price", language: "js", source: "(price, discount) => price * (1 - discount)",
  argTypes: ["float64", "float64"], returnType: "float64",
});
await sql.sqlDistributed("SELECT region, SUM(net_price(price, discount)) FROM sales GROUP BY 1");
```

A rejection carries `kind: "script_udf"`, `scriptKind` (`syntax`, `rejected`, `runtime`,
`timeout`, `memory_limit`, `bad_value`, `unsupported_type`, `invalid_spec`, ...) and, where
known, `line`, `column` and `rowIndex`. On a cluster a worker runs the function only when it was
started with `ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token; otherwise the query rejects with
`kind: "code_shipping_disabled"`. The mapping, limits and the gate are in the SQL guide.

## Sandboxed agent code

`sandboxTransform(language, op, source, rowsJson, limitsJson?)` runs one agent-written function
(`language` is `"js"` or `"python"`; `op` is `map`, `filter`, `flat_map`, `reduce` or `key_by`)
over a JSON array of rows, off the event loop and outside this process. It resolves with a JSON
string: `{ok: true, rows, rowsIn, rowsOut, durationMs}` or
`{ok: false, error: {kind, message, line, column, rowIndex}}`. Return values are checked against
`op` and never coerced. `sandboxDryRun(..., sampleRows?, limitsJson?)` runs the first rows
(default 100); `sandboxValidate(language, source, limitsJson?)` checks size and syntax.

JavaScript runs in a fresh V8 isolate with no file, network, environment or process access.
Python runs in a subprocess with a cleared environment, no inherited descriptors, a scratch
working directory, resource limits and (Linux) a seccomp filter denying sockets and `exec`; on
macOS there is no network or file-system deny. The Python import allowlist (`math`, `json`, `re`,
`datetime`, `statistics`, `collections`, `itertools`, `functools`, `decimal`, `fractions`,
`string`, `operator`) is a speed bump that gives readable errors, not the security boundary: for
untrusted environments run workers in containers or VMs.

---

## Examples

See [`demo/javascript/`](../../demo/javascript/) for runnable examples:

```bash
# Word count (local)
node demo/javascript/local_word_count.js

# Full RDD API showcase
node demo/javascript/map_reduce.js

# Distributed word count (requires atomic-worker running)
# workers: ~/hosts.conf, slaves = ["atomic@127.0.0.1:10001"]
ATOMIC_DEPLOYMENT_MODE=distributed \
ATOMIC_LOCAL_IP=127.0.0.1 \
node demo/javascript/distributed_word_count.js
```
