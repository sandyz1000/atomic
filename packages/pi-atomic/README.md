# pi-atomic

An MCP server that exposes Atomic's distributed compute engine as tools an MCP client
(Pi, Claude Code) calls directly. The client's own multi-turn tool-calling loop plans and
executes against Atomic; this package holds no agentic logic of its own.

The model that drives these tools reads untrusted data, so every tool is safe by default:
SQL is read-only, file access is confined to allowed directories, the HTTP transport is
loopback-only unless a token is configured, and results are bounded. See
[Safety defaults](#safety-defaults).

## Install and build

`pi-atomic` depends on `@atomic-compute/js`, Atomic's Node bindings, via a local `file:`
dependency on `../../crates/atomic-js`. Build that package first:

```sh
cd crates/atomic-js
npm install
npm run build
```

Then build and test `pi-atomic`:

```sh
cd packages/pi-atomic
npm install
npm run build
npm test
```

`npm test` runs the vitest suites. Most use a mock engine and need no native build; the
suites in `test/native.test.ts` and `test/transform_native.test.ts` run against the real
engine and skip themselves when the binding (or, for the second, its sandbox API) is
missing. The Python cases skip when no interpreter is found.

## Running the server

`npm run build` compiles to `dist/src/server.js`, which speaks MCP over stdio. Start it
directly with `npm start`, or point an MCP client at it. For example, in Claude Code's
`.mcp.json` or Pi's MCP config:

```json
{
  "mcpServers": {
    "atomic": {
      "command": "node",
      "args": ["packages/pi-atomic/dist/src/server.js"],
      "env": { "ATOMIC_MCP_DATA_ROOTS": "/path/to/your/data" }
    }
  }
}
```

On startup the server constructs one long-lived SQL context for the process lifetime, so
every tool call in the session shares the same registered tables. Tasks run in a separate
child process (see [Concurrency](#concurrency)).

## Safety defaults

| Concern | Default | Setting |
| --- | --- | --- |
| SQL statements | Read-only: `SELECT`, `WITH`, `EXPLAIN`, `VALUES`, `DESCRIBE`. DDL, `COPY`, `INSERT`, `SET`, and multiple statements are rejected. | none |
| Result size | At most 10,000 rows per query; the result says `truncated: true` when cut. | `ATOMIC_MCP_SQL_MAX_ROWS` |
| Query time | 30 seconds, then the query is cancelled. | `ATOMIC_MCP_SQL_TIMEOUT_MS` |
| Task time | 60 seconds, then the task's worker process is killed and replaced. | `ATOMIC_MCP_TASK_TIMEOUT_MS` |
| File access | Only inside the data roots; the working directory unless set. | `ATOMIC_MCP_DATA_ROOTS` |
| HTTP bind | `127.0.0.1`. | `ATOMIC_HTTP_HOST` |
| HTTP auth | None on loopback; a bearer token is required on any other host. | `ATOMIC_MCP_AUTH_TOKEN` |
| Handle memory | 15 minutes idle TTL, 256 MiB budget, least recently used evicted first. | `ATOMIC_MCP_HANDLE_TTL_MS`, `ATOMIC_MCP_HANDLE_MAX_BYTES` |
| Agent-written code | `atomic_transform` and `atomic_define_udf` are registered for stdio and loopback HTTP, and omitted for a non-loopback HTTP bind. See [Agent-written code](#agent-written-code-beta). | `ATOMIC_MCP_AGENT_CODE` |

SQL is checked twice. The server rejects anything that is not a single query statement,
and the engine independently runs the statement under DataFusion's read-only options (no
DDL, DML or session statements), so a statement that slips past the first check is still
refused.

### Data roots

`ATOMIC_MCP_DATA_ROOTS` is a list of absolute directories separated by the platform path
delimiter (`:` on Unix). `atomic_read_head` and `atomic_register_source` canonicalize every
path with `realpath` and refuse anything that resolves outside the roots, which covers
`..` traversal and symlinks that point out. A directory is rejected when any entry beneath
it is a symlink that leaves the roots. URLs (`file://`, `s3://`) and glob characters are
refused. The engine receives the canonical path, not the one the client sent.

`atomic_read_head` reads at most 64 KiB from the start of the file, so a large file is
never loaded into memory.

## Fixed tools

Data tools, always registered:

- `atomic_register_source({ name, path, format })` registers a CSV, Parquet, or JSON file
  or directory as a named SQL table. Table names are letters, digits and underscores.
- `atomic_sql({ sql })` runs a read-only query against registered tables. It returns a
  handle, the result schema, a preview of the first 20 rows, the row count, whether
  the result was truncated, and `path` (`read_only` or `distributed`). The full result stays
  server-side. See [Distributed SQL](#distributed-sql-beta).
- `atomic_collect_handle({ handle, offset?, limit? })` pages through the rows behind a
  handle, up to 1,000 rows per call. Handles expire after a period of disuse.

Inspection tools, which let the agent reason about a query without running it:

- `atomic_explain({ sql, stage? })` returns the `analyzed`, `optimized`, `physical` or `stages`
  plan, cut at 16 KiB (`truncated: true` when it was). Plans come from `EXPLAIN VERBOSE`, and
  because DataFusion collapses an unchanged stage to the literal `SAME TEXT AS ABOVE`, the
  previous stage's text is carried forward. `stages` is the distributed stage plan (each
  stage's task count, inputs, output partitioning and operators) and the default when
  distributed SQL is on. With distributed SQL off, `stages` falls back to the physical plan
  with a `note`, and the default stays `optimized`.
- `atomic_plan_tables({ sql })` lists the tables a query reads, from its logical plan.
- `atomic_estimate_size({ sql })` estimates result rows and bytes from the physical plan's
  statistics. Read the caveat below.
- `atomic_list_tables()` lists the tables registered in this server's SQL context.
- `atomic_table_schema({ table })` returns column names, types, and nullability.
- `atomic_query_schema({ sql })` returns the columns and types a query would return,
  resolved without executing it.
- `atomic_read_head({ path, lines })` returns the first lines of a file inside the data
  roots, capped at 200 lines and 64 KiB, to discover a source's format before registering it.
- `atomic_version()` returns the engine binding version.

### What does not map

Some catalog-style tools that other query servers expose have no Atomic equivalent:

- **Catalog and database hierarchy** (current catalog, list databases, table comments).
  Atomic's SQL context has a flat namespace of registered tables and no catalog concept.
  DataFusion's `information_schema` would provide most of this, but it is disabled in
  Atomic's `SessionConfig`, so `SHOW TABLES` and `information_schema.tables` both fail
  today. Enabling it is a small change in `atomic-sql`, not something this package can do.
- **Size estimation is source-dependent.** `atomic_estimate_size` reads
  `physical_plan_with_stats`. Parquet reports a row count from file metadata; CSV and JSON
  report nothing because they carry none, and DataFusion's `ANALYZE TABLE` is parsed but
  unimplemented. `rows` and `bytes` are `number | null`, where `null` means unavailable,
  not zero.

Example: register a CSV and query it.

```
atomic_register_source({ name: "orders", path: "/data/orders.csv", format: "csv" })
atomic_sql({ sql: "SELECT customer_id, SUM(total) FROM orders GROUP BY customer_id" })
// -> { handle: "...", columns: [...], previewRows: [...], rowCount: 1284, truncated: false }
atomic_collect_handle({ handle: "...", offset: 20, limit: 20 })
```

## Tasks

A task is a named function that becomes its own MCP tool automatically. Tasks live in
`tasks/` and register themselves at import time by calling `registerTask()` from
`src/registry.ts`:

```ts
export interface TaskSpec {
  name: string;
  description: string;
  inputSchema: Record<string, z.ZodTypeAny>; // Zod raw shape
  handleArgs?: string[];   // arguments that carry handles instead of inline data
  returnsRows?: boolean;   // always return a handle plus a preview
}

export type TaskFn = (ctx: Context, args: any) => any;

export function registerTask(spec: TaskSpec, fn: TaskFn): void;
```

Tasks run in a child process that owns its own `Context`, so they never block the server's
event loop. If a task returns an array longer than 50 elements, the tool response stores it
behind a handle and returns a preview instead of the full array.

Built-in tasks:

- `word_count({ lines })` counts words across lines.
- `count_by({ rows, column })` counts rows from an earlier result per value of a column.
- `atomic_reduce_by_key({ rows, key, op, value? })` groups rows and reduces a numeric column
  with `sum`, `min`, `max`, or `count`. Returns `{ key, value }` rows behind a handle.
- `atomic_join({ left, right, leftKey, rightKey, how })` joins two earlier results
  (`inner` or `left`). A right-side column that clashes with a left-side one is suffixed
  `_right`; rows with a null key never match; a join that would produce more than one
  million rows fails instead.

### Closures must be shippable

In distributed mode a function passed to `map`, `filter`, or `reduceByKey` is sent to a
worker as source text, so it cannot use variables from the enclosing scope. Pass such
values explicitly with the `*WithContext` methods, which serialize the context as JSON and
hand it to the function as a second argument:

```ts
ctx.parallelize(args.rows).mapWithContext(
  { column: args.column },
  (row, c) => [String(row[c.column]), 1],
);
```

`test/wire_tasks.test.ts` runs every registered task under a stand-in `Context` that
re-evaluates each function from its source text in an empty scope, which catches captured
variables without a cluster.

## Agent-written code (beta)

`atomic_transform` lets the agent write a function and have the engine run it over rows.
The code is untrusted: a model wrote it, and the data it reads may carry prompt injection.
The tool therefore never evaluates it in this process (no `eval`, `vm` or `new Function`);
it calls the engine's sandbox (`sandboxValidate`, `sandboxDryRun`, `sandboxTransform` in
`@atomic-compute/js`), which runs each job off the event loop, so a long job does not
block other sessions.

```
atomic_transform({
  language: "js" | "python",
  op: "map" | "filter" | "flat_map" | "reduce" | "key_by",
  source: string,            // one function, at most 64 KiB
  input: string | unknown[], // a handle, or up to 1,000 rows inline
  sample_rows?: number,      // dry-run size, default 100, at most 1,000
  dry_run_only?: boolean,    // validate and dry-run, store nothing
})
```

The input schema is strict: unknown keys are rejected. The tool validates the source,
dry-runs it on the first `sample_rows` rows, and only then runs it on every row. It stores
the output behind a handle (subject to the handle budget) and returns
`{ handle, previewRows, rowCount, rows_in, rows_out, duration_ms, dry_run }`, with the
first 20 rows as the preview. With `dry_run_only` it returns the sample result and no handle.
A handle from `atomic_transform` works anywhere a handle does, including as the `input` of
the next call.

| Op | Function | Must return | Output rows |
| --- | --- | --- | --- |
| `map` | `row => value` | any JSON value | one per input row |
| `filter` | `row => bool` | a boolean (a truthy value is an error) | the rows for which it returned `true` |
| `flat_map` | `row => list` | an array | all elements, concatenated |
| `key_by` | `row => key` | string, finite number, boolean or null | `[key, row]` pairs |
| `reduce` | `(acc, row) => value` | any JSON value | one row (none for empty input); `acc` starts as the first row |

The return type is checked and never coerced. Functions must be pure and deterministic.
Integers above 2^53 lose precision, because rows travel as JSON.

### Errors

A failure is an MCP tool error (`isError: true`) whose text is JSON:

```json
{ "error": { "stage": "dry_run", "kind": "runtime", "message": "TypeError: ...",
             "line": 2, "column": 5, "rowIndex": 1, "hint": "..." } }
```

`stage` is `validate`, `dry_run` or `run`. `kind` is one of `source_too_large`, `syntax`,
`rejected`, `runtime`, `wrong_return_type`, `not_serializable`, `unsupported_key`,
`timeout`, `memory_limit`, `output_too_large`, `invalid_input`, `unavailable`, `crashed`,
`internal`. `line` and `column` are 1-based positions in the submitted source and
`rowIndex` is the 0-based input row, each `null` when not applicable. The server adds no
row contents to the error, and nothing is stored on failure. An unknown or expired input
handle is an ordinary tool error with no sandbox call.

### Languages and what the policy does and does not guarantee

- **JavaScript (recommended).** Runs in a fresh V8 isolate per call: a bare runtime with no
  filesystem, network, process or environment access, no globals that survive the call, a
  heap limit, and a watchdog that stops it at the wall-clock deadline.
- **Python.** Works through the Node binding when `python3` is on `PATH` (or `ATOMIC_PYTHON`
  names an interpreter); otherwise calls fail with kind `unavailable`. It runs in a subprocess
  with a cleared environment, no inherited descriptors, a scratch directory, resource
  limits and a deadline, plus (Linux) `no_new_privs` and a seccomp filter. Imports are
  limited to `math`, `json`, `re`, `datetime`, `statistics`, `collections`, `itertools`,
  `functools`, `decimal`, `fractions`, `string` and `operator`. **That allowlist is a
  readable error for the agent, not a security boundary, and Python is not a hard
  boundary:** CPython cannot restrict a function that is already running, and on macOS there
  is no network or file-system deny. For untrusted environments run the server in a
  container or VM.
- A function can read every row it is given and encode them into its output; the policy does
  not stop data from reaching the agent that wrote the function, because that agent already
  has the dataset through the tools.

### Switch and limits

| Variable | Default | Meaning |
| --- | --- | --- |
| `ATOMIC_MCP_AGENT_CODE` | `1` for stdio and loopback HTTP; `0` for a non-loopback HTTP bind | `1` registers the tool, `0` removes it from `tools/list` |
| `ATOMIC_MCP_CODE_TIMEOUT_SECS` | engine default, 60 | Wall-clock limit per job; may only be lowered |
| `ATOMIC_MCP_CODE_HEAP_MB` | engine default, 256 | Memory limit per job; may only be lowered |
| `ATOMIC_MCP_CODE_MAX_INLINE_ROWS` | `1000` | Most rows accepted inline instead of by handle |
| `ATOMIC_MCP_MAX_UDFS` | `32` | Most different functions `atomic_define_udf` may keep registered |
| `ATOMIC_AUDIT_LOG` | unset | File the engine appends one line per submission to |

A value above the engine's cap (including one above a lower `ATOMIC_CODE_TIMEOUT_SECS` or
`ATOMIC_CODE_HEAP_MB` set for the engine) is rejected at startup. The source limit (64 KiB)
and output limit (64 MiB) are the engine's.

The audit log is written by the engine, not by this package. Each validate, dry-run and run
appends a line with the timestamp, mode, language, op, source hash, full source, input row
count, duration and outcome. It never contains row data. Set `ATOMIC_AUDIT_LOG` to a path
the operator can review; this package keeps no second log.

## SQL functions the agent writes (beta)

`atomic_define_udf` lets the agent define a scalar SQL function in JavaScript or Python and
call it from `atomic_sql` by name, on the read-only path and on the distributed path. It is
registered under the same switch as `atomic_transform` (`ATOMIC_MCP_AGENT_CODE`) and runs in
the same sandbox, so everything in the previous section about untrusted code applies.

```
atomic_define_udf({
  name: string,               // lowercase letters, digits, underscores; at most 64 characters
  language: "js" | "python",
  source: string,             // one function, at most 64 KiB
  arg_types: string[],        // one SQL type per argument, 1 to 16
  return_type: string,
  sample_args?: unknown[][],  // optional sample calls, at most 100
})
```

The input schema is strict. The tool validates the source in the sandbox, runs it on
`sample_args` when given, registers it, and returns `{ registered, name, language, arg_types,
return_type, call, dry_run?, udfs_defined, udfs_max }`. A failed step stores nothing. The
function's parameters are the SQL arguments in order: `(price, qty) => price * qty` in
JavaScript, `lambda price, qty: price * qty` (or a `def fn`) in Python. Types are `boolean`,
`int8` to `int64`, `uint8` to `uint64`, `float32`, `float64`, `utf8`, `large_utf8`, `binary`,
`large_binary`, `date32`, `timestamp(unit[, zone])` and `decimal(p, s)`. Values cross as JSON:
numbers, strings, booleans, base64 for binary, ISO-8601 strings for dates and timestamps,
decimal strings for decimals, `null` for SQL NULL. The return value is checked against
`return_type` and never coerced; JavaScript cannot carry a 64-bit integer beyond 2^53 exactly,
so those fail with a typed error. The full mapping is in the
[SQL guide](../../docs/src/content/docs/guides/sql.md).

Errors use the shape of `atomic_transform`'s, with `stage` one of `validate`, `dry_run` or
`register`, and these additional `kind`s: `unsupported_type`, `invalid_spec`, `bad_value` (with
the 0-based `rowIndex` of the failing sample call or batch row) and `bad_result`. A query that calls a function
that fails reports `script_udf[<kind>]` and the function's name in the error, and the response
tells the agent to define it again with the same name. At most `ATOMIC_MCP_MAX_UDFS` (default
32) different functions can be defined per server; redefining a name uses no new slot.

Where the function runs. `atomic_sql` on the read-only path evaluates it in the server's
sandbox. With `ATOMIC_MCP_SQL_DISTRIBUTED=1` the plan carries the source to the cluster's
workers, and a worker runs it only when the operator enabled code shipping on it
(`ATOMIC_ALLOW_CODE_SHIPPING=1` and an auth token on the worker). Otherwise the query fails
with `code_shipping_disabled` and the same query without the function still works. This
package does not set that gate on workers.
`ATOMIC_MCP_CODE_TIMEOUT_SECS` and `ATOMIC_MCP_CODE_HEAP_MB` lower the limits of every call a
function makes, and the plan carries them to the workers. Every call, one per batch of rows, is
appended to `ATOMIC_AUDIT_LOG` with the source and never any row data. `test/define_udf.test.ts`
runs against the mock engine and `test/define_udf_native.test.ts` against the real addon,
including functions that try `process`, `require`, `fetch`, `Deno`, `import os` and `open`; each
fails inside the sandbox with a typed error and the server keeps serving.

## Chaining

A task that consumes an earlier result instead of inline data lists those argument names in
`handleArgs`. The dispatcher swaps each handle for its stored rows before calling the task, so
the data moves server-side and only the handle crosses the model's context:

```ts
registerTask(
  {
    name: "count_by",
    description: "Count rows from an earlier tool result, grouped by one of their columns.",
    inputSchema: {
      rows: z.string().describe("Handle to rows produced by an earlier tool call"),
      column: z.string().describe("Column to group by"),
    },
    handleArgs: ["rows"],
  },
  (ctx, args) => {
    // args.rows is already materialized here
  },
);
```

Handles come from any tool that produced one, so `atomic_register_source` then
`atomic_sql` then a task is a working chain. An unknown or expired handle is rejected as a
tool error rather than reaching the task as `undefined`. The agent drives the chain one hop
per turn; nothing pre-plans it.

## Transports

Stdio is the default. Set `ATOMIC_TRANSPORT=http` to serve Streamable HTTP at `/mcp` on
`ATOMIC_HTTP_HOST` (default `127.0.0.1`) and `ATOMIC_HTTP_PORT` (default `3000`). Each HTTP
session gets its own protocol instance; at most `ATOMIC_MCP_MAX_SESSIONS` (default 64) are
open at once.

Every HTTP request is checked before it reaches the MCP transport:

- **Host** must be one of `ATOMIC_MCP_ALLOWED_HOSTS` (comma separated, names or `name:port`).
  The default is `localhost`, `127.0.0.1` and `[::1]`, which blocks DNS-rebinding attacks
  from a web page against a loopback server.
- **Origin**, when the client sends one, must be listed in `ATOMIC_MCP_ALLOWED_ORIGINS`.
  Non-browser clients send none.
- **Authorization** must carry `Bearer <ATOMIC_MCP_AUTH_TOKEN>` whenever a token is set.
  Binding to a host other than loopback fails at startup unless both a token (at least 16
  characters) and `ATOMIC_MCP_ALLOWED_HOSTS` are set.

## Concurrency

SQL queries run on the engine's background thread pool through an async binding, so a slow
query does not block other sessions, and each query is cancelled when its timeout expires.
Tasks run one at a time in a dedicated child process. A task that exceeds its timeout has
its process killed and replaced, and queued tasks continue. It is a process rather than a
`worker_threads` thread because terminating a thread in the middle of a native call aborts
the whole host (observed with the binding's callback path), which would defeat the timeout.

`atomic_register_source`, the plan tools, and `atomic_table_schema` still call the engine
synchronously on the event loop. They only read file metadata or plan a statement, so they
are short, but registering a source over a very slow filesystem can stall other sessions
for that time.

## Distributed mode

Without further configuration the engine runs locally. To run tasks on a remote cluster,
set `ATOMIC_MCP_CLUSTER` to a JSON document:

```json
{
  "driver": "10.0.0.5:10000",
  "workers": ["atomic@10.0.0.6:10001", "atomic@10.0.0.7:10001"],
  "token": "shared-secret-of-at-least-16-chars",
  "tls": { "caCert": "/etc/atomic/ca.pem", "cert": "/etc/atomic/driver.pem", "key": "/etc/atomic/driver.key" }
}
```

`driver` is this machine's IPv4 address as the workers reach it, optionally with a port.
`workers` are `user@ipv4:port`. `token` becomes `ATOMIC_AUTH_TOKEN`, and the optional `tls`
block (all three files, absolute, readable) becomes the engine's mutual-TLS settings. The
server validates the document at startup and refuses to start on any error.

The engine learns its mode from `ATOMIC_DEPLOYMENT_MODE`, `ATOMIC_LOCAL_IP`, and
`ATOMIC_AUTH_TOKEN`, and reads the worker list from `hosts.conf` in the home directory
(`Context::from_env`). The server sets those variables, writes a private `hosts.conf`, and
points `HOME` at that directory for the process. `.atomic/cluster.toml` is read by the
`atomic` CLI, not by the engine, so it does not apply here. A live multi-process cluster is
required to exercise the path; with no workers reachable, the first task fails with `worker
handshake failed: no reachable workers found`.

## Distributed SQL (beta)

`atomic_sql` can run its query as stages on the cluster's workers instead of on the server.
Both settings are required, and the server refuses to start with the first and not the second:

| Variable | Default | Meaning |
| --- | --- | --- |
| `ATOMIC_MCP_CLUSTER` | none | The cluster, as above |
| `ATOMIC_MCP_SQL_DISTRIBUTED` | `0` | `1` sends `SELECT`, `WITH`, `VALUES` and `TABLE` queries through the engine's `sqlDistributed` |
| `ATOMIC_MCP_SQL_TASK_MEMORY_BYTES` | unlimited | Memory pool of each stage task, in bytes |

It is off by default while it is in beta, for three reasons. Workers must run the same build as
the server's addon, which a stock install does not guarantee. A result over
`ATOMIC_MCP_SQL_MAX_ROWS` fails with an error that says to aggregate or add a `LIMIT`, instead
of being truncated as on the default path. And a worker failure surfaces as a query error.
`EXPLAIN`, `DESCRIBE` and `SHOW` always run on the server.

The result says which path ran. A distributed result adds
`distributed: { placement, stageCount, stagePlan, stages }`: `placement` is `workers`, or
`driver` when the engine has no workers; `stagePlan` is the `Stage N: tasks=..., inputs=[...],
output=...` header of each stage; `stages` has `tasks`, `dispatched`, `reruns`, `workers` and
`bytesToDriver` per stage. Both lists stop at 50 stages. Use `atomic_explain` for plan text.

Every other safeguard applies to this path too: the statement check and the engine's read-only
options, the row cap, the timeout, source registration confined to the data roots, and the
handle budget. The tables are files, and every worker must be able to open the same paths.
Functions defined with `atomic_define_udf` travel in the plan as source and run in the workers'
sandbox; that needs code shipping and an auth token on every worker, or the query fails with
`code_shipping_disabled`. The npm addon registers no compiled UDFs for workers.
`test/native.test.ts` runs this path against the real addon without workers (`placement:
driver`); a live cluster needs workers built from the addon's binary and is not covered here.

## Scripts

`scripts/` holds manual end-to-end drivers (`npm run smoke`, or `npx tsx scripts/e2e.ts`
against a built server). They are not part of the build or the tests.
