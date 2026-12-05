---
title: pi-atomic MCP Server
description: Expose Atomic SQL and registered tasks as tools for an MCP client such as Claude Code.
---

`packages/pi-atomic` is an MCP server that exposes Atomic's SQL engine and
user-registered tasks as tools. An MCP client (Pi, Claude Code) plans and calls the
tools in its own multi-turn loop; the package contains no planning logic.

The model that drives the tools reads untrusted data, so every tool has a safe default:
SQL is read-only, file access is confined to data roots, the HTTP transport is
loopback-only unless a token is configured, and results are bounded.

## Build and run

`pi-atomic` depends on `@atomic-compute/js` through a local `file:` dependency on
`crates/atomic-js`. Build that package first, then `pi-atomic`:

```bash
cd crates/atomic-js && npm install && npm run build
cd ../../packages/pi-atomic && npm install && npm run build && npm test
```

`npm test` runs the vitest suites. Most use a mock engine; `test/native.test.ts` runs
against the real engine and skips itself when the binding is missing.

`npm start` runs `dist/src/server.js`, which speaks MCP over stdio. Point a client at it:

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

The server builds one long-lived SQL context for the process, so every tool call in a
session shares the same registered tables.

## Tools

Data tools:

| Tool | Purpose |
|---|---|
| `atomic_register_source({ name, path, format })` | Register a CSV, Parquet or JSON file or directory as a SQL table |
| `atomic_sql({ sql })` | Run a read-only query. Returns a handle, the schema, the first 20 rows, the row count, whether the result was truncated, and which `path` ran (`read_only` or `distributed`; see [Distributed SQL](#distributed-sql-beta)) |
| `atomic_collect_handle({ handle, offset?, limit? })` | Page through the rows behind a handle, up to 1,000 rows per call |

Inspection tools:

| Tool | Purpose |
|---|---|
| `atomic_explain({ sql, stage? })` | `analyzed`, `optimized`, `physical` or `stages` plan, cut at 16 KiB. `stages` is the distributed stage plan; without distributed SQL it falls back to the physical plan and says so |
| `atomic_plan_tables({ sql })` | Tables a query reads |
| `atomic_estimate_size({ sql })` | Estimated rows and bytes, each `number` or `null` when unavailable |
| `atomic_list_tables()` | Registered tables |
| `atomic_table_schema({ table })` | Column names, types, nullability |
| `atomic_query_schema({ sql })` | Columns a query returns, without executing it |
| `atomic_read_head({ path, lines })` | First lines of a file inside the data roots (at most 200 lines and 64 KiB) |
| `atomic_version()` | Engine binding version |

Size estimation depends on the source. Parquet reports a row count from file metadata;
CSV and JSON report nothing, so their estimates are `null`, not zero. DataFusion's
`information_schema` is disabled in Atomic's session, so `SHOW TABLES` fails; use
`atomic_list_tables`.

Built-in tasks: `word_count`, `count_by`, `atomic_reduce_by_key` (`sum`, `min`, `max`,
`count`) and `atomic_join` (`inner` or `left`; fails instead of producing more than one
million rows).

### Agent-written code (beta)

| Tool | Purpose |
|---|---|
| `atomic_transform({ language, op, source, input, sample_rows?, dry_run_only? })` | Run a function the agent writes (`js` recommended, or `python`) over rows with `op` `map`, `filter`, `flat_map`, `reduce` or `key_by`. `input` is a handle or up to 1,000 inline rows. Validates the source, dry-runs the first `sample_rows` rows (default 100, at most 1,000), then runs on all rows unless `dry_run_only` is true. Returns a handle, `rows_in`, `rows_out`, `duration_ms` and a 20-row preview |

| `atomic_define_udf({ name, language, source, arg_types, return_type, sample_args? })` | Define a scalar SQL function in `js` or `python` and call it from `atomic_sql` by name. The parameters of the function are the SQL arguments in order; `arg_types` and `return_type` are `boolean`, `int8`..`int64`, `uint8`..`uint64`, `float32`, `float64`, `utf8`, `large_utf8`, `binary`, `large_binary`, `date32`, `timestamp(unit[, zone])` or `decimal(p, s)`. Validates the source in the sandbox, runs the optional `sample_args` (one argument array per call, at most 100), then registers it. At most `ATOMIC_MCP_MAX_UDFS` (32) functions per server |

The code is untrusted, because a model wrote it and the data may carry prompt injection,
so it never runs in the server's process. It goes through the engine's sandbox. JavaScript
runs in a fresh V8 isolate per call with no filesystem, network, process or environment
access and no globals that persist between calls. Python runs in a subprocess with a
cleared environment, a scratch directory, resource limits, and an import allowlist (`math`,
`json`, `re`, `datetime`, `statistics`, `collections`, `itertools`, `functools`,
`decimal`, `fractions`, `string`, `operator`); that allowlist is a readable error for the
agent, not the security boundary, and Python needs `python3` on the server. The tool
registers only when the agent-code switch is on, which is the default for stdio and
loopback HTTP and off for a non-loopback HTTP bind unless `ATOMIC_MCP_AGENT_CODE=1`.

A failure is a tool error whose text is JSON: `{ error: { stage, kind, message, line,
column, rowIndex, hint } }`, where `stage` is `validate`, `dry_run` or `run`. Every
submission is appended to the engine's audit log (`ATOMIC_AUDIT_LOG`) with the source and
its hash but never row data.

## Safety defaults

| Concern | Default | Setting |
|---|---|---|
| SQL statements | Read-only: `SELECT`, `WITH`, `EXPLAIN`, `VALUES`, `DESCRIBE`; DDL, `COPY`, `INSERT`, `SET` and multiple statements are rejected | none |
| Result size | 10,000 rows per query; `truncated: true` when cut | `ATOMIC_MCP_SQL_MAX_ROWS` |
| Query time | 30 seconds, then the query is cancelled | `ATOMIC_MCP_SQL_TIMEOUT_MS` |
| Task time | 60 seconds, then the task's process is killed and replaced | `ATOMIC_MCP_TASK_TIMEOUT_MS` |
| File access | Inside the data roots; the working directory when unset | `ATOMIC_MCP_DATA_ROOTS` |
| HTTP bind | `127.0.0.1` | `ATOMIC_HTTP_HOST` |
| HTTP auth | None on loopback; a bearer token is required on any other host | `ATOMIC_MCP_AUTH_TOKEN` |
| Handle memory | 15 minutes idle TTL, 256 MiB budget, least recently used evicted first | `ATOMIC_MCP_HANDLE_TTL_MS`, `ATOMIC_MCP_HANDLE_MAX_BYTES` |

### SQL read-only policy

The server checks every statement twice. First it requires a single query statement and
strips leading comments so a comment cannot hide the keyword. Then the engine runs the
statement under DataFusion's read-only options, which refuse DDL, DML and session
statements, so a statement that passes the first check is still refused.

### Data roots

`ATOMIC_MCP_DATA_ROOTS` lists absolute directories separated by the platform path
delimiter (`:` on Unix). `atomic_read_head` and `atomic_register_source` resolve every
path with `realpath` and refuse anything outside the roots, which covers `..`
traversal and symlinks that point out. A directory is rejected when an entry inside it
is a symlink that leaves the roots. URLs (`file://`, `s3://`) and glob characters are
refused. The engine receives the resolved path, not the one the client sent.

### Handles

A handle names rows stored in server memory so a result crosses the model's context
once. Reading a handle renews its TTL. The store holds at most `ATOMIC_MCP_HANDLE_MAX_BYTES`
of serialized rows; a result larger than the whole budget is not stored.

## Distributed SQL (beta)

With a cluster configured, `atomic_sql` can run its query as stages on the workers. It is off
by default, and the server refuses to start with it on and no cluster:

| Variable | Default | Meaning |
|---|---|---|
| `ATOMIC_MCP_SQL_DISTRIBUTED` | `0` | `1` runs `SELECT`, `WITH`, `VALUES` and `TABLE` queries through `sqlDistributed`. Requires `ATOMIC_MCP_CLUSTER` |
| `ATOMIC_MCP_SQL_TASK_MEMORY_BYTES` | unlimited | Memory pool of each stage task, in bytes |

It is off by default for three reasons. Workers must run the same build as the server's
addon, which a stock install does not guarantee. A result over `ATOMIC_MCP_SQL_MAX_ROWS` fails
instead of being truncated, which differs from the default path. And a worker failure reaches
the agent as a query error. `EXPLAIN`, `DESCRIBE` and `SHOW` always run on the server.

The result of `atomic_sql` says which path ran. A distributed result adds
`distributed: { placement, stageCount, stagePlan, stages }`: `placement` is `workers` (or
`driver` when the engine has no workers), `stagePlan` the `Stage N: tasks=...` header lines,
and `stages` the task count, dispatches, reruns, worker count and bytes returned to the driver
per stage. Both lists stop at 50 stages. `atomic_explain` returns the full stage plan text.

Every other safeguard is unchanged: the statement check and the engine's read-only options,
the row cap, the timeout, source registration only inside the data roots, and the handle
budget. Limits of this mode: the tables are files, and every worker must be able to open the same
paths. Functions registered with `atomic_define_udf` travel in the plan as source and run in the
workers' sandbox, which requires code shipping and an auth token on every worker; without them the
query fails with `code_shipping_disabled`. Compiled UDFs registered with `register_scalar_udf!`
exist only in binaries that register them, which the npm addon does not.

## HTTP transport

Stdio is the default. Set `ATOMIC_TRANSPORT=http` to serve Streamable HTTP at `/mcp` on
`ATOMIC_HTTP_HOST` (default `127.0.0.1`) and `ATOMIC_HTTP_PORT` (default `3000`). At most
`ATOMIC_MCP_MAX_SESSIONS` (default 64) sessions are open at once.

Every request is checked before it reaches the MCP transport:

- **Host** must be in `ATOMIC_MCP_ALLOWED_HOSTS` (comma-separated names or `name:port`).
  The default is `localhost`, `127.0.0.1` and `[::1]`, which blocks DNS rebinding from a
  web page against a loopback server.
- **Origin**, when a client sends one, must be in `ATOMIC_MCP_ALLOWED_ORIGINS`.
- **Authorization** must be `Bearer <ATOMIC_MCP_AUTH_TOKEN>` whenever a token is set. The
  token must have at least 16 characters.

Binding to a non-loopback host fails at startup unless both a token and
`ATOMIC_MCP_ALLOWED_HOSTS` are set.

## Tasks

A task is a named function that becomes its own MCP tool. Tasks live in `tasks/` and
register themselves with `registerTask(spec, fn)`, where `spec` has a `name`, a
`description`, a Zod `inputSchema`, optional `handleArgs`, and optional `returnsRows`.
Tasks run one at a time in a child process that owns its own `Context`, so they do not
block the server's event loop. An array longer than 50 elements is stored behind a
handle and returned as a preview.

A task that lists argument names in `handleArgs` receives the stored rows in place of a
handle string, so a chain such as `atomic_register_source` then `atomic_sql` then a task
keeps data server-side. An unknown or expired handle is a tool error.

In distributed mode a function passed to `map`, `filter` or `reduceByKey` travels as
source text and cannot use variables from the enclosing scope. Pass values with the
`*WithContext` methods, which serialize the context as JSON and give it to the function
as a second argument.

## Cluster configuration

Without configuration the engine runs locally. To run tasks on a cluster, set
`ATOMIC_MCP_CLUSTER` to a JSON document:

```json
{
  "driver": "10.0.0.5:10000",
  "workers": ["atomic@10.0.0.6:10001", "atomic@10.0.0.7:10001"],
  "token": "shared-secret-of-at-least-16-chars",
  "tls": { "caCert": "/etc/atomic/ca.pem", "cert": "/etc/atomic/driver.pem", "key": "/etc/atomic/driver.key" }
}
```

`driver` is this machine's IPv4 address as the workers see it, optionally with a port.
`workers` are `user@ipv4:port`. `token` becomes `ATOMIC_AUTH_TOKEN`. The optional `tls`
block needs all three absolute, readable files and becomes the engine's TLS settings. The
server validates the document at startup and refuses to start on an error.

The engine learns its mode from `ATOMIC_DEPLOYMENT_MODE`, `ATOMIC_LOCAL_IP` and
`ATOMIC_AUTH_TOKEN`, and reads workers from `hosts.conf` in the home directory
(`Context::from_env`). The server sets those variables, writes a private `hosts.conf`,
and points `HOME` at that directory for the process. With no reachable workers the first
task fails with `worker handshake failed: no reachable workers found`.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `ATOMIC_TRANSPORT` | `stdio` | `stdio` or `http` |
| `ATOMIC_HTTP_HOST` / `ATOMIC_HTTP_PORT` | `127.0.0.1` / `3000` | HTTP bind address |
| `ATOMIC_MCP_AUTH_TOKEN` | none | Bearer token, at least 16 characters |
| `ATOMIC_MCP_ALLOWED_HOSTS` / `ATOMIC_MCP_ALLOWED_ORIGINS` | loopback names / none | Host and Origin allow-lists |
| `ATOMIC_MCP_MAX_SESSIONS` | `64` | Open HTTP sessions |
| `ATOMIC_MCP_DATA_ROOTS` | working directory | File access roots |
| `ATOMIC_MCP_SQL_MAX_ROWS` | `10000` | Rows per query |
| `ATOMIC_MCP_SQL_TIMEOUT_MS` | `30000` | Query timeout |
| `ATOMIC_MCP_TASK_TIMEOUT_MS` | `60000` | Task timeout |
| `ATOMIC_MCP_HANDLE_TTL_MS` | `900000` | Handle idle TTL |
| `ATOMIC_MCP_HANDLE_MAX_BYTES` | `268435456` | Handle store budget |
| `ATOMIC_MCP_CLUSTER` | none | Cluster JSON document |
| `ATOMIC_MCP_SQL_DISTRIBUTED` | `0` | Run queries as stages on the cluster (beta); needs `ATOMIC_MCP_CLUSTER` |
| `ATOMIC_MCP_SQL_TASK_MEMORY_BYTES` | unlimited | Memory pool of each distributed stage task |
| `ATOMIC_MCP_AGENT_CODE` | `1` for stdio and loopback HTTP, `0` otherwise | Register `atomic_transform` and `atomic_define_udf` |
| `ATOMIC_MCP_MAX_UDFS` | `32` | Most different functions `atomic_define_udf` may keep registered |
| `ATOMIC_MCP_CODE_TIMEOUT_SECS` | engine default (60) | Per-job wall-clock limit; can only be lowered |
| `ATOMIC_MCP_CODE_HEAP_MB` | engine default (256) | Per-job memory limit; can only be lowered |
| `ATOMIC_MCP_CODE_MAX_INLINE_ROWS` | `1000` | Most rows `atomic_transform` accepts inline |
| `ATOMIC_AUDIT_LOG` | none | Engine audit log file for agent-code submissions |
