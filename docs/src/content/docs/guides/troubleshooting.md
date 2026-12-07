---
title: Troubleshooting
description: Causes and fixes for common distributed-mode failures.
---

Set `RUST_LOG=info` (or `debug`) on the driver and the workers to see the log lines
quoted below.

## Worker rejected: registry fingerprint mismatch

Symptom. The driver logs `refusing worker <addr> (id=...): registry fingerprint mismatch:
driver=0x..., worker=0x...; redeploy the worker with the driver's binary`, and a job
fails with `worker <addr> rejected: ...` or `NoCompatibleWorker` when no worker is
accepted.

Cause. The worker runs a different task registry than the driver. Changing a `#[task]`
body, signature, or name changes the registry fingerprint, and so does building from a
different release. The scheduler refuses the worker before it sends any task.

Fix. Rebuild the binary, run `atomic ship` to every worker, and restart them. In
Kubernetes, use one image for the driver and workers. Check that both sides were built
from the same commit with the same cargo features.

## Worker rejected: no registry fingerprint

Symptom. `no registry fingerprint advertised (old binary?); allow_unversioned_workers is
off`.

Cause. The worker reports fingerprint 0, which means a binary without version
information. The driver refuses it by default.

Fix. Redeploy the worker with a current build. To accept such workers anyway, set
`allow_unversioned_workers` in `Config` or `ATOMIC_ALLOW_UNVERSIONED_WORKERS=true` where
the environment is read (see [Configuration](/guides/configuration/#reliability)). Do
this only on a trusted network, because the driver cannot check which code the worker
runs.

## Worker rejected: platform field differs

Symptom. The driver logs `refusing worker <addr> (id=...): platform field <field> differs:
driver <a>, worker <b>`, and registration fails with `worker <addr> rejected: platform field
<field> differs ...`. Over `POST /register` the worker gets HTTP 409 with the same text.

Cause. The worker runs a build or platform that cannot join this driver. The field names the
difference:

| Field | Meaning | Fix |
| --- | --- | --- |
| `endian`, `pointer_width` | The worker is big-endian or not 64-bit. | Not supported. Use an aarch64 or x86_64 worker. |
| `wire_schema_version` | A different wire protocol. | Deploy the same release to the driver and every worker. |
| `atomic_version` | A different `atomic` release. | Same. |
| `datafusion_version`, `arrow_version` | A different plan or Arrow IPC format. | Build driver and workers from the same `Cargo.lock`. |

A different CPU architecture or operating system is not an error. The driver logs
`worker <addr> (id=...) runs x86_64/linux, the driver aarch64/macos; accepted` at info level.

## Worker rejected: no platform info

Symptom. `no platform info advertised (old binary?); allow_unversioned_workers is off`.

Cause. The worker did not report its platform, as a binary built before the platform check
does not. The driver refuses it by default. Workers of the previous wire schema fail earlier,
with `unsupported wire schema version`.

Fix. Redeploy the worker with a current build. `allow_unversioned_workers` accepts such a worker
without checking its platform; use it only on a trusted network.

## Worker authentication failures

Symptom. A task submission fails with an I/O error such as an unexpected end of file or a
connection reset, and the worker logs `rejected unauthenticated connection`. For
shuffle and registration endpoints the log says `rejected unauthenticated request`, and
for the shutdown port `rejected unauthenticated signal` or `rejected signal with bad
token`. `atomic stop` reports a worker as "still listens".

Cause. A worker with `ATOMIC_AUTH_TOKEN` set requires the first frame of every
connection to be an `Auth` frame with a matching token, and drops anything else without
a response. The driver's token is missing or different.

Fix. Set the same `ATOMIC_AUTH_TOKEN` on the driver, every worker, and `atomic stop`.
Use `ATOMIC_AUTH_TOKEN` in the environment rather than `--auth-token`, because flags show
in `ps`. In Kubernetes, check that every pod reads the token from the same Secret.

## Frame size limit

Symptom. An error such as `frame payload of N bytes exceeds the M byte limit`, or a
worker answering with an `Error` frame about an over-size frame.

Cause. Every transport frame is capped at 64 MiB by default. A partition whose encoded
bytes, or a result, is larger than the cap cannot be framed.

Fix. Use more partitions so each is smaller, or raise the cap with `ATOMIC_MAX_FRAME_LEN`
(bytes) on the driver and every worker. The setting is read once per process, and values
above `u32::MAX` are capped.

## Job timeout

Symptom. `job <id> exceeded its <duration> deadline` (`JobTimeout`).

Cause. `job_timeout` / `ATOMIC_JOB_TIMEOUT_SECS` bounds one job's wall-clock time,
including queueing, dispatch retries and stage resubmits. Tasks already started on a worker
keep running there and their results are discarded.

Fix. Raise the budget, or set it to `0` to disable it. If jobs run long because workers are
at capacity, add workers or reduce partitions.

## Max task failures

Symptom. `max task failures reached: ...` (`MaxTaskFailures`).

Cause. One `(stage, partition)` failed `max_task_failures` times (default 4). Task
retries and stage resubmits share this budget. Typical causes are a task that panics or
returns an error on specific data, a worker that keeps dying, and an out-of-memory kill.

Fix. Read the worker logs for the underlying error: a panic is reported as a `FatalFailure`
result with the panic text. Fix the data or the task. Raise `ATOMIC_MAX_TASK_FAILURES`
only when the failures are transient.

## Job aborted: lost shuffle output

Symptom. `job aborted: ...` (`JobAborted`) after a worker died.

Cause. A map output was lost with its worker and no live worker could recompute it.

Fix. Check that at least one worker is alive and registered, and see why the worker
died. Enable `ATOMIC_HEARTBEAT_INTERVAL_SECS` so the driver removes dead workers
promptly.

## Local resource exhaustion

Symptom. `local resource exhaustion: cannot connect to <worker>: Can't assign requested
address` (`LocalResourceExhausted`), or the same text in a shuffle fetch.

Cause. This process ran out of ephemeral ports, file descriptors or socket buffers, and
kept running out through the whole backoff (about 15 seconds by default). The worker is
fine: this error never counts toward removing a worker from the pool. The usual cause is
a very tight loop of tiny jobs on one host, where closed sockets wait in `TIME_WAIT`.

Fix. The driver keeps connections to each worker and reuses them, so this appears only
when the shortage comes from elsewhere on the host. Check `netstat -an | grep -c TIME_WAIT`
and `ulimit -n`, raise the descriptor limit, and stop other processes that open many
short connections.

## Shuffle fetch waits and times out

Symptom. A reduce task fails with a gateway timeout from the map-output server.

Cause. The shuffle is registered, but no map output arrived within
`ATOMIC_MAP_OUTPUT_WAIT_SECS` (default 30).

Fix. Check that the map stage's workers are alive. Raise the variable if map stages
legitimately take longer than the wait.

## TLS

Every TLS failure names the peer and says which side lacks TLS or which certificate was
refused. The settings are in [Configuration](/guides/configuration/#tls).

### `requires TLS but this process has no TLS configuration`

Symptom. The driver fails at startup with that message, or `atomic stop` reports it, and
the worker logs `refused ...: does not speak TLS but TLS is configured here` or `closed the
connection during the TLS handshake`.

Cause. The worker has `ATOMIC_TLS_*` set and this process does not. The driver stops before
it sends a task and does not register the worker.

Fix. Set `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY` on the driver (or
`--tls-*` on `atomic stop`), or remove them from the workers.

### `does not speak TLS but TLS is configured here`

Symptom. A process with TLS configured fails to reach a peer with that message, or a shuffle
fetch fails with `refusing a plaintext connection to http://...`.

Cause. The peer has no TLS configuration. A process with TLS never falls back to plaintext.

Fix. Configure TLS on the peer, or remove it here. Every process of the cluster must agree.

### `the certificate of <peer> was not accepted`

Symptom. The handshake fails with a reason such as `UnknownIssuer` or `BadSignature`,
`ExpiredContext`, or `NotValidForNameContext`.

Cause. The peer's certificate was not signed by the CA this process trusts, has expired, or
is not valid for the address dialled. `NotValidForNameContext` lists the name expected and
the names the certificate presented; the expected IP address is missing from its subject
alternative names.

Fix. Reissue the certificate with the right address, or give every node certificate one shared
name and set `ATOMIC_TLS_SERVER_NAME` to it. Check validity with
`openssl x509 -in cert.pem -noout -dates -ext subjectAltName`.

### `rejected this process's TLS identity`

Symptom. The connection is accepted and then closed with a TLS alert such as `UnknownCA`,
`CertificateExpired` or `DecryptError`. The worker logs the handshake failure.

Cause. The peer refused this process's own certificate: signed by another CA, expired, or
missing. A server requires a client certificate on every connection.

Fix. Issue this process a certificate from the cluster CA. All nodes, the driver included,
need `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY`.

### `closed the connection during the TLS handshake`

Symptom. A worker logs this at debug level, often every few seconds.

Cause. A health check or port scanner connected and left without a handshake, such as a
Kubernetes `tcpSocket` probe. It is harmless.

## Reproduce a simulated failure

`atomic-simtest` runs the engine against scripted faults: fake workers that fail, hang,
or close mid-response, a proxy that drops or corrupts frames, and generated pipelines
checked against a sequential oracle. Every random choice comes from one seed. A failing
randomized test prints a line such as:

```text
ATOMIC_SIM_SEED=1234567890
```

Replay the same fault schedule with that value:

```bash
ATOMIC_SIM_SEED=1234567890 cargo test -p atomic-simtest
ATOMIC_SIM_SEED=1234567890 cargo test -p atomic-engine --test test_pipeline_diff
```

`ATOMIC_SIM_CASES` sets the number of generated pipelines. The real-process tests need
the `integration` binary:

```bash
cargo build -p atomic-engine --bin integration
cargo test -p atomic-simtest -- --ignored
```

`ATOMIC_INTEGRATION_BIN` overrides where the harness looks for it. A malformed
`ATOMIC_SIM_SEED` panics instead of being ignored, so a replay never silently runs a
different schedule.
