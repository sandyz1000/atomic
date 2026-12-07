---
title: Configuration Reference
description: All ATOMIC_* environment variables and Config struct fields.
---

A driver or worker is configured by a [`Config`](https://docs.rs/atomic-compute) value.
Rust programs build it with a constructor and pass it to
`Context::new_with_config()`. The Python and Node.js bindings build it from
`ATOMIC_*` environment variables (`Config::from_env()`).

| Constructor | Use |
|---|---|
| `Config::local()` | Local driver: every partition runs on a thread pool in the process |
| `Config::distributed_driver(local_ip, workers)` | Driver that dispatches to the given `SocketAddrV4` workers |
| `Config::worker(local_ip, port)` | Worker process |
| `Config::from_env()` | Reads the environment variables below; used by the bindings |

All fields are public. Adjust a constructed value before use:

```rust
use atomic_compute::context::Context;
use atomic_compute::env::Config;
use std::time::Duration;

let mut config = Config::distributed_driver(
    "10.0.0.100".parse()?,
    vec!["10.0.0.101:10001".parse()?, "10.0.0.102:10001".parse()?],
);
config.metrics_port = Some(9090);
config.shuffle_spill_threshold = Some(512 * 1024 * 1024);
config.max_task_failures = 6;
config.job_timeout = Some(Duration::from_secs(600));
config.validate()?;
let ctx = Context::new_with_config(config)?;
```

`AtomicApp::build()` creates the context itself. It reads the flags `--worker`,
`--driver`, `--port`, `--workers` and `--local-ip`, plus `ATOMIC_AUTH_TOKEN`, the
`ATOMIC_TLS_*` variables, `ATOMIC_SHUFFLE_SERVICE_PORT` and the `ATOMIC_ALLOCATOR` /
`ATOMIC_K8S_*` variables. It does not read the other variables on
this page; a program that needs them builds its `Config` explicitly or with
`Config::from_env()`.

`Config::validate()` rejects a worker without a port, a distributed driver with no
workers (unless a DNS target or the Kubernetes allocator supplies them), a partial TLS
triple, a missing or malformed TLS file, a zero port, and `max_task_failures = 0`.

---

## Core settings

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_DEPLOYMENT_MODE` | `mode` | `local` | `local` or `distributed` |
| `ATOMIC_LOCAL_IP` | `local_ip` | `127.0.0.1` | IPv4 address this process binds to for the shuffle server and worker registration. Required in distributed mode. |
| `ATOMIC_LOCAL_DIR` | `work_dir` | OS temp dir | Directory for shuffle spill files and the RDD cache |
| `ATOMIC_SHUFFLE_SERVICE_PORT` | `shuffle_port` | OS-assigned | Port for the shuffle HTTP server |
| `ATOMIC_REGISTER_PORT` | `register_port` | disabled | Port of the driver's worker self-registration endpoint (`POST /register`) |
| `ATOMIC_SLAVE_DEPLOYMENT` | `worker` | `false` | `true` makes `Config::from_env()` build a worker config |
| `ATOMIC_SLAVE_PORT` | `worker.port` | none | Task port; required when `ATOMIC_SLAVE_DEPLOYMENT=true` |
| `ATOMIC_WORKER_MAX_CONCURRENT_TASKS` | `worker.max_concurrent_tasks` | CPU count | Tasks a worker runs at once |
| `ATOMIC_LOG_LEVEL` | `log.log_level` | `info` | `error`, `warn`, `info`, `debug`, `trace` |
| `ATOMIC_LOG_CLEANUP` | `log.log_cleanup` | `true` in release builds | Remove log files on exit |

`Config.workers` has no environment variable. In the bindings, a distributed driver
reads its workers from `~/hosts.conf`, a TOML file with `master` (an address) and
`slaves` (a list of `user@ip:port` strings). A Rust driver passes them to
`Config::distributed_driver`, or to `--workers ip:port,...` /
`--workers dns:<host>:<port>` when it uses `AtomicApp`. A `dns:` target is re-resolved
periodically, so workers that scale in or out are picked up.

---

## Shuffle and memory

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_SHUFFLE_SPILL_THRESHOLD` | `shuffle_spill_threshold` | none (no spill) | Bytes of in-memory shuffle data before spilling to disk |
| `ATOMIC_COALESCE_SHUFFLE_THRESHOLD_BYTES` | `coalesce_shuffle_threshold_bytes` | `0` (disabled) | Merge small reduce partitions when the stage total is below this threshold |
| `ATOMIC_SORT_SHUFFLE_THRESHOLD` | `sort_shuffle_threshold` | `200` | Reduce-partition count at or above which map tasks write one consolidated data blob plus an offset index |
| `ATOMIC_REDUCE_SPILL_THRESHOLD_RUNS` | none | `64` | Number of map outputs one reduce partition draws from before the fetch switches to disk-spilled lazy runs |
| `ATOMIC_MAP_OUTPUT_WAIT_SECS` | none | `30` | Seconds a map-output lookup waits for a registered shuffle to receive locations before the server answers `504 Gateway Timeout` |

---

## Observability

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_METRICS_PORT` | `metrics_port` | disabled | Port that serves `GET /metrics` in Prometheus text format |

---

## Reliability

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_MAX_TASK_FAILURES` | `max_task_failures` | `4` | Failures one `(stage, partition)` may accumulate, counting task retries and stage resubmits together, before the job fails with `MaxTaskFailures`. Minimum 1. |
| `ATOMIC_JOB_TIMEOUT_SECS` | `job_timeout` | none | Wall-clock budget for one job, covering queueing, dispatch retries and stage resubmits. `0` or unset disables it. A job past its budget fails with `JobTimeout`. |
| `ATOMIC_ALLOW_UNVERSIONED_WORKERS` | `allow_unversioned_workers` | `false` | Accept workers that report registry fingerprint 0 (a binary with no version information). Off by default: such workers are refused, like a worker whose fingerprint differs from the driver's. |
| `ATOMIC_HEARTBEAT_INTERVAL_SECS` | `heartbeat_interval_secs` | `0` (disabled) | How often the driver probes each worker's `/health` endpoint |
| `ATOMIC_HEARTBEAT_TIMEOUT_MS` | `heartbeat_timeout_ms` | `2000` | Per-probe timeout |
| `ATOMIC_DRAIN_TIMEOUT_MS` | `drain_timeout_ms` | `30000` | How long `Context::stop()` waits for in-flight tasks before it proceeds |

When a worker dies after a shuffle-map stage completes, the driver recomputes the
lost map partitions on live workers and retries the fetching stage. If no live worker
can recompute a lost partition, the job fails with `JobAborted` instead of completing
with missing data. A job ends with its results or with one of the typed errors
`MaxTaskFailures`, `JobTimeout`, `Cancelled` and `JobAborted`.
[Troubleshooting](/guides/troubleshooting/) lists the messages and what they mean.

---

## Code shipping and sandbox

A worker runs Python and JavaScript steps only when code shipping is enabled and an auth token
is set. Each step then runs in the sandbox under these limits. The limit variables are read by
the process that runs the step: a worker, or the driver for in-process evaluation.

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_ALLOW_CODE_SHIPPING` | `allow_code_shipping` | `false` | `1` or `true` lets a worker run shipped Python and JavaScript steps. Without it, or without a non-empty `ATOMIC_AUTH_TOKEN`, the step fails with `code_shipping_disabled` or `code_shipping_no_token`. |
| `ATOMIC_CODE_TIMEOUT_SECS` | none | `60` | Wall-clock limit of one job |
| `ATOMIC_CODE_HEAP_MB` | none | `256` | V8 heap limit, or the Python subprocess's memory limit |
| `ATOMIC_CODE_MAX_OUTPUT_MB` | none | `64` | Largest output of one job |
| `ATOMIC_CODE_MAX_SOURCE_BYTES` | none | `65536` | Largest function source |
| `ATOMIC_AUDIT_LOG` | none | disabled | File that receives one line per execution (time, language, source hash, row count, duration, outcome), never row data |
| `ATOMIC_PYTHON` | none | `python3` | Interpreter that runs Python steps; it needs `cloudpickle` for shipped RDD functions |
| `ATOMIC_PYTHON_SECCOMP` | none | on (Linux) | `off` disables the Linux seccomp filter; `required` fails the job when the filter cannot be installed |

---

## Transport limits

| Env var | Default | Description |
|---|---|---|
| `ATOMIC_MAX_FRAME_LEN` | `67108864` (64 MiB) | Largest transport frame payload, in bytes, read once per process. Every reader checks a frame's declared length against it before allocating. An invalid value is ignored with a warning. The length field is 32 bits, so larger values are capped at `u32::MAX`. |

Set the same value on the driver and every worker. A task whose encoded partition
exceeds the limit fails with a frame-size error; raise the limit or use more partitions.

---

## Authentication

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_AUTH_TOKEN` | `auth_token` | none (disabled) | Shared cluster secret. Must be identical on the driver and every worker. |

When set, a worker requires every task connection to open with a matching auth frame,
and the shuffle server and worker-registration HTTP endpoints require
`Authorization: Bearer <token>`. The shutdown signal port requires the token too.
Requests without a valid token are rejected. Tokens are compared in constant time.

When unset, any process that can reach a worker's task port can execute registered
tasks and read shuffle data. Run without a token only on a network where every peer is
trusted. The token authenticates peers but does not encrypt traffic. See
[`SECURITY.md`](https://github.com/sandyz1000/atomic/blob/main/SECURITY.md) for the
threat model.

---

## TLS

TLS is always compiled in; there is no feature flag. The three paths are one setting: set
all three and every connection of the process is mutual TLS, set none and the process is
plaintext. A partial set, an unreadable or malformed file, a key that does not match its
certificate, or a server name without the paths fails `Config::validate()`. `start_worker`,
`Context::new_with_config` and `atomic-worker` all validate, so a node stops at startup
instead of running half secured.

| Env var | Config field | Description |
|---|---|---|
| `ATOMIC_TLS_CA_CERT` | `tls_ca_cert` | Path to the cluster CA certificate (PEM) |
| `ATOMIC_TLS_CERT` | `tls_cert` | Path to this process's certificate chain (PEM) |
| `ATOMIC_TLS_KEY` | `tls_key` | Path to this process's private key (PEM; PKCS#8, PKCS#1 or SEC1) |
| `ATOMIC_TLS_SERVER_NAME` | `tls_server_name` | Optional DNS name every node certificate carries; see below |

**Precedence**, highest first: a `Config` field assigned in code (or the matching flag of
`atomic-worker` and `atomic stop`), then the environment variable, then off. `Config::local()`,
`Config::distributed_driver()`, `Config::worker()` and `Config::from_env()` all read the
variables when they build the `Config`, and `AtomicApp::build()` is built on them, so one
set of variables configures a driver, a worker and the standalone binaries alike. An empty
variable counts as unset.

### What it covers

With TLS configured, these connections are all mutual TLS, and each side requires the
other's certificate to chain to the cluster CA:

| Connection | Dialer | Listener |
|---|---|---|
| Task dispatch | driver | worker task port |
| Capability handshake and DNS discovery probe | driver | worker task port |
| Heartbeat probe | driver | worker task port or shuffle port |
| Shutdown signal port (task port + 10) | driver on `Context::stop()`, `atomic stop` | worker |
| Shuffle fetch | any process that reduces | worker shuffle server |
| Map-output lookup, wherever a `MapOutputTracker` master serves one | any non-master process | tracker server on the master |
| Worker registration (`POST /register`) | worker | driver |

The cluster token is still required where one is set; it travels inside the TLS
connection. The Prometheus `/metrics` endpoint is not covered: it is read-only and stays
plaintext.

### How peers are checked

A server demands a client certificate and rejects one the CA did not sign. A client
verifies the server's certificate against the CA, its validity dates, and the server's
identity: the IP address or host name it dialled (a worker at `10.0.0.5:10001` must present a
certificate with the IP address `10.0.0.5` as a subject alternative name). When
`ATOMIC_TLS_SERVER_NAME` is set, clients verify that one name instead of the address,
which suits clusters where addresses are unknown when certificates are issued, such as
Kubernetes pods sharing a Secret; every node certificate must then carry the name.

Every process both listens and dials, so a certificate must be valid for both server and
client use (extended key usage `serverAuth` and `clientAuth`). Any certificate the
CA signs is accepted in any role: there is no separate driver identity. Certificate
revocation is not checked; rotate by reissuing certificates and restarting the nodes.

### Mismatches fail

Once TLS is configured, nothing falls back to plaintext. A process with TLS refuses an
`http://` shuffle URI and a peer that does not answer the handshake, and reports which peer
and why (`does not speak TLS but TLS is configured here`). A process without TLS that reaches
a TLS-only worker reports `requires TLS but this process has no TLS configuration`, and the
driver refuses to register that worker. See [Troubleshooting](/guides/troubleshooting/#tls).
A process without TLS speaks plaintext, so its first frames, including the cluster token,
leave in clear; it learns that the peer wanted TLS from the reply.

`atomic stop` takes `--tls-ca-cert`, `--tls-cert`, `--tls-key` and `--tls-server-name`
(or the same variables) and sends the signal over TLS. To make certificates for a test
cluster, see [Deployment](/guides/deployment/#generate-certificates-for-a-test-cluster).

---

## Kubernetes allocator

Read by `AtomicApp::build()` and `Config::from_env()`. The allocator creates dedicated
worker pods per job. See [Kubernetes](/guides/kubernetes/).

| Env var | Config field | Default | Description |
|---|---|---|---|
| `ATOMIC_ALLOCATOR` | `allocator` | `static` | `static` scopes jobs over the existing workers; `kube` creates pods per job (needs the `k8s` feature) |
| `ATOMIC_K8S_NAMESPACE` | `kube.namespace` | `default` | Namespace for worker pods |
| `ATOMIC_K8S_WORKER_IMAGE` | `kube.worker_image` | empty | Image for worker pods |
| `ATOMIC_K8S_SERVICE_ACCOUNT` | `kube.service_account` | namespace default | Service account for worker pods |
| `ATOMIC_K8S_TASK_PORT` | `kube.task_port` | `10001` | Worker task port |
| `ATOMIC_K8S_READY_TIMEOUT_SECS` | `kube.ready_timeout_secs` | `120` | Seconds to wait for a worker pod to become ready |
| `ATOMIC_K8S_AUTH_SECRET` | none | none | Secret holding the auth token; becomes `ATOMIC_AUTH_TOKEN` on worker pods through `secretKeyRef` |
| `ATOMIC_K8S_AUTH_SECRET_KEY` | none | `token` | Key inside that Secret |
| `ATOMIC_K8S_TLS_SECRET` | none | none | Secret with `ca.crt`, `tls.crt` and `tls.key`, mounted at `/etc/atomic/tls` |
| `ATOMIC_K8S_TLS_SERVER_NAME` | none | none | Shared name the node certificates carry; becomes `ATOMIC_TLS_SERVER_NAME` on worker pods |

---

## Worker flags

A worker is the same binary started with `--worker --port N`:

```bash
./my_app --worker --port 10001 --local-ip 10.0.0.101
```

The standalone `atomic-worker` binary accepts `--worker`, `--port` (default `10000`),
`--local-ip`, and the TLS and token settings as flags or environment variables
(`--auth-token` / `ATOMIC_AUTH_TOKEN`, `--tls-ca-cert` / `ATOMIC_TLS_CA_CERT`,
`--tls-cert` / `ATOMIC_TLS_CERT`, `--tls-key` / `ATOMIC_TLS_KEY`,
`--tls-server-name` / `ATOMIC_TLS_SERVER_NAME`). A flag beats the variable. A worker's shutdown
signal port is its task port plus 10.

```rust
let app = AtomicApp::build().await?;
match app.role {
    AppRole::Worker { .. } => app.run_worker(),   // never returns
    AppRole::Driver => {
        let ctx = app.driver_context()?;
        // job logic
    }
}
```

---

## Simulation harness

Test-only variables read by `atomic-simtest` and the tests that use it.

| Env var | Default | Description |
|---|---|---|
| `ATOMIC_SIM_SEED` | random from the clock | Seed for fault schedules and generated pipelines. Set it to replay a failing run. |
| `ATOMIC_SIM_CASES` | per test | Number of generated pipelines in the differential tests |
| `ATOMIC_INTEGRATION_BIN` | `target/{debug,release}/integration` | Path to the `integration` binary that `LocalCluster` starts as workers |
