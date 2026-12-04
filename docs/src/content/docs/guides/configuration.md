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
`--driver`, `--port`, `--workers` and `--local-ip`, plus `ATOMIC_AUTH_TOKEN` and the
`ATOMIC_ALLOCATOR` / `ATOMIC_K8S_*` variables. It does not read the other variables on
this page; a program that needs them builds its `Config` explicitly or with
`Config::from_env()`.

`Config::validate()` rejects a worker without a port, a distributed driver with no
workers (unless a DNS target or the Kubernetes allocator supplies them), a partial TLS
triple, a missing TLS file, a zero port, and `max_task_failures = 0`.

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

TLS is always compiled in; there is no feature flag. It activates only when all three
paths are set; a partial set fails `Config::validate()`.

| Env var | Config field | Description |
|---|---|---|
| `ATOMIC_TLS_CA_CERT` | `tls_ca_cert` | Path to the cluster CA certificate (PEM) |
| `ATOMIC_TLS_CERT` | `tls_cert` | Path to this process's certificate (PEM) |
| `ATOMIC_TLS_KEY` | `tls_key` | Path to this process's private key (PEM) |

With TLS configured, the shuffle HTTP server requires a client certificate signed by
the CA, and shuffle fetches use `https`. A worker with TLS configured also wraps its
task port in TLS. The driver's task-dispatch client connects over plain TCP and does
not perform a TLS handshake, so the driver-to-worker task path is not encrypted today.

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

---

## Worker flags

A worker is the same binary started with `--worker --port N`:

```bash
./my_app --worker --port 10001 --local-ip 10.0.0.101
```

The standalone `atomic-worker` binary accepts `--worker`, `--port` (default `10000`),
`--local-ip`, and the TLS and token settings as flags or environment variables
(`--auth-token` / `ATOMIC_AUTH_TOKEN`, `--tls-ca-cert` / `ATOMIC_TLS_CA_CERT`,
`--tls-cert` / `ATOMIC_TLS_CERT`, `--tls-key` / `ATOMIC_TLS_KEY`). A worker's shutdown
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
