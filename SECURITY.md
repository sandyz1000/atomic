# Security Policy

## Supported Versions

Atomic is pre-1.0. The current release is `0.1.0-beta.1`. Security fixes land on `main` and
ship in the latest `0.1.x` release or beta; earlier pre-releases do not receive backports.

| Version | Supported |
| ------- | --------- |
| `0.1.0-beta.1` and later `0.1.x` releases | Yes |
| anything older | No |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

To report a security issue, email [sandip.dey1988@yahoo.com](mailto:sandip.dey1988@yahoo.com) with the subject line `[SECURITY] Atomic — <brief description>`.

Include:

- A description of the vulnerability and its potential impact
- Steps to reproduce or proof-of-concept code
- Any suggested mitigations if you have them

You should receive an acknowledgement within **48 hours** and a more detailed response within **7 days** indicating the next steps. After the initial response you will be kept informed of the progress toward a fix and disclosure.

## Scope

The following components are in scope:

- `atomic-compute`, `atomic-data`, `atomic-scheduler` — core Rust execution engine
- `atomic-worker` — standalone worker binary (TCP listener, task execution)
- `atomic-cli` — SSH/SFTP binary distribution tool
- `atomic-py`, `atomic-js` — language binding crates
- `atomic-sql` — SQL/DataFrame layer
- CI/CD workflows and release pipelines

The following are **out of scope** for the security program:

- Issues in third-party dependencies (please report to the respective upstream project)
- Theoretical vulnerabilities without a practical attack path
- Denial of service from running untrusted user-provided RDD tasks (workers execute arbitrary user code by design; isolate worker machines accordingly)

## Threat Model

This section states what the code does today. A deployment is only as strong as the weakest
setting below, so read it with the operator checklist that follows.

### Trust boundaries

- **Driver to worker (TCP task port).** A worker executes whatever task envelope a peer sends
  to its task port. Access control is the shared cluster auth token and, when TLS is
  configured, a client certificate signed by the cluster CA. With neither, any process that
  can reach the port can run registered Rust tasks and, on a worker with the embedded
  runtimes (`atomic-worker`), arbitrary Python and JavaScript.
- **Worker to worker (shuffle HTTP), the map-output tracker, and worker to driver
  (registration HTTP).** These endpoints require `Authorization: Bearer <token>` when a token
  is configured and a CA-signed client certificate when TLS is configured.
- **Shutdown signal port (task port + 10).** A signal must carry the token when one is
  configured and arrive over mutual TLS when TLS is configured; anything else is dropped.
- **Operator to worker host (SSH/SFTP).** `atomic ship` verifies the host key against
  `~/.ssh/known_hosts` and rejects unknown hosts.

### Code execution

- **Rust tasks** are dispatched by string ID against a registry linked into the binary. A
  worker cannot run a function it was not built with, and the registry fingerprint check
  refuses workers built from a different registry.
- **Python and JavaScript tasks are code execution by design.** The function travels in the
  task envelope (Python through `cloudpickle`, JavaScript as source text). A worker runs these
  steps only when code shipping is enabled on it (`ATOMIC_ALLOW_CODE_SHIPPING=1` or
  `Config::allow_code_shipping`) and a non-empty auth token is set. Otherwise the step fails with
  the typed `code_shipping_disabled` or `code_shipping_no_token` error, the worker keeps running,
  and the driver receives a failure result. Only workers built with the `python` or `js` runtime
  feature (the `atomic-worker` binary enables both) accept these tasks. Treat the token as a
  credential that grants code execution on every worker with code shipping enabled.
- **JavaScript** runs in a fresh V8 isolate per job, created by `deno_core` with no extensions:
  no filesystem, network, environment or process access, a heap limit, and a watchdog that
  terminates execution at the wall-clock deadline. Globals do not persist between jobs.
- **Python** runs in a hardened subprocess per step: a cleared environment, no inherited file
  descriptors, a scratch working directory that is deleted afterwards, resource limits, and a
  deadline and memory check enforced by the parent. On Linux the subprocess also sets
  `no_new_privs` and installs a seccomp filter that denies sockets, `execve`, `ptrace`,
  cross-process memory access and `io_uring` (`ATOMIC_PYTHON_SECCOMP=off` disables it,
  `required` fails the job when it cannot be installed). On macOS there is no network or
  file-system deny. CPython cannot restrict a function that is already running, so the
  containment is not a defence against a determined attacker; run workers that execute
  untrusted Python in containers or virtual machines. The Python source allowlist (imports,
  `eval`, `open`) gives readable errors and is not the security boundary.
- **Limits.** Each job runs under the sandbox limits: 60 s wall clock, 256 MiB memory, 64 MiB
  output and 64 KiB source by default, lowered or raised with `ATOMIC_CODE_TIMEOUT_SECS`,
  `ATOMIC_CODE_HEAP_MB`, `ATOMIC_CODE_MAX_OUTPUT_MB` and `ATOMIC_CODE_MAX_SOURCE_BYTES` on the
  worker. When `ATOMIC_AUDIT_LOG` names a file, every execution appends one line (time, language,
  source hash, row count, duration, outcome) and never row data.
- **SQL script UDFs** (`AtomicSqlContext::register_script_udf`, the `atomic_define_udf` MCP tool)
  are Python or JavaScript source that travels in a distributed SQL plan. They run in the same
  sandbox and under the same gate, limits and audit log as the steps above, once per batch. A
  worker decodes one only when code shipping is enabled on it and an auth token is set; otherwise
  the plan fails before any row is read. The plan can lower a worker's limits and never raise
  them. On the driver, in-process evaluation needs no gate, because it runs in the sandbox and
  not in the driver's own interpreter. A function sees only the argument values of the rows in
  its batch. It can encode them into its output, and the output reaches the query's caller; the
  policy does not stop that. A script UDF is not part of the registry fingerprint, since it is
  data, not compiled code; the gate is its only check on a worker.

### Transport

- **Frame size.** Every transport frame carries a length that readers check against a cap
  before allocating: 64 MiB by default, configurable with `ATOMIC_MAX_FRAME_LEN`. The first
  frame of a connection to a worker with a token must be an `Auth` frame of at most 4 KiB;
  anything else is dropped before its payload is read. A frame header must arrive within 30
  seconds. A malformed frame is answered with an `Error` frame and ends only that connection.
- **Token comparison** is constant time.
- **Wire decoding.** Envelopes are `rkyv` with validation, carry a schema version, and are
  rejected on a version mismatch. At registration the driver also compares the worker's platform
  (endianness, pointer width, wire schema, `atomic`, DataFusion and Arrow versions) and refuses a
  worker that differs. `fuzz/` holds targets for the frame and envelope decoders.
- **TLS.** Set `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY` (all three; a
  partial set stops the process at startup) and every connection between Atomic processes is
  mutual TLS, in both directions:
  - driver to worker: task dispatch, the capability handshake (including DNS discovery and
    per-job worker pods) and the heartbeat probe;
  - the worker signal port, for `Context::stop()` and `atomic stop`;
  - worker-to-worker and driver shuffle fetch, and the shuffle server's own status check;
  - the map-output tracker server and its client, where a `MapOutputTracker` master serves
    lookups (the default job flow keeps map outputs in the driver and starts no tracker server);
  - the driver's worker-registration endpoint.

  A server rejects a peer without a certificate signed by the CA. A client verifies the
  server's certificate against the CA, its validity dates, and the IP address or name it
  dialled, or the single shared name in `ATOMIC_TLS_SERVER_NAME` when that is set. TLS
  1.2 and 1.3 are offered with rustls defaults.
- **No silent downgrade.** A process with TLS configured does not fall back to plaintext: it
  refuses an `http://` shuffle URI and a peer that does not answer the handshake, with a typed
  error, and sends no task or token before the handshake completes. A process without TLS
  that dials a TLS-only worker gets a `requires TLS` error and the driver does not register
  that worker. A process without TLS speaks plaintext by definition, so its first frames,
  including the token, leave unencrypted before it learns the peer wanted TLS.
- **What TLS does not cover.** The Prometheus `/metrics` endpoint is plaintext and
  unauthenticated; keep it off untrusted networks with the `NetworkPolicy`. Any certificate
  the cluster CA signs may act as driver or worker; there are no separate roles, so the CA
  must sign only cluster nodes. Certificate revocation (CRL, OCSP) is not checked; replace
  certificates and restart nodes to rotate. The token, which still gates every endpoint when
  set, travels inside TLS. Python and JavaScript code shipping, `pi-atomic`, SSH/SFTP and
  connections to user data sources (S3, Kafka) are separate; see their sections.
- **Without a token and without TLS** every endpoint above accepts any peer that can reach
  it. Run that way only on a network where every peer is trusted.

### Supply chain

- `atomic ship` uploads to `<path>.tmp`, verifies the SHA-256 on the remote host, and only
  then renames. `--sha256` pins the expected hash, the hash of the shipped binary is recorded
  in `.atomic/cluster.toml`, and `atomic submit` without `--workers` refuses a rebuilt binary
  whose hash differs from the recorded one.
- `atomic submit-k8s --binary` records the binary's SHA-256 in the Job. `atomic-bootstrap`
  requires `ATOMIC_FETCH_SHA256` and writes nothing unless the downloaded bytes match.
- CI runs `cargo deny check licenses bans advisories`.

### Recommended hardened deployment

- Run workers as containers as a non-root user with a read-only root filesystem, no
  privilege escalation and all capabilities dropped. The Helm chart in `deploy/helm/atomic`
  and the images built from `deploy/Dockerfile` and `deploy/Dockerfile.worker` do this by
  default.
- Set `ATOMIC_AUTH_TOKEN` from a Kubernetes `Secret` (`auth.enabled=true`, the chart default).
  Never put the token in a ConfigMap, a command line, or an image.
- Turn on mutual TLS (`tls.enabled=true`, with `tls.serverName` for certificates shared by
  pods) when the pod network is not fully trusted. Without it the task payloads, shuffle data
  and the token cross the network in clear.
- Keep the `NetworkPolicy` the chart installs (`networkPolicy.enabled=true`): workers accept
  connections only from the driver and from other workers, and open connections only to other
  workers. Use a CNI that enforces `NetworkPolicy`.
- Do not expose the task port, the signal port, or the shuffle port outside the cluster
  network.
- Use the generic `atomic-worker` image (Python and V8) only for jobs whose submitters you
  trust with code execution. Use the driver's own image, which has no embedded runtimes unless
  the application enables them, for Rust-only jobs.
- Expose `pi-atomic` over HTTP only on loopback, or behind a bearer token of at least 16
  characters with an explicit Host allow-list (see the `pi-atomic` guide).

## Security Considerations for Operators

- **Worker isolation**: Workers execute arbitrary Rust `#[task]` functions linked into the binary at compile time and Python/JavaScript tasks at runtime. Run workers on isolated machines or containers with appropriate resource limits.
- **Auth token**: Set `ATOMIC_AUTH_TOKEN` identically on the driver and every worker.
- **TLS**: Set `Config::tls_*` or the `ATOMIC_TLS_*` env vars on every process, driver and `atomic stop` included. TLS is always compiled in; there is no feature flag. The threat model above lists what it covers and what it does not. `scripts/gen_test_certs.sh` makes certificates for a test cluster; use your own PKI for a real one.
- **S3 credentials**: Use IAM instance roles or environment variables; never embed credentials in source code.
- **SSH key management**: `atomic ship` reads SSH private keys from the default agent or key path; ensure key permissions are `0600`.
