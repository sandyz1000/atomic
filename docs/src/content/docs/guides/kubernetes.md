---
title: Kubernetes
description: Deploy Atomic with the Helm chart, per-job worker pods, and atomic submit-k8s.
---

Atomic runs on Kubernetes in three ways:

- **Standing cluster.** The Helm chart installs a worker `StatefulSet` and runs the
  driver as a `Job` or `Deployment`.
- **Per-job workers.** With `allocator: kube` the driver creates dedicated worker pods
  for each job through the Kubernetes API and deletes them when the job ends.
- **One-off submission.** `atomic submit-k8s` creates a single driver `Job` and exits.

The chart is in `deploy/helm/atomic`, and the Dockerfiles are in `deploy/`.

## Images

| Dockerfile | Contents | Use |
|---|---|---|
| `deploy/Dockerfile` | One binary of your app, on a distroless non-root base | Driver and workers for Rust `#[task]` jobs. Choose the app with `--build-arg BIN=<package>`. |
| `deploy/Dockerfile.worker` | The `atomic-worker` binary with the Python (cloudpickle) and V8 runtimes, running as user 10001 | Workers for dynamically shipped Python and JavaScript tasks |

`deploy/Dockerfile` enables the `k8s` feature of `atomic-compute` by default so the
driver can allocate pods. Pass `--build-arg FEATURES=` for an image without it.
Rust tasks run only in the image that was built from the driver's code, because dispatch
is linked at compile time. See [Security](https://github.com/sandyz1000/atomic/blob/main/SECURITY.md)
for what the generic worker image allows.

```bash
docker build -f deploy/Dockerfile --build-arg BIN=joins -t myrepo/atomic:0.1.0-beta.1 .
docker push myrepo/atomic:0.1.0-beta.1
```

## Helm chart

```bash
helm install demo deploy/helm/atomic \
  --set image.repository=myrepo/atomic --set image.tag=0.1.0-beta.1 \
  --set worker.replicas=3
```

The driver finds standing workers by DNS: the chart passes
`--workers dns:<worker-service>:<taskPort>`, and the driver re-resolves the name
periodically, so pods added by the autoscaler join without a restart.

Main values (see `values.yaml` for all of them):

| Value | Default | Meaning |
|---|---|---|
| `allocator` | `static` | `static` uses the standing workers; `kube` creates pods per job |
| `worker.enabled` | `true` | Run the standing `StatefulSet`. Set `false` with `allocator: kube`. |
| `worker.replicas` | `3` | Standing worker count |
| `worker.taskPort` / `worker.shufflePort` | `10001` / `9090` | Task port and shuffle/health HTTP port |
| `worker.image.repository` / `.tag` | chart image | Image for the standing workers, for example the generic worker image |
| `driver.kind` | `Job` | `Job` for a batch program, `Deployment` for a service |
| `driver.args` | empty | Driver arguments; empty lets the chart choose |
| `k8s.namespace` / `k8s.workerImage` / `k8s.readyTimeoutSecs` | release namespace / chart image / `120` | Settings for `allocator: kube` |
| `autoscaling.enabled` | `false` | Horizontal autoscaling of workers |
| `auth.enabled` | `true` | Create and inject the auth-token Secret |
| `tls.enabled` / `tls.secretName` / `tls.serverName` | `false` / empty / empty | Mutual TLS for the driver and every worker; the Secret to mount and the shared certificate name |
| `networkPolicy.enabled` | `true` | Restrict worker traffic |
| `podDisruptionBudget.enabled` | `true` | `maxUnavailable: 1` for standing workers |
| `metrics.enabled` | `true` | Prometheus scrape annotations on worker pods |

### Auth token

The chart creates a `Secret` that holds `ATOMIC_AUTH_TOKEN` and injects it into the
driver and the workers with `secretKeyRef`. The token never appears in a ConfigMap or a
pod spec. On first install the chart generates a token and reuses it on upgrades. Under
`helm template` or a GitOps renderer, which cannot look the Secret up, set `auth.token`
or point `auth.existingSecret` and `auth.secretKey` at a Secret you manage. With
`allocator: kube` the Secret name reaches the driver as `ATOMIC_K8S_AUTH_SECRET`, so
per-job worker pods get the same token. `atomic stop` reads the token from
`ATOMIC_AUTH_TOKEN`.

### NetworkPolicy

With `networkPolicy.enabled`, workers accept connections only from the driver and from
other workers, and open connections only to other workers for shuffle. Set
`networkPolicy.allowDns=true` if workers resolve names, `networkPolicy.metricsFrom` to
admit a Prometheus, and `networkPolicy.extraEgress` for additional egress rules. Disable
the policy on clusters whose CNI does not enforce `NetworkPolicy`.

### Object-store credentials

Workers that read `s3://` data (for example distributed SQL over a store registered with
`register_object_store`) get their credentials from their own pod environment, never from the
plan the driver sends. On EKS, annotate the worker `ServiceAccount` with an IAM role (IRSA); the
pod then carries `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, which the S3 client reads. For
keys, put them in a Secret and inject them into the worker pods with `secretKeyRef` as
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Grant each worker role read access to the
buckets, and add egress to the store with `networkPolicy.extraEgress`, because the default policy
lets workers open connections only to other workers. The credential sources are the S3 client's
own (`object_store`'s `AmazonS3Builder::from_env()`); this repository has not tested IRSA or
instance roles.

### TLS

`tls.enabled=true` with `tls.secretName=<secret>` mounts a Secret that holds `ca.crt`,
`tls.crt` and `tls.key` read-only at `/etc/atomic/tls` in the driver and in every worker,
and sets `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY` for both. With
`allocator: kube` the per-job worker pods get the same Secret. The Secret must exist before
install. Task dispatch, the capability handshake, the signal port, shuffle, the map-output
tracker and worker registration all use mutual TLS; see
[Configuration](/guides/configuration/#tls) for the list and `SECURITY.md` for what is not
covered (the Prometheus endpoint).

Clients verify the address they dial, and pod IPs are not known when a Secret is issued. A
Secret shared by all pods therefore needs `tls.serverName`: a DNS name that every
certificate carries as a subject alternative name, which the chart sets as
`ATOMIC_TLS_SERVER_NAME` (and `ATOMIC_K8S_TLS_SERVER_NAME` for per-job pods). Without it, each
pod needs its own certificate naming its IP. Because all pods then share one private key,
treat the Secret as a credential for the whole cluster and keep it out of other
namespaces.

```bash
scripts/gen_test_certs.sh certs atomic-node=DNS:atomic-node
kubectl create secret generic atomic-tls \
  --from-file=ca.crt=certs/atomic-node/ca.crt \
  --from-file=tls.crt=certs/atomic-node/tls.crt \
  --from-file=tls.key=certs/atomic-node/tls.key
helm install demo deploy/helm/atomic --set tls.enabled=true \
  --set tls.secretName=atomic-tls --set tls.serverName=atomic-node
```

With the token or TLS enabled the startup probe is a connect to the task port: the shuffle
server's `/health` needs the token and a client certificate, which a kubelet `httpGet`
cannot present. The certificates from `gen_test_certs.sh` last 30 days; use cert-manager or
your own PKI for anything longer.

### Hardening defaults

Pods run as a non-root user (65532) with a read-only root filesystem, no privilege
escalation and all capabilities dropped. `/tmp` is a writable `emptyDir` capped by
`tmpSizeLimit`. A worker becomes ready once its task port accepts connections, after a
startup probe on the shuffle server's `/health`.

## Per-job workers (`allocator: kube`)

Set `allocator=kube` and `worker.enabled=false`. The chart then adds a `Role` and
`RoleBinding` that let the driver's service account manage pods, and it injects
`POD_NAME` and `POD_UID` so worker pods carry an `OwnerReference` to the driver:
Kubernetes deletes them if the driver dies.

```bash
helm install demo deploy/helm/atomic \
  --set image.repository=myrepo/atomic --set image.tag=0.1.0-beta.1 \
  --set allocator=kube --set worker.enabled=false
```

Job code requests workers with a `ResourceProfile`:

```rust
ctx.with_workers(
    ResourceProfile::new(6).with_cpu("4", "8").with_memory("8Gi", "16Gi"),
    |sc| sc.parallelize_typed(data, 6).map_task(Heavy).collect(),
).await?;
```

The driver reads the allocator settings from `ATOMIC_ALLOCATOR` and `ATOMIC_K8S_*`
(see [Configuration](/guides/configuration/#kubernetes-allocator)).

## `atomic submit-k8s`

`helm install` suits standing deployments. `atomic submit-k8s` creates one
`batch/v1 Job` named `atomic-job-<id>` for a single run and exits. It is part of
`atomic-cli` built with the `k8s` feature:

```bash
cargo install --path crates/atomic-cli --features k8s
```

The namespace needs the RBAC from the chart: either a full install with
`--set allocator=kube`, or only the RBAC and service account with
`--set driver.enabled=false`.

The driver binary reaches the pod in one of two ways. Exactly one of the flags is
required.

```bash
# --image: an image you built and pushed
atomic submit-k8s --image myrepo/atomic:0.1.0-beta.1 --namespace demo \
  --dynamic-workers --worker-image myrepo/atomic:0.1.0-beta.1 -- --my-job-flag foo

# --binary: stage the compiled binary to S3, no image build
atomic build --target x86_64-unknown-linux-musl
atomic submit-k8s --binary target/x86_64-unknown-linux-musl/release/my_app \
  --namespace demo --s3-bucket my-staging-bucket \
  --dynamic-workers --worker-image myrepo/atomic:0.1.0-beta.1 -- --my-job-flag foo
```

| Flag | Meaning |
|---|---|
| `--image` / `--binary` | Pre-built image, or a local binary to stage (one of the two) |
| `--s3-bucket`, `--s3-prefix` | Staging location for `--binary`; the bucket is required with `--binary` |
| `--bootstrap-image` | Fetch-and-exec image for `--binary`. Default: `ghcr.io/atomic-rs/atomic-bootstrap:<CLI version>`, never `:latest` |
| `--namespace` | Namespace for the Job (default `default`) |
| `--service-account` | Service account for the Job and worker pods |
| `--dynamic-workers` | Sets `ATOMIC_ALLOCATOR=kube` on the driver so its code can call `ctx.with_workers(...)` |
| `--worker-image` | Image for per-job worker pods; defaults to `--image`, required with `--binary` |
| `--task-port` | Worker task port (default `10001`) |
| `--auth-secret`, `--auth-secret-key` | Secret and key holding the auth token; becomes `ATOMIC_AUTH_TOKEN` on the driver and worker pods (key default `token`) |
| `--tls-secret` | Secret with `ca.crt`, `tls.crt` and `tls.key`, mounted at `/etc/atomic/tls` |
| `--ttl-seconds-after-finished` | Delete the finished Job after this many seconds |
| `-- <args>` | Arguments for the driver program |

Without `--dynamic-workers`, point the driver at standing workers with
`-- --workers dns:<service>:<port>`. Follow the run with
`kubectl logs -f job/<name> -n <namespace> -c driver`; the CLI prints the name and the
command after it creates the Job.

### Mixed-architecture node pools

The driver pod and the worker pods may run on nodes of different CPU architectures (for
example an arm64 driver node and amd64 workers) as long as every image is built from the same
source, `Cargo.lock` and `atomic` release. A registered worker is checked against the driver's
platform as described in [Deployment](/guides/deployment/#mixed-architectures): architecture and
operating system may differ; endianness, pointer width, the wire schema and the `atomic`,
DataFusion and Arrow versions must not. A worker that fails the check is refused with an error
naming the field (see [Troubleshooting](/guides/troubleshooting/#worker-rejected-platform-field-differs)),
so a pool built from a stale image fails at registration, not mid-query. With `--binary`, the
staged binary must match the architecture of the node that runs the driver pod.

### `atomic-bootstrap`

With `--binary` the CLI reads the file, computes its SHA-256, uploads it with the
default AWS credential chain to `s3://<bucket>/[<prefix>/]atomic-job-<id>/app`, and
creates a Job with an init container named `fetch`. The init container runs
`atomic-bootstrap` with three variables:

| Variable | Meaning |
|---|---|
| `ATOMIC_FETCH_URL` | `s3://bucket/key` of the staged binary; other schemes are rejected |
| `ATOMIC_FETCH_DEST` | Path to write the binary to |
| `ATOMIC_FETCH_SHA256` | 64 hex characters, required |

`atomic-bootstrap` downloads the object, hashes it, and writes nothing unless the hash
matches. It marks the file executable and exits. The main container then runs the
binary directly, so the bootstrap program never executes your code. The repository does
not contain a Dockerfile or workflow that builds the default bootstrap image; build the
`atomic-bootstrap` package into an image yourself and pass `--bootstrap-image` if the
default is not available to your cluster.
