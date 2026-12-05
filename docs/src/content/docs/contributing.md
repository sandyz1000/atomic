---
title: Contributing
description: Set up a development environment and submit changes to Atomic.
---

This page is the single source for contributor guidance. The repository's
`CONTRIBUTING.md` links here.

## Prerequisites

- **Rust** (stable, 1.94+) via [rustup](https://rustup.rs/)
- **Python 3.11+** and [maturin](https://maturin.rs/) for `atomic-py`
- **Node.js 18+** and the [napi-rs CLI](https://napi.rs/) for `atomic-js`; Node.js 22.23.4 or
  newer for the documentation site

## Build

```bash
# Build all workspace crates (excludes atomic-py and atomic-worker)
cargo build

# Release build
cargo build --release
```

TLS and S3 are always compiled in. The optional cargo features are `kafka`
(`atomic-streaming`, `atomic-structured`, `atomic-compute`), `k8s`
(`atomic-compute`, `atomic-cli`), `avro` (`atomic-sql`, `atomic-py`, `atomic-js`),
and `python` / `js` / `embedded-runtime` (`atomic-compute`; `atomic-worker`
enables both).

## Test

```bash
# Unit and integration tests
cargo test --workspace --exclude atomic-py --exclude atomic-worker -- --test-threads=4

# A single test by name (most integration tests live in the root atomic-engine package)
cargo test -p atomic-engine -- test_reduce_key_sum

# A crate-specific test run
cargo test -p atomic-structured

# Distributed integration tests (spawn real worker processes)
cargo build --release -p atomic-engine
cargo test -p atomic-engine -- --test-threads=1 --ignored

# Python bindings (requires maturin)
cd crates/atomic-py
pip install maturin
maturin develop --release
pytest tests/
```

`atomic-py` is a `cdylib` — build it with maturin, not `cargo build` alone.
`atomic-worker` is excluded from `cargo test --workspace` because it enables
PyO3 auto-initialization, which breaks the link step in non-Python test
binaries.

### Simulation tests and fuzzing

`atomic-simtest` is a dev-only harness: scripted fake workers, a fault-injecting
TCP proxy, a sequential oracle, and `proptest` pipeline generation. A failing
randomized test prints `ATOMIC_SIM_SEED=<n>`; set that variable to replay the
run. See [Troubleshooting](/guides/troubleshooting/#reproduce-a-simulated-failure).

`fuzz/` holds `cargo-fuzz` targets for the transport frame and envelope
decoders. It is not a workspace member and needs a nightly toolchain:

```bash
cd fuzz
cargo fuzz run parse_transport_header
```

### Running the simulation tiers

Each tier has a command, a duration, and a place where CI runs it. All of them need the
`integration` binary for anything that starts real processes
(`cargo build --release -p atomic-engine --bin integration`).

| Tier | Command | Time | CI |
| --- | --- | --- | --- |
| Differential pipelines, local mode | `cargo test --release -p atomic-engine --test test_pipeline_diff test_local` (256 cases; `ATOMIC_SIM_CASES=50000` for the nightly size) | seconds at 256 | `ci.yml` default size, `nightly.yml` 50,000 |
| Differential pipelines, distributed | `ATOMIC_SIM_CASES=1000 cargo test --release -p atomic-engine --test test_pipeline_diff -- --ignored --test-threads=1` | minutes | `nightly.yml` |
| Fault simulation, one seed | `ATOMIC_SIM_SEED=7 cargo test --release -p atomic-engine --test test_fault_cluster --test test_scheduler_faults --test test_shuffle_fetch_faults -- --include-ignored --test-threads=1` | about 20 s per seed | `nightly.yml`, 1,000 seeds in 10 shards |
| Real-process tests | `cargo test --release --workspace --exclude atomic-py --exclude atomic-worker -- --ignored --test-threads=1` | tens of minutes | `ci.yml` (root package), `nightly.yml` (workspace) |
| Fuzzing | `cd fuzz && cargo +nightly fuzz run parse_transport_header -- -max_total_time=600` | 10 minutes per target | `nightly.yml` |
| Loom models | `RUSTFLAGS="--cfg atomic_loom" cargo test --release -p atomic-data -p atomic-scheduler --lib loom_` | seconds | `nightly.yml` |
| Soak, smoke | `cargo run --release -p atomic-simtest --bin soak -- --smoke` | 1 minute | none (an ignored test: `cargo test -p atomic-simtest --test soak_smoke -- --ignored`) |
| Soak, laptop | `cargo run --release -p atomic-simtest --bin soak -- --duration 30m --workers 4` | 30 minutes | none |
| Soak, nightly | `soak --duration 60m --workers 4` | 1 hour | `nightly.yml` |
| Soak, release gate | `soak --duration 340m --workers 4` | 5 hours 40 minutes | `release-gate.yml`, on `v*` tags and by hand |

A failure prints `ATOMIC_SIM_SEED=<n>`; set it to replay. A soak failure also writes a replay
file that `soak --replay <file>` reruns. The soak's failure conditions and outputs are in
the [atomic-simtest README](https://github.com/sandyz1000/atomic/blob/main/crates/atomic-simtest/README.md).

The Kafka feature tests need a broker (`localhost:9092`); `nightly.yml` starts one as a
service container. The Kubernetes tests need a cluster and a worker image, so CI only checks
that they compile.

## Lint

```bash
cargo fmt --all -- --check
cargo clippy --workspace --exclude atomic-py --exclude atomic-worker --all-targets -- -D warnings
scripts/check_no_forbidden_terms.sh
scripts/check_docs_drift.sh
scripts/check_versions.sh
```

`scripts/check_versions.sh` fails when the version in `[workspace.package]` of `Cargo.toml`
differs from the version in a crate, an npm package or lockfile, a Python project (PEP 440
spelling), the Helm chart, a container tag in the docs, `SECURITY.md`, the release notes or
`CHANGELOG.md`. Change the version in all of those together.

The documentation site builds with `cd docs && npm install && npm run build` (Node.js 22.23.4
or newer).

## Dependency audit

```bash
cargo install cargo-deny --locked
cargo deny check licenses bans advisories
```

## Repository structure

```text
crates/
  atomic-data/            shared types, task envelopes, shuffle primitives
  atomic-compute/         execution runtime, RDD DAG, NativeBackend
  atomic-scheduler/       local and distributed schedulers
  atomic-sql/             DataFusion SQL layer
  atomic-streaming/       micro-batch streaming
  atomic-structured/      continuous SQL queries on the micro-batch loop
  atomic-graph/           Graph, Pregel, built-in algorithms
  atomic-py/              Python bindings (PyO3/maturin)
  atomic-js/              Node.js bindings (napi-rs)
  atomic-worker/          standalone worker binary with the Python and JavaScript runtimes
  atomic-cli/             cross-compilation, binary distribution, submit-k8s
  atomic-k8s/             Kubernetes worker allocator and driver Job spec
  atomic-bootstrap/       fetch-and-exec init container for submit-k8s --binary
  atomic-runtime-macros/  #[task], task_fn! and the register_* macros
  atomic-simtest/         dev-only simulation harness
  atomic-utils/           sampling and random-number helpers
examples/                 runnable examples, one package each
integration/              the integration binary used by distributed tests
tests/                    integration test suites of the root atomic-engine package
fuzz/                     cargo-fuzz targets (not a workspace member)
packages/pi-atomic/       MCP server exposing SQL and tasks as tools
deploy/                   Dockerfiles and the Helm chart
docs/                     this documentation site
benchmarks/               comparison benchmarks
```

## Rules

- **Stable Rust only** — no unstable features.
- **Serialization** — use `rkyv` for distributed wire payloads; do not add
  generic closure serialization.
- **One backend** — `NativeBackend` only; no Docker or WASM backends.
- **`#[task]` is the unit of distributed work** — every function dispatched to
  workers must be registered with `#[task]` or `task_fn!`.
- **Binding parity** — when adding a `TypedRdd` method, add the equivalent to
  `atomic-py` and `atomic-js`.
- **Prose** — documentation describes current behavior only, and does not
  mention other engines. `scripts/check_no_forbidden_terms.sh` enforces the
  term list in CI.

The repository's `Claude.md` file holds the complete architecture guide and
guardrails.

## Pull request process

1. Branch from `main`.
2. Write tests for new behavior in the root `tests/` directory or the relevant
   crate's `tests/` directory.
3. Ensure tests, `cargo fmt --all -- --check`, and clippy with `-D warnings`
   pass.
4. Update `CHANGELOG.md` under `[Unreleased]`.
5. Open a pull request against `main` describing what changed and why.

## Commit style

Conventional commits with an optional scope, matching `git log`:

```text
feat: add right_outer_join() to TypedRdd pair API
fix(pi-atomic): report atomic_estimate_size as number|null, not a flag
docs: add SQL guide
chore: bump datafusion to 54
```

Contributions are licensed under Apache-2.0.
