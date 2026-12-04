---
title: Contributing
description: Set up a development environment and submit changes to Atomic.
---

This page is the single source for contributor guidance. The repository's
`CONTRIBUTING.md` links here.

## Prerequisites

- **Rust** (stable, 1.94+) via [rustup](https://rustup.rs/)
- **Python 3.11+** and [maturin](https://maturin.rs/) for `atomic-py`
- **Node.js 18+** and the [napi-rs CLI](https://napi.rs/) for `atomic-js`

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

## Lint

```bash
cargo fmt --all -- --check
cargo clippy --workspace --exclude atomic-py --exclude atomic-worker --all-targets -- -D warnings
scripts/check_no_forbidden_terms.sh
```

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
  atomic-worker/          standalone worker binary with embedded Python and V8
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
