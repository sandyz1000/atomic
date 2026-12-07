# Contributing to Atomic

The contributor guide lives in one place, the documentation site source:
[`docs/src/content/docs/contributing.md`](docs/src/content/docs/contributing.md). It covers
the development setup, build and test commands, lint and dependency checks, the repository
layout, the project rules, the pull request process, and the commit style.

Quick reference:

```bash
cargo test --workspace --exclude atomic-py --exclude atomic-worker -- --test-threads=4
cargo fmt --all -- --check
cargo clippy --workspace --exclude atomic-py --exclude atomic-worker --all-targets -- -D warnings
scripts/check_no_forbidden_terms.sh
scripts/check_versions.sh
```

Architecture guidance and guardrails for contributors are in [`Claude.md`](Claude.md).
Report security issues as described in [`SECURITY.md`](SECURITY.md), not through public issues.

By contributing you agree that your contributions are licensed under the Apache-2.0 license.
