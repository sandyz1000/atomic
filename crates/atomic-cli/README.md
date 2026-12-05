# atomic-cli

Command-line tool for building and distributing Atomic worker binaries to remote hosts.

## Overview

`atomic-cli` cross-compiles your project for Linux targets using `cargo-zigbuild` (no Docker required), ships the binary to remote workers over secure SSH/SFTP, and writes a cluster config that the driver can read to discover workers.

It does **not** start or stop worker processes — worker lifecycle is managed separately.

## Prerequisites

- **Rust toolchain** installed
- **Zig** installed for cross-compilation: https://ziglang.org/download/
- **`cargo-zigbuild`** — install it yourself (`cargo install --locked cargo-zigbuild`); `build` prints the instruction and stops if it is missing
- Remote workers accessible via SSH with public-key authentication
- Worker hosts already in `~/.ssh/known_hosts` (unknown hosts are rejected)

```sh
# Add a worker to known_hosts before shipping:
ssh-keyscan -H <worker-host> >> ~/.ssh/known_hosts
```

## Installation

```sh
cargo install --path crates/atomic-cli
```

Or run directly from the workspace:

```sh
cargo run -p atomic-cli -- <command>
```

## Commands

### `build` — Cross-compile for a Linux target

```sh
atomic build [--target <triple>] [--release] [-- <extra cargo args>]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--target` | `x86_64-unknown-linux-musl` | Target triple passed to `cargo zigbuild` |
| `--release` | `true` | Build in release mode |

**Example:**

```sh
atomic build
# → target/x86_64-unknown-linux-musl/release/<binary>

atomic build --target aarch64-unknown-linux-musl
```

**Building on one architecture for another.** The target does not have to match the machine
that runs the driver. An arm64 Mac can run the driver natively and ship an
`x86_64-unknown-linux-musl` build to Linux workers (or the reverse). The worker handshake
accepts a different CPU architecture or operating system and refuses a different endianness,
pointer width, wire schema, `atomic` version, DataFusion version or Arrow version, naming the
field. Build the driver and the workers from the same commit and `Cargo.lock`. Supported
targets are 64-bit little-endian (`aarch64`, `x86_64`; Linux, macOS). See the
[deployment guide](../../docs/src/content/docs/guides/deployment.md).

---

### `ship` — Upload a binary to remote workers

Connects to each worker over SSH, uploads the binary via SFTP to a temporary path, verifies the SHA-256 checksum on the remote, then atomically renames it to the final destination.

```sh
atomic ship --workers <host1,host2,...> --binary <path> [options]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--workers` | *(required)* | Comma-separated worker hostnames or IPs |
| `--binary` | *(required)* | Local path to the compiled binary |
| `--remote-path` | `/opt/atomic/worker` | Absolute path on each worker |
| `--user` | `ubuntu` | SSH username |
| `--key` | auto-detect | SSH private key (`~/.ssh/id_ed25519`, `id_ecdsa`, `id_rsa` tried in order) |
| `--port` | `10000` | Worker port recorded in the cluster config |
| `--ssh-port` | `ssh_port` in `cluster.toml`, else `22` | SSH port on the workers |
| `--sha256` | *(none)* | Refuse to ship unless the binary has this SHA-256 (hex) |

After shipping, worker addresses and the SHA-256 of the shipped binary are written to `.atomic/cluster.toml` so the driver can discover them automatically.

**Example:**

```sh
atomic ship \
  --workers 10.0.0.1,10.0.0.2,10.0.0.3 \
  --binary target/x86_64-unknown-linux-musl/release/my_app \
  --user ec2-user \
  --key ~/.ssh/my_cluster_key \
  --remote-path /home/ec2-user/atomic-worker
```

**Security guarantees:**

- Host keys are verified against `~/.ssh/known_hosts` — unknown hosts are rejected (no `StrictHostKeyChecking=no`).
- Host key mismatch triggers a hard error with instructions to investigate before proceeding.
- The binary is written to `<remote-path>.tmp` and only moved to the final path after SHA-256 is verified on the remote, so the final destination always contains a complete, untampered binary.
- The SSH private key never appears in a shell command or process argument list.

---

### `submit` — Build then ship in one step

```sh
atomic submit --workers <host1,host2,...> [options] [-- <driver args>]
```

Runs `build --release`, locates the output binary, calls `ship`, then runs the driver binary locally with `--driver --workers <addrs>`.

| Flag | Default | Description |
|------|---------|-------------|
| `--workers` | *(optional)* | If omitted, reads `.atomic/cluster.toml` |
| `--target` | `x86_64-unknown-linux-musl` | Cross-compilation target |
| `--remote-path` | `/opt/atomic/worker` | Destination path on workers |
| `--user` | `ubuntu` | SSH username |
| `--key` | auto-detect | SSH private key |
| `--port` | `10000` | Worker port |
| `--ssh-port` | `ssh_port` in `cluster.toml`, else `22` | SSH port on the workers |
| `--bin` | *(none)* | Binary to ship and run: a file name in the cargo output directory, or a path. Required when that directory holds more than one executable |

Without `--workers`, `submit` reuses the workers in `cluster.toml` and refuses to continue if the freshly built binary's SHA-256 differs from the one recorded when it was shipped; run `atomic ship` again after a rebuild.

**Example:**

```sh
atomic submit \
  --workers 10.0.0.1,10.0.0.2 \
  -- --my-app-flag value
```

---

### `stop` — Send a shutdown signal to workers

Sends a graceful-shutdown signal to each worker's signal port (task port + 10) and waits for the port to close. Each host reports `stopped` or `FAILED`; the command exits non-zero if any host failed.

```sh
atomic stop [--workers <host:port,...>] [--wait-secs <n>]
```

If `--workers` is omitted, addresses are read from `.atomic/cluster.toml`. The addresses are the workers' task ports, as recorded by `ship`.

When the cluster uses an auth token, pass it as `ATOMIC_AUTH_TOKEN` in the environment (or `--auth-token`, which shows up in `ps`); a worker silently drops a signal with a missing or wrong token, which `stop` reports as "still listens".

`.atomic/cluster.toml` is updated only when every host stopped, so a partial failure can be retried with the same command.

**Example:**

```sh
atomic stop
# reads from .atomic/cluster.toml

ATOMIC_AUTH_TOKEN=... atomic stop --workers 10.0.0.1:10000,10.0.0.2:10000
```

---

## Cluster Config

`.atomic/cluster.toml` is written by `ship` and `submit`. The driver reads it to discover workers. `ssh_port` is optional and is the default SSH port for `ship`.

```toml
ssh_port = 22
binary_sha256 = "<sha-256 of the last shipped binary>"

[[workers]]
address = "10.0.0.1:10000"

[[workers]]
address = "10.0.0.2:10000"
```

## Typical Workflow

```sh
# 1. Add workers to known_hosts
ssh-keyscan -H 10.0.0.1 10.0.0.2 >> ~/.ssh/known_hosts

# 2. Cross-compile
atomic build

# 3. Ship to workers
atomic ship \
  --workers 10.0.0.1,10.0.0.2 \
  --binary target/x86_64-unknown-linux-musl/release/my_app

# 4. Start workers on each host (out of band — systemd, SSH, etc.)

# 5. Run the driver locally
./target/release/my_app --driver --workers 10.0.0.1:10000,10.0.0.2:10000

# 6. Stop workers when done
atomic stop
```

Or use `submit` to collapse steps 2–3 and 5 into one command:

```sh
atomic submit --workers 10.0.0.1,10.0.0.2
```
