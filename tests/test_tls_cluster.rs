//! A whole cluster over mutual TLS: real driver and worker processes, certificates generated
//! per node, configured only through the `ATOMIC_TLS_*` environment (T5-08 to T5-11).
//!
//! Covers every connection of a shuffle job at once: the capability handshake, task dispatch,
//! worker-to-worker shuffle fetch, the driver's shuffle server and the token on all of them.
//! The cases that need exact control over one side (wrong CA, expired certificates, signal
//! port) are in `test_tls_dispatch.rs` and `atomic-data/tests/tls_peers.rs`.
//!
//! Like `test_distributed.rs`, these spawn the pre-built `integration` binary and are
//! `#[ignore]`d by default.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::TcpStream;

use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use atomic_data::tls::TlsFiles;

#[path = "support/pki.rs"]
mod pki;

const TOKEN: &str = "cluster-secret";

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("failed to bind to free port")
        .local_addr()
        .expect("failed to get local addr")
        .port()
}

fn integration_bin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

/// The process environment that turns `files` on for a node.
fn tls_env(command: &mut Command, files: &TlsFiles) {
    command
        .env("ATOMIC_TLS_CA_CERT", &files.ca_cert)
        .env("ATOMIC_TLS_CERT", &files.cert)
        .env("ATOMIC_TLS_KEY", &files.key);
}

fn spawn_worker(port: u16, tls: Option<&TlsFiles>) -> Child {
    let mut command = Command::new(integration_bin());
    command
        .args(["--worker", "--port", &port.to_string()])
        .env("RUST_LOG", "warn")
        .env("ATOMIC_AUTH_TOKEN", TOKEN)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(files) = tls {
        tls_env(&mut command, files);
    }
    command
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn worker on port {port}: {e}"))
}

fn wait_for_port(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "worker did not come up on port {port}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run_driver(scenario: &str, ports: &[u16], tls: Option<&TlsFiles>) -> Output {
    let workers = ports
        .iter()
        .map(|p| format!("127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut command = Command::new(integration_bin());
    command
        .args([scenario, "--driver", "--workers", &workers])
        .env("RUST_LOG", "warn")
        .env("ATOMIC_AUTH_TOKEN", TOKEN);
    if let Some(files) = tls {
        tls_env(&mut command, files);
    }
    command.output().expect("failed to run the driver")
}

struct Cluster {
    workers: Vec<Child>,
    ports: Vec<u16>,
}

impl Cluster {
    fn start(pki: &pki::LoopbackPki, count: usize, tls: bool) -> Self {
        let mut workers = Vec::new();
        let mut ports = Vec::new();
        for i in 0..count {
            let port = free_port();
            let files = tls.then(|| pki.node(&format!("worker{i}")));
            workers.push(spawn_worker(port, files.as_ref()));
            ports.push(port);
        }
        for &port in &ports {
            wait_for_port(port);
        }
        Self { workers, ports }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for worker in &mut self.workers {
            worker.kill().ok();
            worker.wait().ok();
        }
    }
}

fn stdout_json(output: &Output) -> serde_json::Value {
    assert!(
        output.status.success(),
        "driver failed (exit {:?}):\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "driver output is not valid JSON: {e}\nstdout: {}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_tls_shuffle() {
    let pki = pki::LoopbackPki::new();
    let cluster = Cluster::start(&pki, 2, true);
    let driver = pki.node("driver");

    let out = stdout_json(&run_driver(
        "shuffle_wordcount",
        &cluster.ports,
        Some(&driver),
    ));
    assert_eq!(out["hello"], serde_json::json!(2));
    assert_eq!(out["world"], serde_json::json!(2));
    assert_eq!(out["rust"], serde_json::json!(2));
    assert_eq!(out["of"], serde_json::json!(1));
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_tls_action() {
    let pki = pki::LoopbackPki::new();
    let cluster = Cluster::start(&pki, 2, true);
    let driver = pki.node("driver");

    let out = stdout_json(&run_driver("map_fold", &cluster.ports, Some(&driver)));
    assert_eq!(out["doubled"], serde_json::json!([2, 4, 6, 8]));
    assert_eq!(out["sum"], serde_json::json!(10));
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_tls_plain_driver() {
    let pki = pki::LoopbackPki::new();
    let cluster = Cluster::start(&pki, 1, true);

    let output = run_driver("map_fold", &cluster.ports, None);
    assert!(
        !output.status.success(),
        "a plaintext driver reached a TLS worker"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("requires TLS"),
        "the failure must name TLS, got: {stderr}"
    );
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_tls_plain_worker() {
    let pki = pki::LoopbackPki::new();
    let cluster = Cluster::start(&pki, 1, false);
    let driver = pki.node("driver");

    let output = run_driver("map_fold", &cluster.ports, Some(&driver));
    assert!(
        !output.status.success(),
        "a TLS driver reached a plaintext worker"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("does not speak TLS") || stderr.contains("TLS"),
        "the failure must name TLS, got: {stderr}"
    );
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn distributed_tls_foreign_driver() {
    let pki = pki::LoopbackPki::new();
    let cluster = Cluster::start(&pki, 1, true);

    // The driver's certificate comes from a CA the cluster does not trust.
    let other = pki::LoopbackPki::new();
    let driver = other.node("driver");
    let output = run_driver("map_fold", &cluster.ports, Some(&driver));
    assert!(!output.status.success(), "a foreign driver ran a job");
}
