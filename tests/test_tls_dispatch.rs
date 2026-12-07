//! Mutual TLS on task dispatch, the capability handshake, the signal port and worker
//! registration (T5-08 to T5-11). Real sockets and real certificates generated per test; the
//! workers are in-process `Executor`s, the driver side is a `DistributedScheduler`.
//!
//! Both the scheduler and the executor take their TLS identity explicitly here, and the
//! process-wide identity is never set, so every case controls exactly which side has TLS.
//! The cluster token is process-global and set for all tests.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use std::sync::{Arc, Once};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use atomic_compute::context::Context;
use atomic_compute::error::{ComputeError, ComputeResult};
use atomic_compute::executor::{Executor, Signal, SignalEnvelope};
use atomic_data::distributed::TaskResultEnvelope;
use atomic_data::tls::{TlsContext, TlsError, TlsFiles};
use atomic_scheduler::{DistributedScheduler, LibResult, SchedulerError, start_register_server};
use atomic_simtest::noop_task;

#[path = "support/pki.rs"]
mod pki;

use pki::{Ca, LoopbackPki};

const TOKEN: &str = "cluster-secret";

static TOKEN_ONCE: Once = Once::new();

fn use_token() {
    TOKEN_ONCE.call_once(|| atomic_data::env::set_auth_token(TOKEN.to_string()));
}

fn context(files: &TlsFiles) -> Arc<TlsContext> {
    Arc::new(TlsContext::from_files(files).expect("tls context"))
}

/// A task port whose signal port (`port + 10`) is also free.
fn free_task_port() -> u16 {
    loop {
        let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
        let port = probe.local_addr().expect("addr").port();
        drop(probe);
        if port < u16::MAX - 10 && TcpListener::bind((Ipv4Addr::LOCALHOST, port + 10)).is_ok() {
            return port;
        }
    }
}

struct TestWorker {
    addr: SocketAddrV4,
    handle: JoinHandle<ComputeResult<Signal>>,
}

impl TestWorker {
    fn start(tls: Option<&TlsFiles>) -> Self {
        let port = free_task_port();
        let mut executor = Executor::new(port, 4);
        if let Some(files) = tls {
            executor = executor.with_tls(context(files));
        }
        let executor = Arc::new(executor);
        let handle = std::thread::spawn(move || executor.worker());
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
        for target in [addr, SocketAddrV4::new(Ipv4Addr::LOCALHOST, port + 10)] {
            wait_for_port(target);
        }
        Self { addr, handle }
    }

    fn signal_addr(&self) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.addr.port() + 10)
    }

    fn is_running(&self) -> bool {
        !self.handle.is_finished()
    }
}

fn wait_for_port(addr: SocketAddrV4) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(addr).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("nothing listens on {addr}");
}

fn scheduler(tls: Option<&TlsFiles>) -> DistributedScheduler {
    let scheduler = DistributedScheduler::new(1);
    match tls {
        Some(files) => scheduler.with_tls(context(files)),
        None => scheduler,
    }
}

async fn submit(
    scheduler: &DistributedScheduler,
    addr: SocketAddrV4,
) -> LibResult<TaskResultEnvelope> {
    tokio::time::timeout(
        Duration::from_secs(15),
        scheduler.submit_task_to_worker(&noop_task(0), addr),
    )
    .await
    .expect("dispatch must not hang")
}

/// The worker read the request and answered it (with a result or a refusal).
fn reached_worker(outcome: &LibResult<TaskResultEnvelope>) -> bool {
    match outcome {
        Ok(_) => true,
        Err(SchedulerError::Transport(message)) => message.contains("refused the task"),
        Err(_) => false,
    }
}

fn is_tls_error(
    outcome: &LibResult<TaskResultEnvelope>,
    check: impl Fn(&TlsError) -> bool,
) -> bool {
    matches!(outcome, Err(SchedulerError::Tls(e)) if check(e))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_dispatch_mtls() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));
    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(reached_worker(&outcome), "{outcome:?}");
}

#[test]
fn test_probe_mtls() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));
    let tls = context(&pki.node("driver"));
    let capabilities = Context::probe_worker(worker.addr, Some(&tls)).expect("probe over TLS");
    assert!(capabilities.max_tasks >= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_no_client_cert() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));

    // Trusts the worker's CA but presents no certificate of its own.
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pki.ca.cert_pem.as_bytes()) {
        roots.add(cert.expect("cert")).expect("root");
    }
    let config = rustls::ClientConfig::builder_with_provider(atomic_data::tls::crypto_provider())
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect(worker.addr)
        .await
        .expect("connect");
    let name = rustls::pki_types::ServerName::try_from("127.0.0.1").expect("name");
    let reply = async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = connector.connect(name, tcp).await?;
        let frame = atomic_data::distributed::try_encode_transport_frame(
            atomic_data::distributed::TransportFrameKind::WorkerCapabilities,
            &[],
        )
        .unwrap();
        stream.write_all(&frame).await?;
        stream.flush().await?;
        let mut buf = [0_u8; 10];
        stream.read_exact(&mut buf).await?;
        Ok::<_, std::io::Error>(())
    }
    .await;
    assert!(
        reply.is_err(),
        "worker answered a client with no certificate"
    );

    // The worker is unharmed and still serves a proper client.
    let tls = context(&pki.node("driver"));
    assert!(Context::probe_worker(worker.addr, Some(&tls)).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_foreign_client() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));

    // Trusts this cluster's CA for servers, but its own certificate comes from another CA.
    let other = Ca::new("other-ca");
    let driver = scheduler(Some(&pki.node_from(&other, "driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(!reached_worker(&outcome), "{outcome:?}");
    assert!(outcome.is_err());

    let tls = context(&pki.node_from(&other, "probe"));
    assert!(Context::probe_worker(worker.addr, Some(&tls)).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_wrong_server() {
    use_token();
    let pki = LoopbackPki::new();
    // Signed by the cluster CA, but issued for another address than the one dialled.
    let worker = TestWorker::start(Some(&pki.node_for("worker", [10, 9, 9, 9])));
    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(
        is_tls_error(&outcome, |e| matches!(e, TlsError::PeerCertificate { .. })),
        "{outcome:?}"
    );

    let tls = context(&pki.node("probe"));
    let probe = Context::probe_worker(worker.addr, Some(&tls));
    assert!(
        matches!(
            probe,
            Err(ComputeError::Tls(TlsError::PeerCertificate { .. }))
        ),
        "{probe:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_untrusted_server() {
    use_token();
    let pki = LoopbackPki::new();
    let other = LoopbackPki::new();
    let worker = TestWorker::start(Some(&other.node("worker")));
    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(
        is_tls_error(&outcome, |e| matches!(e, TlsError::PeerCertificate { .. })),
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_expired_server() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.expired_node("worker")));
    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(
        is_tls_error(&outcome, |e| matches!(e, TlsError::PeerCertificate { .. })),
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_expired_client() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));
    let driver = scheduler(Some(&pki.expired_node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(!reached_worker(&outcome), "{outcome:?}");
    assert!(outcome.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_only_tls() {
    use_token();
    let pki = LoopbackPki::new();

    // A recording listener stands in for a worker with no TLS: it keeps every byte it gets.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let addr = match listener.local_addr().expect("addr") {
        std::net::SocketAddr::V4(addr) => addr,
        other => panic!("unexpected address {other}"),
    };
    let received = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("timeout");
        let mut seen = Vec::new();
        let mut buf = [0_u8; 4096];
        while let Ok(n) = stream.read(&mut buf) {
            if n == 0 {
                break;
            }
            seen.extend_from_slice(&buf[..n]);
        }
        seen
    });

    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, addr).await;
    assert!(
        matches!(outcome, Err(SchedulerError::Tls(_))),
        "a TLS driver must report a typed TLS error: {outcome:?}"
    );
    let seen = received.join().expect("recorder");
    assert!(
        !seen.windows(4).any(|w| w == b"ATOM"),
        "a transport frame reached a plaintext peer"
    );
    assert!(
        !seen.windows(TOKEN.len()).any(|w| w == TOKEN.as_bytes()),
        "the cluster token reached a plaintext peer"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_driver_vs_plain() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(None);
    let driver = scheduler(Some(&pki.node("driver")));
    let outcome = submit(&driver, worker.addr).await;
    assert!(
        matches!(outcome, Err(SchedulerError::Tls(_))),
        "{outcome:?}"
    );

    let tls = context(&pki.node("probe"));
    let probe = Context::probe_worker(worker.addr, Some(&tls));
    assert!(matches!(probe, Err(ComputeError::Tls(_))), "{probe:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_worker_only_tls() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));

    let driver = scheduler(None);
    let outcome = submit(&driver, worker.addr).await;
    assert!(
        is_tls_error(&outcome, |e| matches!(e, TlsError::PeerRequiresTls { .. })),
        "{outcome:?}"
    );

    let probe = Context::probe_worker(worker.addr, None);
    assert!(
        matches!(
            probe,
            Err(ComputeError::Tls(TlsError::PeerRequiresTls { .. }))
        ),
        "{probe:?}"
    );
}

/// Sends `envelope` as a length-prefixed JSON signal, over TLS when `tls` is given.
fn send_signal(
    addr: SocketAddrV4,
    tls: Option<&TlsContext>,
    envelope: &SignalEnvelope,
) -> std::io::Result<()> {
    let json = serde_json::to_vec(envelope).expect("encode signal");
    let mut frame = (json.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&json);
    match tls {
        Some(tls) => {
            let mut stream = tls
                .connect_blocking("127.0.0.1", addr.into(), Duration::from_secs(5))
                .map_err(std::io::Error::other)?;
            stream.write_all(&frame)?;
            stream.flush()
        }
        None => {
            let mut stream = TcpStream::connect(addr)?;
            stream.write_all(&frame)
        }
    }
}

fn graceful(token: Option<&str>) -> SignalEnvelope {
    SignalEnvelope {
        token: token.map(str::to_string),
        signal: Signal::ShutDownGracefully,
    }
}

fn wait_stopped(worker: &TestWorker) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if !worker.is_running() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

#[test]
fn test_signal_tls_token() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(Some(&pki.node("worker")));
    let tls = context(&pki.node("operator"));
    let settle = || std::thread::sleep(Duration::from_millis(500));

    // Plaintext to a TLS signal port: no shutdown, even with the right token.
    let _ = send_signal(worker.signal_addr(), None, &graceful(Some(TOKEN)));
    settle();
    assert!(
        worker.is_running(),
        "a plaintext signal stopped a TLS worker"
    );

    // A client certificate from another CA: no shutdown.
    let other = Ca::new("other-ca");
    let foreign = context(&pki.node_from(&other, "foreign"));
    let _ = send_signal(worker.signal_addr(), Some(&foreign), &graceful(Some(TOKEN)));
    settle();
    assert!(
        worker.is_running(),
        "a foreign certificate stopped the worker"
    );

    // Valid TLS identity but a wrong token, then none: no shutdown.
    let _ = send_signal(worker.signal_addr(), Some(&tls), &graceful(Some("wrong")));
    let _ = send_signal(worker.signal_addr(), Some(&tls), &graceful(None));
    settle();
    assert!(
        worker.is_running(),
        "a signal without the token stopped the worker"
    );

    // Valid TLS identity and token: the worker stops.
    send_signal(worker.signal_addr(), Some(&tls), &graceful(Some(TOKEN))).expect("signal");
    assert!(
        wait_stopped(&worker),
        "an authorised signal did not stop the worker"
    );
}

#[test]
fn test_signal_plain_refused() {
    use_token();
    let pki = LoopbackPki::new();
    let worker = TestWorker::start(None);
    let tls = context(&pki.node("operator"));

    // A TLS client against a plaintext signal port never delivers the signal.
    let sent = send_signal(worker.signal_addr(), Some(&tls), &graceful(Some(TOKEN)));
    assert!(
        sent.is_err(),
        "TLS handshake with a plaintext port succeeded"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert!(worker.is_running());

    send_signal(worker.signal_addr(), None, &graceful(Some(TOKEN))).expect("plain signal");
    assert!(wait_stopped(&worker));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_mtls() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use_token();
    let pki = LoopbackPki::new();
    let driver_tls = context(&pki.node("driver"));
    let scheduler = Arc::new(DistributedScheduler::new(1).with_tls(Arc::clone(&driver_tls)));
    let port = free_task_port();
    start_register_server(port, scheduler);
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    wait_for_port(addr);

    let client = context(&pki.node("worker"));
    let post = |token: Option<&'static str>| {
        let client = client.clone();
        async move {
            let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
            let mut stream = client.connect("127.0.0.1", tcp).await.expect("TLS");
            let auth = token
                .map(|t| format!("Authorization: Bearer {t}\r\n"))
                .unwrap_or_default();
            let request = format!(
                "POST /register HTTP/1.0\r\nHost: 127.0.0.1\r\n{auth}Content-Length: 2\r\n\r\n{{}}"
            );
            stream.write_all(request.as_bytes()).await.expect("write");
            let mut response = String::new();
            let _ = stream.read_to_string(&mut response).await;
            response
        }
    };
    // No token: refused. Token but unusable body: past the auth check, so 400 not 401.
    assert!(post(None).await.starts_with("HTTP/1.0 401"), "no token");
    assert!(post(Some(TOKEN)).await.starts_with("HTTP/1.0 400"), "token");

    // A plaintext client never gets a response from the TLS listener.
    let mut plain = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let _ = plain
        .write_all(b"POST /register HTTP/1.0\r\nContent-Length: 2\r\n\r\n{}")
        .await;
    let mut reply = String::new();
    let _ = plain.read_to_string(&mut reply).await;
    assert!(
        !reply.starts_with("HTTP/"),
        "plaintext got an HTTP answer: {reply}"
    );
}

/// The documented recipe for a test cluster's certificates produces files the engine accepts.
#[test]
fn test_script_certs() {
    use_token();
    if std::process::Command::new("openssl")
        .arg("version")
        .output()
        .is_err()
    {
        eprintln!("openssl is not installed; skipping");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/gen_test_certs.sh");
    let status = std::process::Command::new("sh")
        .arg(script)
        .arg(dir.path())
        .args(["worker=IP:127.0.0.1", "driver=IP:127.0.0.1"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("run gen_test_certs.sh");
    assert!(status.success());

    let node = |name: &str| TlsFiles {
        ca_cert: dir.path().join(name).join("ca.crt"),
        cert: dir.path().join(name).join("tls.crt"),
        key: dir.path().join(name).join("tls.key"),
        server_name: None,
    };
    let worker = TestWorker::start(Some(&node("worker")));
    let driver = context(&node("driver"));
    assert!(Context::probe_worker(worker.addr, Some(&driver)).is_ok());
}
