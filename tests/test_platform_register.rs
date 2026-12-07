//! The `POST /register` path applies the same platform rule as the TCP handshake.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_data::distributed::{PlatformInfo, WorkerCapabilities};
use atomic_scheduler::{DistributedScheduler, RegisterRequest, start_register_server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

async fn post(port: u16, body: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
        match tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await {
            Ok(stream) => break stream,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(e) => panic!("register server did not start: {e}"),
        }
    };
    let request = format!(
        "POST /register HTTP/1.0\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response).await;
    response
}

fn registration(endpoint: SocketAddrV4, platform: Option<PlatformInfo>) -> String {
    let capabilities = WorkerCapabilities::new("w".into(), 2, vec![]).with_platform(platform);
    serde_json::to_string(&RegisterRequest {
        endpoint: endpoint.to_string(),
        capabilities,
    })
    .expect("json")
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_platform() {
    let scheduler = Arc::new(DistributedScheduler::new(1));
    let port = free_port();
    start_register_server(port, Arc::clone(&scheduler));
    let endpoint = |last: u8| SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, last), 10001);

    let mut other_target = PlatformInfo::current();
    other_target.target_arch = "x86_64".into();
    other_target.target_os = "linux".into();
    let response = post(port, &registration(endpoint(1), Some(other_target))).await;
    assert!(response.starts_with("HTTP/1.0 200"), "{response}");
    assert!(scheduler.is_worker_registered(&endpoint(1)));

    let mut big_endian = PlatformInfo::current();
    big_endian.endian = "big".into();
    let response = post(port, &registration(endpoint(2), Some(big_endian))).await;
    assert!(response.starts_with("HTTP/1.0 409"), "{response}");
    assert!(
        response.contains("endian"),
        "reason names the field: {response}"
    );
    assert!(!scheduler.is_worker_registered(&endpoint(2)));

    let mut other_version = PlatformInfo::current();
    other_version.datafusion_version = "0.0.1".into();
    let response = post(port, &registration(endpoint(3), Some(other_version))).await;
    assert!(response.starts_with("HTTP/1.0 409"), "{response}");
    assert!(response.contains("datafusion_version"), "{response}");

    let response = post(port, &registration(endpoint(4), None)).await;
    assert!(response.starts_with("HTTP/1.0 409"), "{response}");
    assert!(!scheduler.is_worker_registered(&endpoint(4)));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_unversioned() {
    let scheduler = Arc::new(DistributedScheduler::new(1).with_allow_unversioned_workers(true));
    let port = free_port();
    start_register_server(port, Arc::clone(&scheduler));
    let endpoint = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 10001);

    let response = post(port, &registration(endpoint, None)).await;
    assert!(response.starts_with("HTTP/1.0 200"), "{response}");
    assert!(scheduler.is_worker_registered(&endpoint));
}
