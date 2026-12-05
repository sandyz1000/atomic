//! The map-output tracker's HTTP endpoint: authentication, body cap, bounded wait (S2).
//!
//! The auth token and the wait timeout are process-global, so one test function drives the
//! cases in order.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::time::Duration;

use atomic_data::distributed::WireEncode;
use atomic_data::shuffle::MapOutputTracker;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const TOKEN: &str = "cluster-secret";

fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    addr
}

/// Sends one POST and returns the HTTP status code, or `None` if the server closed the
/// connection without a status line.
async fn post(
    addr: SocketAddr,
    auth: Option<&str>,
    body: &[u8],
    declared_len: usize,
) -> Option<u16> {
    let mut stream = connect_with_retry(addr).await;
    let mut head = format!(
        "POST /shuffle HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/octet-stream\r\nContent-Length: {declared_len}\r\nConnection: close\r\n"
    );
    if let Some(token) = auth {
        head.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.ok()?;
    // The server may answer and close before the whole body is written.
    let _ = stream.write_all(body).await;

    let mut response = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response)).await;
    let text = String::from_utf8_lossy(&response);
    text.split_whitespace().nth(1)?.parse().ok()
}

async fn connect_with_retry(addr: SocketAddr) -> TcpStream {
    for _ in 0..100 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            return stream;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("map output server never started on {addr}");
}

fn id_body(shuffle_id: usize) -> Vec<u8> {
    shuffle_id.encode_wire().expect("encode id")
}

#[tokio::test(flavor = "multi_thread")]
async fn test_map_output_endpoint() {
    let addr = free_addr();
    let tracker = MapOutputTracker::new(true, addr);
    tracker.register_shuffle(1, 1);
    tracker
        .register_map_output(1, 0, "http://10.0.0.1:9000".to_string())
        .expect("register output");
    tracker.register_shuffle(2, 2);

    // SAFETY: no other thread reads the environment concurrently at this point.
    unsafe { std::env::set_var("ATOMIC_MAP_OUTPUT_WAIT_SECS", "1") };
    atomic_data::env::set_auth_token(TOKEN.to_string());

    let ok_body = id_body(1);

    // T5-05: no token and a wrong token are refused.
    assert_eq!(post(addr, None, &ok_body, ok_body.len()).await, Some(401));
    assert_eq!(
        post(addr, Some("wrong"), &ok_body, ok_body.len()).await,
        Some(401)
    );

    // A correct token gets the registered location.
    assert_eq!(
        post(addr, Some(TOKEN), &ok_body, ok_body.len()).await,
        Some(200)
    );

    // T5-06: an oversized body is refused (413), not buffered.
    let big = vec![0_u8; 8 * 1024 * 1024];
    assert_eq!(post(addr, Some(TOKEN), &big, big.len()).await, Some(413));

    // T5-07: a registered shuffle that never gets locations answers within the wait cap.
    let started = std::time::Instant::now();
    let stuck = id_body(2);
    let status = tokio::time::timeout(
        Duration::from_secs(8),
        post(addr, Some(TOKEN), &stuck, stuck.len()),
    )
    .await
    .expect("request must not hang past the wait timeout");
    assert_eq!(status, Some(504));
    assert!(started.elapsed() < Duration::from_secs(6));

    tracker.shutdown_server().await;
}
