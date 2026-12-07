//! Shuffle fetches share keep-alive connections instead of dialing per fetch.
//!
//! A loopback HTTP server counts the connections it accepts while many reduce-side fetches
//! run against it one after another and in parallel.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use atomic_data::shuffle::fetcher::ShuffleFetcher;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// Serves a bucket for every request and returns the address and an accept counter. With
/// `keep_alive` off the server closes each connection after one response.
async fn serve_buckets(keep_alive: bool) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let service = service_fn(|_req| async {
                    Ok::<_, Infallible>(hyper::Response::new(Full::new(Bytes::from_static(b"x"))))
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .keep_alive(keep_alive)
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, accepted)
}

#[tokio::test]
async fn test_fetch_conns_reused() {
    let (addr, accepted) = serve_buckets(true).await;
    let server = format!("http://{addr}");
    for round in 0..30 {
        let slots = vec![Some(server.clone()); 4];
        let buckets = ShuffleFetcher::fetch_buckets_at(round, 0, slots)
            .await
            .expect("fetch");
        assert_eq!(buckets.len(), 4);
    }
    // 30 fetches of 4 buckets each: without pooling every fetch dials once.
    assert!(
        accepted.load(Ordering::SeqCst) <= 2,
        "{} connections for 30 fetches",
        accepted.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn test_closed_conns_skipped() {
    let (addr, accepted) = serve_buckets(false).await;
    let server = format!("http://{addr}");
    for round in 0..6 {
        let buckets = ShuffleFetcher::fetch_buckets_at(100 + round, 0, vec![Some(server.clone())])
            .await
            .expect("fetch from a server that closes after each response");
        assert_eq!(buckets.len(), 1);
    }
    assert_eq!(accepted.load(Ordering::SeqCst), 6);
}
