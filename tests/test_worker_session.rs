//! A worker serves any number of requests on one connection, and an idle connection holds no
//! execution slot.
//!
//! Each case talks to a real `Executor` over a raw socket. The driver keeps its connections
//! to a worker open between tasks, so the worker must answer a second request on a socket it
//! already answered on, and many idle connections must not starve a new one.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write;

use common::*;

mod common;

#[test]
fn test_session_reuse() {
    let addr = start_worker();
    let mut stream = connect(addr);
    for round in 0..5 {
        stream
            .write_all(&header(KIND_CAPS, 0))
            .unwrap_or_else(|e| panic!("request {round}: {e}"));
        let (kind, _) = read_frame(&mut stream)
            .unwrap_or_else(|| panic!("request {round} got no reply on the shared connection"));
        assert_eq!(kind, KIND_CAPS);
    }
}

#[test]
fn test_idle_conns_free() {
    // The worker runs at most 8 tasks at once. Twice that many connections that have each
    // finished a request and sit idle must not keep a new connection from being served.
    let addr = start_worker();
    let mut idle = Vec::new();
    for _ in 0..16 {
        let mut stream = connect(addr);
        stream.write_all(&header(KIND_CAPS, 0)).expect("request");
        assert!(read_frame(&mut stream).is_some(), "idle conn not served");
        idle.push(stream);
    }
    assert_worker_alive(addr);
    drop(idle);
}

#[test]
fn test_error_ends_session() {
    let addr = start_worker();
    let mut stream = connect(addr);
    // An empty task frame cannot decode: the worker answers with an Error frame and closes.
    stream.write_all(&header(KIND_TASK, 0)).expect("request");
    let (kind, _) = read_frame(&mut stream).expect("error frame");
    assert_eq!(kind, 7);
    assert!(read_frame(&mut stream).is_none(), "connection must close");
    assert_worker_alive(addr);
}
