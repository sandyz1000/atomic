//! With a cluster token configured, an unauthenticated peer gets no sizeable allocation
//! (S1, I6). The token is process-global, so this lives apart from `test_frame_limits.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write;
use std::time::Duration;

use common::*;

mod common;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

const TOKEN: &str = "cluster-secret";
const KIND_AUTH: u8 = 6;

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = header(kind, payload.len() as u32);
    bytes.extend_from_slice(payload);
    bytes
}

fn assert_authenticated_handshake(addr: std::net::SocketAddrV4) {
    let mut stream = connect(addr);
    stream
        .write_all(&frame(KIND_AUTH, TOKEN.as_bytes()))
        .expect("auth");
    stream.write_all(&header(KIND_CAPS, 0)).expect("caps");
    let (kind, _) = read_frame(&mut stream).expect("capabilities reply");
    assert_eq!(kind, KIND_CAPS);
}

#[test]
fn test_unauthenticated_alloc_bounded() {
    atomic_data::env::set_auth_token(TOKEN.to_string());
    let addr = start_worker();

    // First frame is a task, not Auth, declaring 48 MiB: refused before any body is read.
    let growth = peak_growth(|| {
        let mut stream = connect(addr);
        stream
            .write_all(&header(KIND_TASK, 48 * 1024 * 1024))
            .expect("header");
        std::thread::sleep(Duration::from_millis(500));
        assert!(
            read_frame(&mut stream).is_none(),
            "no reply to an unauthenticated peer"
        );
    });
    assert!(
        growth < BOUND,
        "non-auth first frame allocated {growth} bytes"
    );

    // An Auth frame declaring ~4 GiB: the Auth cap is a few KiB.
    let growth = peak_growth(|| {
        let mut stream = connect(addr);
        stream
            .write_all(&header(KIND_AUTH, u32::MAX))
            .expect("header");
        std::thread::sleep(Duration::from_millis(500));
        assert!(read_frame(&mut stream).is_none());
    });
    assert!(
        growth < BOUND,
        "oversized Auth frame allocated {growth} bytes"
    );

    // An Auth frame above the Auth cap but far below the general cap.
    let growth = peak_growth(|| {
        let mut stream = connect(addr);
        stream
            .write_all(&header(KIND_AUTH, 32 * 1024 * 1024))
            .expect("header");
        std::thread::sleep(Duration::from_millis(500));
        assert!(read_frame(&mut stream).is_none());
    });
    assert!(growth < BOUND, "32 MiB Auth frame allocated {growth} bytes");

    // After a valid Auth, an over-cap second frame is refused and the worker lives on.
    let mut stream = connect(addr);
    stream
        .write_all(&frame(KIND_AUTH, TOKEN.as_bytes()))
        .expect("auth");
    stream
        .write_all(&header(KIND_TASK, u32::MAX))
        .expect("oversized");
    let _ = read_frame(&mut stream);
    assert_authenticated_handshake(addr);
}
