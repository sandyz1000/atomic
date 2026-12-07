//! Worker frame handling under hostile input (T5-01 to T5-04, S1, S7).
//!
//! Each case talks to a real `Executor` over a raw socket. The test binary installs a
//! counting allocator so "bounded allocation" is measured, not assumed. No auth token is
//! set in this binary; the token-required cases live in `test_frame_auth_cap.rs` because the
//! token is process-global.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write;
use std::time::Duration;

use common::*;

mod common;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

#[test]
fn test_worker_frame_abuse() {
    let addr = start_worker();

    // T5-01: a header that declares ~4 GiB must not turn into a ~4 GiB buffer.
    let growth = peak_growth(|| {
        let mut stream = connect(addr);
        stream
            .write_all(&header(KIND_TASK, u32::MAX))
            .expect("write header");
        // Hold the connection open past the point the worker would have allocated.
        std::thread::sleep(Duration::from_millis(500));
        let _ = read_frame(&mut stream);
    });
    assert!(
        growth < BOUND,
        "oversized frame header caused {growth} bytes of allocation"
    );
    assert_worker_alive(addr);

    // A declared 48 MiB (under the cap) with no body must not be pre-allocated either.
    let growth = peak_growth(|| {
        let mut stream = connect(addr);
        stream
            .write_all(&header(KIND_TASK, 48 * 1024 * 1024))
            .expect("write header");
        std::thread::sleep(Duration::from_millis(500));
        drop(stream);
        std::thread::sleep(Duration::from_millis(200));
    });
    assert!(
        growth < BOUND,
        "declared-but-unsent payload caused {growth} bytes of allocation"
    );
    assert_worker_alive(addr);

    // T5-03: a zero-length task frame cannot decode; the worker must survive it.
    let mut stream = connect(addr);
    stream
        .write_all(&header(KIND_TASK, 0))
        .expect("write empty task");
    let reply = read_frame(&mut stream);
    if let Some((kind, _)) = reply {
        assert_ne!(kind, 4, "an empty task must not produce a result frame");
    }
    assert_worker_alive(addr);

    // T5-04: a frame cut off mid-payload.
    let mut stream = connect(addr);
    stream.write_all(&header(KIND_TASK, 100)).expect("header");
    stream.write_all(&[7_u8; 10]).expect("partial payload");
    drop(stream);
    assert_worker_alive(addr);

    // S7: garbage that is not a frame at all closes that connection only.
    let mut stream = connect(addr);
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        .expect("write garbage");
    if let Some((kind, _)) = read_frame(&mut stream) {
        assert_eq!(kind, 7, "a malformed frame is answered with an Error frame");
    }
    assert_worker_alive(addr);

    // A valid header with a corrupted payload (garbage rkyv bytes).
    let mut stream = connect(addr);
    let junk = vec![0xAB_u8; 64];
    stream
        .write_all(&header(KIND_TASK, junk.len() as u32))
        .expect("header");
    stream.write_all(&junk).expect("junk payload");
    if let Some((kind, _)) = read_frame(&mut stream) {
        assert_eq!(
            kind, 7,
            "an undecodable task is answered with an Error frame"
        );
    }
    assert_worker_alive(addr);
}
