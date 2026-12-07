//! Shared helpers for the raw-socket worker tests: a counting allocator and frame builders.
//!
//! Each test binary installs its own `#[global_allocator]` (`static ALLOC: CountingAlloc`)
//! because a global allocator must be declared in the final crate.

#![allow(dead_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use atomic_compute::executor::Executor;

pub struct CountingAlloc;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn record(size: usize) {
    let now = LIVE.fetch_add(size, Ordering::SeqCst) + size;
    PEAK.fetch_max(now, Ordering::SeqCst);
}

// SAFETY: every method delegates to `System` and only adds bookkeeping.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size >= layout.size() {
            record(new_size - layout.size());
        } else {
            LIVE.fetch_sub(layout.size() - new_size, Ordering::SeqCst);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

pub const MAGIC: &[u8; 4] = b"ATOM";
pub const KIND_TASK: u8 = 3;
pub const KIND_CAPS: u8 = 5;
pub const HEADER_LEN: usize = 10;

pub fn header(kind: u8, len: u32) -> Vec<u8> {
    let mut h = MAGIC.to_vec();
    h.push(1);
    h.push(kind);
    h.extend_from_slice(&len.to_be_bytes());
    h
}

pub fn free_port() -> u16 {
    loop {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        // The executor also binds `port + 10` for its signal handler.
        if port < 60_000 && TcpListener::bind((Ipv4Addr::LOCALHOST, port + 10)).is_ok() {
            return port;
        }
    }
}

pub fn start_worker() -> SocketAddrV4 {
    let port = free_port();
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    let exec = Arc::new(Executor::new(port, 8));
    std::thread::spawn(move || {
        let _ = exec.worker();
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(addr).is_ok() {
            return addr;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("worker port {addr} never opened");
}

/// Reads one frame header and its payload; `None` when the peer closes first.
pub fn read_frame(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut head = [0_u8; HEADER_LEN];
    stream.read_exact(&mut head).ok()?;
    let len = u32::from_be_bytes([head[6], head[7], head[8], head[9]]) as usize;
    let mut payload = vec![0_u8; len.min(1 << 20)];
    stream.read_exact(&mut payload).ok()?;
    Some((head[5], payload))
}

pub fn connect(addr: SocketAddrV4) -> TcpStream {
    let stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream
}

/// A well-formed handshake on a fresh connection: the worker must still be serving.
pub fn assert_worker_alive(addr: SocketAddrV4) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(mut stream) = TcpStream::connect(addr) {
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            if stream.write_all(&header(KIND_CAPS, 0)).is_ok()
                && let Some((kind, _)) = read_frame(&mut stream)
            {
                assert_eq!(kind, KIND_CAPS, "handshake must return capabilities");
                return;
            }
        }
        assert!(Instant::now() < deadline, "worker stopped serving");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Peak allocation growth while `scenario` runs, in bytes.
pub fn peak_growth(scenario: impl FnOnce()) -> usize {
    let baseline = LIVE.load(Ordering::SeqCst);
    PEAK.store(baseline, Ordering::SeqCst);
    scenario();
    PEAK.load(Ordering::SeqCst).saturating_sub(baseline)
}

/// Allocation growth below which a hostile frame counts as bounded.
pub const BOUND: usize = 16 * 1024 * 1024;
