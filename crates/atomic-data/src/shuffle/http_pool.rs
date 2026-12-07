//! Idle HTTP/1.1 keep-alive connections to shuffle servers and the map-output tracker.
//!
//! A reduce task fetches one bucket from every map output, and a job runs many reduce tasks,
//! so dialing per fetch leaves a socket in `TIME_WAIT` for each of them and a busy process
//! runs out of ephemeral ports. A connection whose last response was read completely goes
//! back here, keyed by the server's base URI, and the next fetch to that server takes it.

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use hyper::client::conn::http1::SendRequest;

use super::Body;

/// A connection idle this long is closed instead of reused.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle connections kept per server.
const MAX_IDLE_PER_SERVER: usize = 64;

struct Idle {
    sender: SendRequest<Body>,
    since: Instant,
}

static IDLE: LazyLock<DashMap<String, Vec<Idle>>> = LazyLock::new(DashMap::new);

/// The most recently used open connection to `server` (a base URI such as
/// `http://10.0.0.2:5000`), if one is idle.
pub(crate) fn take(server: &str) -> Option<SendRequest<Body>> {
    let mut entry = IDLE.get_mut(server)?;
    while let Some(idle) = entry.pop() {
        if idle.since.elapsed() < IDLE_TIMEOUT && !idle.sender.is_closed() {
            return Some(idle.sender);
        }
    }
    None
}

/// Keep `sender` for the next request to `server`. A connection the peer has closed, or one
/// beyond the per-server limit, is dropped instead.
pub(crate) fn put(server: &str, sender: SendRequest<Body>) {
    if sender.is_closed() {
        return;
    }
    let mut entry = IDLE.entry(server.to_string()).or_default();
    if entry.len() < MAX_IDLE_PER_SERVER {
        entry.push(Idle {
            sender,
            since: Instant::now(),
        });
    }
}
