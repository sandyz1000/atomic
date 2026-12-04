//! `atomic stop`: graceful shutdown of workers over the executor's signal port.
//!
//! The worker listens for signals on its task port + 10 (`Executor::signal_handler` in
//! `atomic-compute`), reads a little-endian `u32` length and then a JSON `SignalEnvelope`.
//! The envelope's token must match the cluster auth token when one is configured; a
//! rejected signal is dropped silently, so success is confirmed by watching the port close.

use std::io::Write;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::thread::sleep;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::Result;
use crate::cluster::ClusterConfig;

/// The signal listener sits this far above the task port.
pub(crate) const SIGNAL_PORT_OFFSET: u16 = 10;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, thiserror::Error)]
pub(crate) enum StopError {
    #[error("cannot resolve worker address '{address}': {source}")]
    Resolve {
        address: String,
        #[source]
        source: std::io::Error,
    },

    #[error("worker address '{0}' resolves to no socket address")]
    NoAddress(String),

    #[error("task port {0} leaves no room for the signal port (task port + 10)")]
    PortOverflow(u16),

    #[error("cannot reach signal port {addr}: {source}")]
    Connect {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to send shutdown signal to {addr}: {source}")]
    Send {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },

    #[error("signal delivered but {addr} still listens after {waited:?}; check the auth token")]
    StillListening { addr: SocketAddr, waited: Duration },

    #[error("failed to encode shutdown signal: {0}")]
    Encode(#[from] serde_json::Error),
}

/// Wire form accepted by the worker: `{"token": ..., "signal": "ShutDownGracefully"}`.
#[derive(Serialize)]
struct SignalEnvelope<'a> {
    token: Option<&'a str>,
    signal: &'a str,
}

/// Length-prefixed (little-endian `u32`) JSON frame carrying a graceful-shutdown signal.
pub(crate) fn shutdown_frame(token: Option<&str>) -> Result<Vec<u8>, StopError> {
    let json = serde_json::to_vec(&SignalEnvelope {
        token,
        signal: "ShutDownGracefully",
    })?;
    // The envelope is a few dozen bytes plus the token; it cannot approach u32::MAX.
    let mut frame = (json.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&json);
    Ok(frame)
}

/// Resolve `host:port` (task port) to the worker's signal-port address.
pub(crate) fn signal_addr(address: &str) -> Result<SocketAddr, StopError> {
    let mut addrs = address
        .to_socket_addrs()
        .map_err(|source| StopError::Resolve {
            address: address.to_string(),
            source,
        })?;
    let mut task = addrs
        .next()
        .ok_or_else(|| StopError::NoAddress(address.to_string()))?;
    let port = task
        .port()
        .checked_add(SIGNAL_PORT_OFFSET)
        .ok_or(StopError::PortOverflow(task.port()))?;
    task.set_port(port);
    Ok(task)
}

/// Send a graceful-shutdown signal to the worker at `address` (its task `host:port`) and
/// wait up to `wait` for its signal port to close.
pub(crate) fn stop_worker(
    address: &str,
    token: Option<&str>,
    wait: Duration,
) -> Result<(), StopError> {
    let addr = signal_addr(address)?;
    let frame = shutdown_frame(token)?;

    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
        .map_err(|source| StopError::Connect { addr, source })?;
    stream
        .set_write_timeout(Some(CONNECT_TIMEOUT))
        .map_err(|source| StopError::Send { addr, source })?;
    stream
        .write_all(&frame)
        .and_then(|()| stream.flush())
        .map_err(|source| StopError::Send { addr, source })?;
    drop(stream);

    let deadline = Instant::now() + wait;
    loop {
        if TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT).is_err() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(StopError::StillListening { addr, waited: wait });
        }
        sleep(POLL_INTERVAL);
    }
}

/// Result of stopping a set of workers: who stopped and who did not.
pub(crate) struct StopOutcome {
    pub(crate) stopped: Vec<String>,
    pub(crate) failed: Vec<(String, StopError)>,
}

/// Stop every worker, printing one line per host. Never aborts early: each host reports
/// its own success or failure.
pub(crate) fn stop_all(addresses: &[String], token: Option<&str>, wait: Duration) -> StopOutcome {
    let mut outcome = StopOutcome {
        stopped: Vec::new(),
        failed: Vec::new(),
    };
    for address in addresses {
        match stop_worker(address, token, wait) {
            Ok(()) => {
                println!("  {address}: stopped");
                outcome.stopped.push(address.clone());
            }
            Err(e) => {
                println!("  {address}: FAILED: {e}");
                outcome.failed.push((address.clone(), e));
            }
        }
    }
    outcome
}

/// Forget the stopped workers in the cluster record, but only when every host stopped, so
/// a partial failure leaves the record intact for a retry.
pub(crate) fn record_outcome(config_path: &Path, outcome: &StopOutcome) -> Result<()> {
    if !outcome.failed.is_empty() || !config_path.exists() {
        return Ok(());
    }
    ClusterConfig::load_from(config_path)?
        .without_workers(&outcome.stopped)
        .save_to(config_path)
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::{self, JoinHandle};

    use atomic_compute::executor::{Signal, SignalEnvelope as WorkerEnvelope};

    use super::*;

    /// Fake signal listener on `task_port + 10`. Mirrors the worker's handler: reads a
    /// little-endian length and a JSON envelope, and stops listening only when the token
    /// matches `expected_token`. Returns the envelopes it parsed.
    struct FakeSignalListener {
        task_addr: String,
        stop: Arc<AtomicBool>,
        handle: JoinHandle<Vec<WorkerEnvelope>>,
    }

    impl FakeSignalListener {
        fn start(expected_token: Option<&'static str>) -> Self {
            // Find a free task port whose +10 neighbour is also free.
            let (listener, task_port) = loop {
                let probe = TcpListener::bind("127.0.0.1:0").unwrap();
                let port = probe.local_addr().unwrap().port();
                drop(probe);
                if port > u16::MAX - SIGNAL_PORT_OFFSET {
                    continue;
                }
                if let Ok(l) = TcpListener::bind(("127.0.0.1", port + SIGNAL_PORT_OFFSET)) {
                    break (l, port);
                }
            };
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&stop);
            let handle = thread::spawn(move || {
                let mut seen = Vec::new();
                while !flag.load(Ordering::Relaxed) {
                    let Ok((mut conn, _)) = listener.accept() else {
                        sleep(Duration::from_millis(5));
                        continue;
                    };
                    conn.set_nonblocking(false).unwrap();
                    conn.set_read_timeout(Some(Duration::from_millis(200)))
                        .unwrap();
                    let mut len = [0u8; 4];
                    if conn.read_exact(&mut len).is_err() {
                        continue;
                    }
                    let mut body = vec![0u8; u32::from_le_bytes(len) as usize];
                    if conn.read_exact(&mut body).is_err() {
                        continue;
                    }
                    let Ok(envelope) = serde_json::from_slice::<WorkerEnvelope>(&body) else {
                        continue;
                    };
                    let accepted = envelope.token.as_deref() == expected_token
                        && matches!(envelope.signal, Signal::ShutDownGracefully);
                    seen.push(envelope);
                    if accepted {
                        break; // dropping the listener is how the real worker "stops"
                    }
                }
                seen
            });
            Self {
                task_addr: format!("127.0.0.1:{task_port}"),
                stop,
                handle,
            }
        }

        fn finish(self) -> Vec<WorkerEnvelope> {
            self.stop.store(true, Ordering::Relaxed);
            self.handle.join().unwrap()
        }
    }

    #[test]
    fn test_frame_worker_format() {
        let frame = shutdown_frame(Some("s3cret")).unwrap();
        let len = u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize;
        assert_eq!(len, frame.len() - 4);
        let envelope: WorkerEnvelope = serde_json::from_slice(&frame[4..]).unwrap();
        assert_eq!(envelope.token.as_deref(), Some("s3cret"));
        assert!(matches!(envelope.signal, Signal::ShutDownGracefully));
    }

    #[test]
    fn test_signal_port_offset() {
        let addr = signal_addr("127.0.0.1:10001").unwrap();
        assert_eq!(addr.port(), 10011);
    }

    #[test]
    fn test_port_overflow() {
        let err = signal_addr("127.0.0.1:65530").unwrap_err();
        assert!(matches!(err, StopError::PortOverflow(65530)));
    }

    #[test]
    fn test_stop_delivers_token() {
        let fake = FakeSignalListener::start(Some("s3cret"));
        stop_worker(&fake.task_addr, Some("s3cret"), Duration::from_secs(3)).unwrap();
        let seen = fake.finish();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].token.as_deref(), Some("s3cret"));
    }

    #[test]
    fn test_stop_no_auth() {
        let fake = FakeSignalListener::start(None);
        stop_worker(&fake.task_addr, None, Duration::from_secs(3)).unwrap();
        fake.finish();
    }

    #[test]
    fn test_bad_token_reported() {
        let fake = FakeSignalListener::start(Some("right"));
        let err =
            stop_worker(&fake.task_addr, Some("wrong"), Duration::from_millis(400)).unwrap_err();
        assert!(matches!(err, StopError::StillListening { .. }), "{err}");
        fake.finish();
    }

    fn record_with(workers: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.toml");
        let config = ClusterConfig {
            workers: workers
                .iter()
                .map(|a| crate::cluster::WorkerEntry {
                    address: (*a).to_string(),
                })
                .collect(),
            ..Default::default()
        };
        config.save_to(&path).unwrap();
        (dir, path)
    }

    #[test]
    fn test_all_stopped_clears() {
        let (a, b) = (
            FakeSignalListener::start(None),
            FakeSignalListener::start(None),
        );
        let addrs = vec![a.task_addr.clone(), b.task_addr.clone()];
        let (_dir, path) = record_with(&[&addrs[0], &addrs[1]]);
        let outcome = stop_all(&addrs, None, Duration::from_secs(3));
        assert!(outcome.failed.is_empty());
        record_outcome(&path, &outcome).unwrap();
        assert!(ClusterConfig::load_from(&path).unwrap().workers.is_empty());
        a.finish();
        b.finish();
    }

    #[test]
    fn test_partial_failure_keeps() {
        let good = FakeSignalListener::start(None);
        let strict = FakeSignalListener::start(Some("right"));
        let addrs = vec![good.task_addr.clone(), strict.task_addr.clone()];
        let (_dir, path) = record_with(&[&addrs[0], &addrs[1]]);
        let outcome = stop_all(&addrs, None, Duration::from_millis(400));
        assert_eq!(outcome.stopped, vec![addrs[0].clone()]);
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.failed[0].0, addrs[1]);
        record_outcome(&path, &outcome).unwrap();
        assert_eq!(ClusterConfig::load_from(&path).unwrap().workers.len(), 2);
        good.finish();
        strict.finish();
    }

    #[test]
    fn test_unreachable_worker() {
        let fake = FakeSignalListener::start(None);
        let addr = fake.task_addr.clone();
        stop_worker(&addr, None, Duration::from_secs(3)).unwrap();
        fake.finish();
        // The listener is gone now, so a second stop cannot connect.
        let err = stop_worker(&addr, None, Duration::from_millis(100)).unwrap_err();
        assert!(matches!(err, StopError::Connect { .. }), "{err}");
    }
}
