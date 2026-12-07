//! Real worker processes on loopback ports.
//!
//! [`LocalCluster`] launches N copies of the workspace's `integration` binary in worker
//! mode (`integration --worker --port N`, see `integration/main.rs`) and lets a test kill,
//! freeze, thaw and restart them. This module does not build or duplicate that binary: it
//! is handed a path, and [`integration_binary`] finds one.
//!
//! Unix only, because freezing a worker uses `SIGSTOP`/`SIGCONT`.

use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Environment variable that overrides where [`integration_binary`] looks.
pub const INTEGRATION_BIN_ENV: &str = "ATOMIC_INTEGRATION_BIN";

const STARTUP_TIMEOUT: Duration = Duration::from_secs(20);

/// Failure while managing worker processes.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    #[error(
        "integration binary not found; build it with `cargo build -p atomic-engine --bin integration` \
         or set {INTEGRATION_BIN_ENV} (looked in {0:?})"
    )]
    BinaryNotFound(Vec<PathBuf>),
    #[error("could not start worker on port {port}: {source}")]
    Spawn {
        port: u16,
        #[source]
        source: std::io::Error,
    },
    #[error("worker on port {port} did not accept connections within {timeout:?}")]
    StartupTimeout { port: u16, timeout: Duration },
    #[error("worker on port {port} exited during startup with {status}")]
    ExitedEarly { port: u16, status: String },
    #[error("no worker with index {0}")]
    NoSuchWorker(usize),
    #[error("worker {0} is not running")]
    NotRunning(usize),
    #[error("worker {0} is already stopped")]
    AlreadyStopped(usize),
    #[error("worker {0} is not stopped")]
    NotStopped(usize),
    #[error("signal delivery failed: {0}")]
    Signal(std::io::Error),
    #[error("cluster i/o failed: {0}")]
    Io(#[from] std::io::Error),
}

pub type ClusterResult<T> = Result<T, ClusterError>;

/// Locates the `integration` binary.
///
/// Order: `ATOMIC_INTEGRATION_BIN`, then `$CARGO_TARGET_DIR` (or the workspace `target/`)
/// under `debug/` and `release/`. Tests in the root package can skip this and pass
/// `env!("CARGO_BIN_EXE_integration")` straight to [`LocalCluster::start`], as
/// `tests/test_distributed.rs` does; that macro is unavailable inside this crate because
/// the binary belongs to another package.
///
/// # Errors
///
/// Returns [`ClusterError::BinaryNotFound`] listing every path tried.
pub fn integration_binary() -> ClusterResult<PathBuf> {
    let mut tried = Vec::new();
    if let Some(path) = std::env::var_os(INTEGRATION_BIN_ENV) {
        let path = PathBuf::from(path);
        if path.is_file() {
            return Ok(path);
        }
        tried.push(path);
    }
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    for profile in ["debug", "release"] {
        let path = target.join(profile).join("integration");
        if path.is_file() {
            return Ok(path);
        }
        tried.push(path);
    }
    Err(ClusterError::BinaryNotFound(tried))
}

struct WorkerProcess {
    port: u16,
    child: Option<Child>,
    stopped: bool,
}

/// A set of real worker processes.
///
/// Worker `i` always listens on the same port, so [`restart`](Self::restart) brings it
/// back where a driver already expects it. Dropping the cluster kills every process.
///
/// ```no_run
/// use atomic_simtest::{LocalCluster, integration_binary};
///
/// let mut cluster = LocalCluster::start(&integration_binary()?, 2)?;
/// let endpoints = cluster.endpoints();
/// cluster.kill(0)?;
/// cluster.restart(0)?;
/// # Ok::<(), atomic_simtest::ClusterError>(())
/// ```
pub struct LocalCluster {
    binary: PathBuf,
    /// Extra environment of every worker process, kept so a restarted worker matches the rest.
    env: Vec<(String, String)>,
    workers: Vec<WorkerProcess>,
}

impl LocalCluster {
    /// Starts `count` workers from `binary` and waits until each accepts connections.
    ///
    /// # Errors
    ///
    /// Fails if a process cannot be spawned, exits early, or never opens its port. Workers
    /// already started are killed when the partially built cluster is dropped.
    pub fn start(binary: &Path, count: usize) -> ClusterResult<Self> {
        Self::start_with_env(binary, count, &[])
    }

    /// [`start`](Self::start) with extra environment variables for every worker, for example
    /// `ATOMIC_ALLOW_CODE_SHIPPING=1` and `ATOMIC_AUTH_TOKEN`. A restarted worker gets the same.
    pub fn start_with_env(
        binary: &Path,
        count: usize,
        env: &[(&str, &str)],
    ) -> ClusterResult<Self> {
        let mut cluster = Self {
            binary: binary.to_path_buf(),
            env: env
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
            workers: Vec::with_capacity(count),
        };
        for _ in 0..count {
            let port = free_port()?;
            let child = spawn_worker(binary, port, &cluster.env)?;
            cluster.workers.push(WorkerProcess {
                port,
                child: Some(child),
                stopped: false,
            });
            let index = cluster.workers.len() - 1;
            cluster.wait_until_listening(index)?;
        }
        Ok(cluster)
    }

    pub fn len(&self) -> usize {
        self.workers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.workers.is_empty()
    }

    /// Address of worker `index`.
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn endpoint(&self, index: usize) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.workers[index].port)
    }

    /// Addresses of every worker, in index order.
    pub fn endpoints(&self) -> Vec<SocketAddrV4> {
        (0..self.workers.len()).map(|i| self.endpoint(i)).collect()
    }

    /// Process id of worker `index`, or `None` when it is not running.
    pub fn pid(&self, index: usize) -> Option<u32> {
        self.workers.get(index)?.child.as_ref().map(Child::id)
    }

    /// Whether the process for worker `index` is alive (a frozen worker still counts).
    pub fn is_running(&mut self, index: usize) -> ClusterResult<bool> {
        let worker = self.worker_mut(index)?;
        Ok(match worker.child.as_mut() {
            Some(child) => child.try_wait()?.is_none(),
            None => false,
        })
    }

    /// Sends `SIGKILL` and reaps the process. The port stops accepting connections.
    pub fn kill(&mut self, index: usize) -> ClusterResult<()> {
        let worker = self.worker_mut(index)?;
        let mut child = worker.child.take().ok_or(ClusterError::NotRunning(index))?;
        worker.stopped = false;
        child.kill()?;
        child.wait()?;
        Ok(())
    }

    /// Freezes worker `index` with `SIGSTOP`. Its socket stays open, so connections
    /// succeed but nothing answers.
    pub fn stop(&mut self, index: usize) -> ClusterResult<()> {
        let worker = self.running_worker(index)?;
        if worker.stopped {
            return Err(ClusterError::AlreadyStopped(index));
        }
        signal(worker, libc::SIGSTOP)?;
        worker.stopped = true;
        Ok(())
    }

    /// Thaws a worker frozen by [`stop`](Self::stop) with `SIGCONT`.
    pub fn cont(&mut self, index: usize) -> ClusterResult<()> {
        let worker = self.running_worker(index)?;
        if !worker.stopped {
            return Err(ClusterError::NotStopped(index));
        }
        signal(worker, libc::SIGCONT)?;
        worker.stopped = false;
        Ok(())
    }

    /// Starts worker `index` again on its original port, killing the old process first if
    /// it is still alive. The new process starts empty: no cache, no shuffle outputs.
    pub fn restart(&mut self, index: usize) -> ClusterResult<()> {
        if self.is_running(index)? {
            self.kill(index)?;
        }
        let port = self.workers[index].port;
        let child = spawn_worker(&self.binary, port, &self.env)?;
        let worker = &mut self.workers[index];
        worker.child = Some(child);
        worker.stopped = false;
        self.wait_until_listening(index)
    }

    fn worker_mut(&mut self, index: usize) -> ClusterResult<&mut WorkerProcess> {
        self.workers
            .get_mut(index)
            .ok_or(ClusterError::NoSuchWorker(index))
    }

    fn running_worker(&mut self, index: usize) -> ClusterResult<&mut WorkerProcess> {
        let worker = self.worker_mut(index)?;
        if worker.child.is_none() {
            return Err(ClusterError::NotRunning(index));
        }
        Ok(worker)
    }

    fn wait_until_listening(&mut self, index: usize) -> ClusterResult<()> {
        let worker = self.worker_mut(index)?;
        let port = worker.port;
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            if TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_ok() {
                return Ok(());
            }
            if let Some(child) = worker.child.as_mut()
                && let Some(status) = child.try_wait()?
            {
                worker.child = None;
                return Err(ClusterError::ExitedEarly {
                    port,
                    status: status.to_string(),
                });
            }
            if Instant::now() >= deadline {
                return Err(ClusterError::StartupTimeout {
                    port,
                    timeout: STARTUP_TIMEOUT,
                });
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for LocalCluster {
    fn drop(&mut self) {
        for worker in &mut self.workers {
            if let Some(mut child) = worker.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

/// Asks the OS for a free port by binding port 0 and releasing it; the worker binds the
/// same port immediately after, the way `tests/test_distributed.rs` does.
fn free_port() -> ClusterResult<u16> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?.port())
}

fn spawn_worker(binary: &Path, port: u16, env: &[(String, String)]) -> ClusterResult<Child> {
    Command::new(binary)
        .args(["--worker", "--port", &port.to_string()])
        .env("RUST_LOG", "warn")
        .envs(env.iter().map(|(key, value)| (key, value)))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|source| ClusterError::Spawn { port, source })
}

fn signal(worker: &WorkerProcess, signal: libc::c_int) -> ClusterResult<()> {
    let Some(child) = worker.child.as_ref() else {
        return Ok(());
    };
    let pid = libc::pid_t::try_from(child.id()).map_err(|_| {
        ClusterError::Signal(std::io::Error::other("process id does not fit in pid_t"))
    })?;
    // SAFETY: `kill(2)` takes plain integers and has no memory-safety preconditions. The
    // child has not been reaped (we still hold its handle), so the pid cannot have been
    // recycled for another process.
    let rc = unsafe { libc::kill(pid, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(ClusterError::Signal(std::io::Error::last_os_error()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn can_connect(addr: SocketAddrV4) -> bool {
        TcpStream::connect_timeout(&addr.into(), Duration::from_millis(500)).is_ok()
    }

    #[test]
    fn test_missing_binary() {
        let result = LocalCluster::start(Path::new("/nonexistent/integration"), 1);
        assert!(matches!(result, Err(ClusterError::Spawn { .. })));
    }

    #[test]
    fn test_empty_cluster() {
        let cluster = LocalCluster::start(Path::new("/nonexistent/integration"), 0)
            .expect("zero workers start nothing");
        assert!(cluster.is_empty());
    }

    // Setup: `cargo build -p atomic-engine --bin integration`, or set ATOMIC_INTEGRATION_BIN.
    #[test]
    #[ignore = "requires pre-built integration binary and free TCP ports"]
    fn test_kill_restart() {
        let binary = integration_binary().expect("integration binary");
        let mut cluster = LocalCluster::start(&binary, 2).expect("start");
        let first = cluster.endpoint(0);
        let second = cluster.endpoint(1);
        assert_ne!(first.port(), second.port());
        assert!(can_connect(first) && can_connect(second));

        cluster.kill(0).expect("kill");
        assert!(!can_connect(first), "killed worker must refuse connections");
        assert!(can_connect(second), "other workers are unaffected");
        assert!(!cluster.is_running(0).expect("index"));

        cluster.restart(0).expect("restart");
        assert_eq!(cluster.endpoint(0), first, "restart reuses the port");
        assert!(can_connect(first));
        assert!(cluster.is_running(0).expect("index"));
    }

    #[test]
    #[ignore = "requires pre-built integration binary and free TCP ports"]
    fn test_stop_cont() {
        let binary = integration_binary().expect("integration binary");
        let mut cluster = LocalCluster::start(&binary, 1).expect("start");

        cluster.stop(0).expect("stop");
        assert!(matches!(
            cluster.stop(0),
            Err(ClusterError::AlreadyStopped(0))
        ));
        assert!(cluster.is_running(0).expect("index"), "frozen is alive");

        cluster.cont(0).expect("cont");
        assert!(matches!(cluster.cont(0), Err(ClusterError::NotStopped(0))));
        assert!(can_connect(cluster.endpoint(0)));
    }
}
