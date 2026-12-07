//! A scripted stand-in for a worker process.
//!
//! [`FakeWorker`] listens on a loopback port and speaks the real wire protocol
//! (`atomic_data::distributed` transport frames carrying a `TaskEnvelope` in and a
//! `TaskResultEnvelope` out, plus the `WorkerCapabilities` handshake). Each task it
//! receives is answered according to a script of [`Behavior`]s, so a test can make the
//! "worker" succeed, fail, hang, advertise a bad fingerprint or die mid-response without
//! starting a process.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use atomic_data::distributed::{
    FetchFailedInfo, PlatformInfo, TaskEnvelope, TaskResultEnvelope, TransportFrameKind,
    WireDecode, WireEncode, WorkerCapabilities,
};
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

use crate::wire_frame::{RawFrame, read_frame, write_bytes};

/// How a task failure is classified in the result envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The scheduler may retry the task.
    Retryable,
    /// The scheduler must not retry the task.
    Fatal,
}

/// What a [`FakeWorker`] does with one task. A success carries the task's partition id as
/// eight little-endian bytes, so a test can tell which partition a result belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Behavior {
    /// Reply with a success result. `shuffle_server_uri` is what the scheduler records
    /// as the location of this task's map output.
    Succeed { shuffle_server_uri: Option<String> },
    /// Reply with a typed failure result.
    Fail { kind: FailureKind, message: String },
    /// Read the task and never answer.
    Hang,
    /// Wait `delay`, then reply with a plain success.
    Slow { delay: Duration },
    /// Advertise this registry fingerprint in the capabilities handshake. Tasks that do
    /// reach the worker are answered with a plain success.
    WrongFingerprint(u64),
    /// Write the first half of the result frame, then close the connection.
    CloseMidResponse,
    /// Reply that a reduce task could not read map output `map_id` of `shuffle_id`, which
    /// the driver last saw served at `server_uri`.
    FetchFailed {
        shuffle_id: usize,
        map_id: usize,
        server_uri: String,
    },
}

impl Behavior {
    /// Success with no shuffle output.
    pub fn succeed() -> Self {
        Self::Succeed {
            shuffle_server_uri: None,
        }
    }

    /// Success that reports `uri` as the worker's shuffle server.
    pub fn succeed_with_uri(uri: impl Into<String>) -> Self {
        Self::Succeed {
            shuffle_server_uri: Some(uri.into()),
        }
    }

    pub fn fail(kind: FailureKind, message: impl Into<String>) -> Self {
        Self::Fail {
            kind,
            message: message.into(),
        }
    }
}

struct Shared {
    script: Vec<Behavior>,
    partition_scripts: HashMap<usize, Vec<Behavior>>,
    worker_id: String,
    max_tasks: u16,
    default_fingerprint: u64,
    platform: Option<PlatformInfo>,
    received: Mutex<Vec<TaskEnvelope>>,
}

impl Shared {
    /// The `n`-th task uses `script[n]`; the last entry repeats.
    fn behavior_at(&self, n: usize) -> &Behavior {
        &self.script[n.min(self.script.len() - 1)]
    }

    /// A partition with its own script uses `script[k]` for the `k`-th task of that
    /// partition; every other task follows the worker-wide script by arrival order.
    fn behavior_for(&self, received: &[TaskEnvelope], task: &TaskEnvelope) -> Behavior {
        match self.partition_scripts.get(&task.partition_id) {
            Some(script) => {
                let seen = received
                    .iter()
                    .filter(|t| t.partition_id == task.partition_id)
                    .count();
                script[seen.min(script.len() - 1)].clone()
            }
            None => self.behavior_at(received.len()).clone(),
        }
    }

    fn handshake_fingerprint(&self) -> u64 {
        let next = self.received.lock().len();
        match self.behavior_at(next) {
            Behavior::WrongFingerprint(fp) => *fp,
            _ => self.default_fingerprint,
        }
    }
}

/// Configures a [`FakeWorker`] before it starts listening.
#[derive(Debug, Clone)]
pub struct FakeWorkerBuilder {
    script: Vec<Behavior>,
    partition_scripts: HashMap<usize, Vec<Behavior>>,
    worker_id: String,
    max_tasks: u16,
    default_fingerprint: u64,
    platform: Option<PlatformInfo>,
}

impl FakeWorkerBuilder {
    /// Behaviors for one partition: its `k`-th task gets entry `k`, and the last entry
    /// repeats. Tasks of other partitions keep following [`script`](Self::script).
    pub fn partition_script(mut self, partition_id: usize, script: Vec<Behavior>) -> Self {
        if !script.is_empty() {
            self.partition_scripts.insert(partition_id, script);
        }
        self
    }

    /// Behaviors by task order: the first task gets the first entry, and the last entry
    /// repeats for every later task. An empty script means "always succeed".
    pub fn script(mut self, script: Vec<Behavior>) -> Self {
        self.script = script;
        self
    }

    pub fn worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = worker_id.into();
        self
    }

    pub fn max_tasks(mut self, max_tasks: u16) -> Self {
        self.max_tasks = max_tasks;
        self
    }

    /// Fingerprint advertised in the handshake unless the current behavior overrides it.
    /// Zero, the default, means "unknown".
    pub fn registry_fingerprint(mut self, fingerprint: u64) -> Self {
        self.default_fingerprint = fingerprint;
        self
    }

    /// Platform advertised in the handshake. The default is the platform of this build; `None`
    /// stands in for a worker that predates platform reporting.
    pub fn platform(mut self, platform: Option<PlatformInfo>) -> Self {
        self.platform = platform;
        self
    }

    /// Binds a loopback port and starts accepting connections.
    ///
    /// # Errors
    ///
    /// Fails if no loopback port can be bound.
    pub async fn spawn(mut self) -> std::io::Result<FakeWorker> {
        if self.script.is_empty() {
            self.script.push(Behavior::succeed());
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, listener.local_addr()?.port());
        let shared = Arc::new(Shared {
            script: self.script,
            partition_scripts: self.partition_scripts,
            worker_id: self.worker_id,
            max_tasks: self.max_tasks,
            default_fingerprint: self.default_fingerprint,
            platform: self.platform,
            received: Mutex::new(Vec::new()),
        });
        let accept_loop = tokio::spawn(accept_loop(listener, Arc::clone(&shared)));
        Ok(FakeWorker {
            addr,
            shared,
            accept_loop,
        })
    }
}

/// A scripted worker on a loopback port.
///
/// It accepts any number of connections, each carrying any number of frames. Dropping it
/// (or calling [`shutdown`](Self::shutdown)) stops the listener and every open
/// connection.
///
/// ```
/// use atomic_simtest::{Behavior, FakeWorker, noop_task, round_trip};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let worker = FakeWorker::spawn(Behavior::succeed_with_uri("http://127.0.0.1:45123"))
///     .await
///     .expect("bind");
/// let result = round_trip(worker.addr(), &noop_task(0)).await.expect("reply");
/// assert_eq!(result.shuffle_server_uri.as_deref(), Some("http://127.0.0.1:45123"));
/// assert_eq!(worker.task_count(), 1);
/// # }
/// ```
pub struct FakeWorker {
    addr: SocketAddrV4,
    shared: Arc<Shared>,
    accept_loop: JoinHandle<()>,
}

impl FakeWorker {
    /// A worker that applies `behavior` to every task.
    pub async fn spawn(behavior: Behavior) -> std::io::Result<Self> {
        Self::builder().script(vec![behavior]).spawn().await
    }

    pub fn builder() -> FakeWorkerBuilder {
        FakeWorkerBuilder {
            script: Vec::new(),
            partition_scripts: HashMap::new(),
            worker_id: "fake-worker".to_string(),
            max_tasks: 4,
            default_fingerprint: 0,
            platform: Some(PlatformInfo::current()),
        }
    }

    /// Address to register with a scheduler or to point a proxy at.
    pub fn addr(&self) -> SocketAddrV4 {
        self.addr
    }

    /// Tasks decoded so far, counting those that were answered with a failure or never
    /// answered.
    pub fn task_count(&self) -> usize {
        self.shared.received.lock().len()
    }

    /// Every task envelope the worker decoded, in arrival order.
    pub fn received(&self) -> Vec<TaskEnvelope> {
        self.shared.received.lock().clone()
    }

    /// Stops listening, drops open connections and waits until the port is released.
    pub async fn shutdown(mut self) {
        self.accept_loop.abort();
        // Await the abort so the listener is closed before the caller reuses the port.
        let _ = (&mut self.accept_loop).await;
    }
}

impl Drop for FakeWorker {
    fn drop(&mut self) {
        // Aborting the accept loop drops its `JoinSet`, which aborts every connection.
        self.accept_loop.abort();
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _peer)) => {
                    connections.spawn(serve_connection(stream, Arc::clone(&shared)));
                }
                Err(_) => return,
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

/// Reads frames until the peer closes or a scripted fault ends the connection.
async fn serve_connection(mut stream: TcpStream, shared: Arc<Shared>) {
    loop {
        let Ok(Some(frame)) = read_frame(&mut stream).await else {
            return;
        };
        let Ok(kind) = frame.kind() else {
            return;
        };
        let keep_open = match kind {
            TransportFrameKind::Auth => true,
            TransportFrameKind::WorkerCapabilities => {
                reply_capabilities(&mut stream, &shared).await
            }
            TransportFrameKind::TaskEnvelope => {
                serve_task(&mut stream, &shared, &frame.to_payload()).await
            }
            TransportFrameKind::TaskResultEnvelope | TransportFrameKind::Error => false,
        };
        if !keep_open {
            return;
        }
    }
}

async fn reply_capabilities(stream: &mut TcpStream, shared: &Shared) -> bool {
    let capabilities = WorkerCapabilities::new(shared.worker_id.clone(), shared.max_tasks, vec![])
        .with_registry_fingerprint(shared.handshake_fingerprint())
        .with_platform(shared.platform.clone());
    match capabilities.encode_wire() {
        Ok(payload) => {
            let frame = RawFrame::new(TransportFrameKind::WorkerCapabilities, &payload);
            write_bytes(stream, frame.as_bytes()).await.is_ok()
        }
        Err(_) => false,
    }
}

/// Returns whether the connection stays open for another frame.
async fn serve_task(stream: &mut TcpStream, shared: &Shared, payload: &[u8]) -> bool {
    let Ok(task) = TaskEnvelope::decode_wire(payload) else {
        return false;
    };
    let behavior = {
        let mut received = shared.received.lock();
        let behavior = shared.behavior_for(&received, &task);
        received.push(task.clone());
        behavior
    };

    let result = match behavior {
        Behavior::Hang => return std::future::pending().await,
        Behavior::Slow { delay } => {
            tokio::time::sleep(delay).await;
            result_ok(shared, &task, None)
        }
        Behavior::Succeed { shuffle_server_uri } => result_ok(shared, &task, shuffle_server_uri),
        Behavior::WrongFingerprint(_) => result_ok(shared, &task, None),
        Behavior::Fail { kind, message } => result_failure(shared, &task, kind, message),
        Behavior::FetchFailed {
            shuffle_id,
            map_id,
            server_uri,
        } => TaskResultEnvelope::fetch_failed(
            task.run_id,
            task.stage_id,
            task.task_id,
            task.attempt_id,
            task.partition_id,
            shared.worker_id.clone(),
            &FetchFailedInfo {
                shuffle_id,
                map_id,
                server_uri,
            },
        ),
        Behavior::CloseMidResponse => {
            let frame = encode_result(&result_ok(shared, &task, None));
            let half = frame.len() / 2;
            let _ = write_bytes(stream, &frame.as_bytes()[..half]).await;
            let _ = stream.shutdown().await;
            return false;
        }
    };
    write_bytes(stream, encode_result(&result).as_bytes())
        .await
        .is_ok()
}

fn result_ok(
    shared: &Shared,
    task: &TaskEnvelope,
    shuffle_server_uri: Option<String>,
) -> TaskResultEnvelope {
    TaskResultEnvelope::ok(
        task.run_id,
        task.stage_id,
        task.task_id,
        task.attempt_id,
        task.partition_id,
        shared.worker_id.clone(),
        (task.partition_id as u64).to_le_bytes().to_vec(),
        shuffle_server_uri,
    )
}

fn result_failure(
    shared: &Shared,
    task: &TaskEnvelope,
    kind: FailureKind,
    message: String,
) -> TaskResultEnvelope {
    match kind {
        FailureKind::Retryable => TaskResultEnvelope::retryable_failure(
            task.run_id,
            task.stage_id,
            task.task_id,
            task.attempt_id,
            task.partition_id,
            shared.worker_id.clone(),
            message,
            vec![],
            None,
        ),
        FailureKind::Fatal => TaskResultEnvelope::fatal_failure(
            task.run_id,
            task.stage_id,
            task.task_id,
            task.attempt_id,
            task.partition_id,
            shared.worker_id.clone(),
            message,
        ),
    }
}

fn encode_result(result: &TaskResultEnvelope) -> RawFrame {
    // Encoding a well-formed envelope into memory cannot fail.
    let payload = result.encode_wire().expect("encode result envelope");
    RawFrame::new(TransportFrameKind::TaskResultEnvelope, &payload)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use atomic_data::distributed::ResultStatus;

    use super::*;
    use crate::task_fixture::noop_task;
    use crate::wire_frame::{FrameError, probe_capabilities, round_trip};

    #[tokio::test]
    async fn test_serves_many_tasks() {
        let worker = FakeWorker::spawn(Behavior::succeed_with_uri("http://127.0.0.1:1"))
            .await
            .expect("bind");
        for partition in 0..3 {
            let result = round_trip(worker.addr(), &noop_task(partition))
                .await
                .expect("reply");
            assert_eq!(result.status, ResultStatus::Success);
            assert_eq!(result.partition_id, partition);
            assert_eq!(
                result.shuffle_server_uri.as_deref(),
                Some("http://127.0.0.1:1")
            );
        }
        assert_eq!(worker.task_count(), 3);
        let partitions: Vec<usize> = worker.received().iter().map(|t| t.partition_id).collect();
        assert_eq!(partitions, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn test_reuses_connection() {
        let worker = FakeWorker::spawn(Behavior::succeed()).await.expect("bind");
        let mut stream = TcpStream::connect(worker.addr()).await.expect("connect");
        for partition in 0..2 {
            let payload = noop_task(partition).encode_wire().expect("encode");
            let frame = RawFrame::new(TransportFrameKind::TaskEnvelope, &payload);
            write_bytes(&mut stream, frame.as_bytes())
                .await
                .expect("write");
            let reply = read_frame(&mut stream).await.expect("read").expect("frame");
            let result = TaskResultEnvelope::decode_wire(&reply.to_payload()).expect("decode");
            assert_eq!(result.partition_id, partition);
        }
        assert_eq!(worker.task_count(), 2);
    }

    #[tokio::test]
    async fn test_retryable_failure() {
        let worker = FakeWorker::spawn(Behavior::fail(FailureKind::Retryable, "boom"))
            .await
            .expect("bind");
        let result = round_trip(worker.addr(), &noop_task(0))
            .await
            .expect("reply");
        assert_eq!(result.status, ResultStatus::RetryableFailure);
        assert_eq!(result.error.as_deref(), Some("boom"));
    }

    #[tokio::test]
    async fn test_fatal_failure() {
        let worker = FakeWorker::spawn(Behavior::fail(FailureKind::Fatal, "bad"))
            .await
            .expect("bind");
        let result = round_trip(worker.addr(), &noop_task(0))
            .await
            .expect("reply");
        assert_eq!(result.status, ResultStatus::FatalFailure);
    }

    #[tokio::test]
    async fn test_hang_silent() {
        let worker = FakeWorker::spawn(Behavior::Hang).await.expect("bind");
        let outcome = tokio::time::timeout(
            Duration::from_millis(200),
            round_trip(worker.addr(), &noop_task(0)),
        )
        .await;
        assert!(outcome.is_err(), "a hanging worker must not answer");
        assert_eq!(worker.task_count(), 1, "the task is still received");
    }

    #[tokio::test]
    async fn test_wrong_fingerprint() {
        let worker = FakeWorker::builder()
            .script(vec![Behavior::WrongFingerprint(0xBAD)])
            .registry_fingerprint(7)
            .spawn()
            .await
            .expect("bind");
        let capabilities = probe_capabilities(worker.addr()).await.expect("handshake");
        assert_eq!(capabilities.registry_fingerprint, 0xBAD);
    }

    #[tokio::test]
    async fn test_default_fingerprint() {
        let worker = FakeWorker::builder()
            .registry_fingerprint(7)
            .worker_id("w-7")
            .spawn()
            .await
            .expect("bind");
        let capabilities = probe_capabilities(worker.addr()).await.expect("handshake");
        assert_eq!(capabilities.registry_fingerprint, 7);
        assert_eq!(capabilities.worker_id, "w-7");
    }

    #[tokio::test]
    async fn test_close_mid_response() {
        let worker = FakeWorker::spawn(Behavior::CloseMidResponse)
            .await
            .expect("bind");
        let outcome = round_trip(worker.addr(), &noop_task(0)).await;
        assert!(matches!(outcome, Err(FrameError::Io(_))));
        assert_eq!(worker.task_count(), 1);
    }

    #[tokio::test]
    async fn test_script_advances() {
        let worker = FakeWorker::builder()
            .script(vec![Behavior::CloseMidResponse, Behavior::succeed()])
            .spawn()
            .await
            .expect("bind");
        assert!(round_trip(worker.addr(), &noop_task(0)).await.is_err());
        for partition in 1..3 {
            let result = round_trip(worker.addr(), &noop_task(partition))
                .await
                .expect("later tasks succeed");
            assert_eq!(result.status, ResultStatus::Success);
        }
    }

    #[tokio::test]
    async fn test_shutdown_releases_port() {
        let worker = FakeWorker::spawn(Behavior::succeed()).await.expect("bind");
        let addr = worker.addr();
        worker.shutdown().await;
        assert!(TcpStream::connect(addr).await.is_err());
    }
}
