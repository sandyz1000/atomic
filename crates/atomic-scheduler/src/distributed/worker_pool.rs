use std::{
    net::SocketAddrV4,
    sync::{
        Arc,
        atomic::{AtomicI16, Ordering},
    },
    time::Duration,
};

use atomic_data::distributed::{
    EngineAction, SQL_STAGE_KEY, ShuffleMapPayload, Step, StepKind, WorkerCapabilities,
    decode_payload,
};
use atomic_data::local_resource::is_local_resource_error;
use atomic_data::tls::TlsContext;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{LibResult, SchedulerError};

use super::DistributedScheduler;

/// Worker health probe variants.
///
/// `Http` sends `GET /health` to the worker's ShuffleManager port.
/// `Tcp` connects to the worker's task port.
///
/// With a TLS identity both complete the TLS handshake, so a probe also proves the worker
/// presents a certificate this driver trusts; `Http` also sends the cluster token.
pub(crate) enum WorkerProbe {
    Http { port: u16 },
    Tcp,
}

/// What a [`WorkerProbe`] learned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Alive,
    Dead,
    /// The probe could not be sent for lack of a local port or descriptor, so it says nothing
    /// about the worker.
    Unknown,
}

impl WorkerProbe {
    #[cfg(test)]
    pub(crate) async fn is_alive(
        &self,
        endpoint: SocketAddrV4,
        timeout: Duration,
        tls: Option<Arc<TlsContext>>,
    ) -> bool {
        self.probe(endpoint, timeout, tls).await == ProbeOutcome::Alive
    }

    pub(crate) async fn probe(
        &self,
        endpoint: SocketAddrV4,
        timeout: Duration,
        tls: Option<Arc<TlsContext>>,
    ) -> ProbeOutcome {
        let port = match self {
            WorkerProbe::Http { port } => *port,
            WorkerProbe::Tcp => endpoint.port(),
        };
        let http = matches!(self, WorkerProbe::Http { .. });
        let host = endpoint.ip().to_string();
        let probe = async move {
            let tcp = match tokio::net::TcpStream::connect((*endpoint.ip(), port)).await {
                Ok(tcp) => tcp,
                Err(err) if is_local_resource_error(&err) => return ProbeOutcome::Unknown,
                Err(_) => return ProbeOutcome::Dead,
            };
            let alive = match tls {
                Some(tls) => match tls.connect(&host, tcp).await {
                    Ok(stream) => !http || Self::health_ok(stream, &host, port).await,
                    Err(_) => false,
                },
                None => !http || Self::health_ok(tcp, &host, port).await,
            };
            if alive {
                ProbeOutcome::Alive
            } else {
                ProbeOutcome::Dead
            }
        };
        tokio::time::timeout(timeout, probe)
            .await
            .unwrap_or(ProbeOutcome::Dead)
    }

    /// `GET /health` with the cluster token; alive means an HTTP `200` status line.
    async fn health_ok<S>(mut stream: S, host: &str, port: u16) -> bool
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut request = format!("GET /health HTTP/1.0\r\nHost: {host}:{port}\r\n");
        if let Some(token) = atomic_data::env::get_auth_token() {
            request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        request.push_str("\r\n");
        if stream.write_all(request.as_bytes()).await.is_err() || stream.flush().await.is_err() {
            return false;
        }
        let mut status_line = [0_u8; 12];
        stream.read_exact(&mut status_line).await.is_ok() && &status_line[9..] == b"200"
    }
}

/// RAII guard that decrements a worker's inflight counter when dropped and wakes tasks
/// queued for a slot.
pub struct InflightGuard {
    counter: Arc<AtomicI16>,
    freed: Arc<tokio::sync::Notify>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        super::inflight::release(&*self.counter);
        self.freed.notify_waiters();
    }
}

/// Outcome of one attempt to claim an in-flight slot.
enum Placement {
    Placed(SocketAddrV4, InflightGuard),
    /// Workers exist but every eligible one is at capacity.
    Busy,
    /// No registered worker can take a task.
    NoWorker,
}

impl DistributedScheduler {
    /// Start a proactive heartbeat loop that pings every registered worker every
    /// `interval_secs` seconds via `GET http://<shuffle_uri>/health`.
    ///
    /// Workers that fail `MAX_WORKER_FAILURES` consecutive heartbeat probes are
    /// removed from the active pool. Any stale shuffle-map outputs from a removed
    /// worker are cleared from `MapOutputTracker`.
    pub fn start_heartbeat(&self, interval_secs: u64, timeout_ms: u64) {
        if interval_secs == 0 {
            return;
        }
        let sched = self.clone();
        tokio::spawn(async move {
            let interval = Duration::from_secs(interval_secs);
            let timeout = Duration::from_millis(timeout_ms);
            loop {
                tokio::time::sleep(interval).await;
                let endpoints: Vec<SocketAddrV4> =
                    sched.worker_capabilities.iter().map(|e| *e.key()).collect();
                for endpoint in endpoints {
                    let shuffle_port = sched
                        .worker_capabilities
                        .get(&endpoint)
                        .and_then(|c| c.shuffle_server_port);
                    let probe = match shuffle_port {
                        Some(port) => WorkerProbe::Http { port },
                        None => WorkerProbe::Tcp,
                    };
                    let outcome = probe.probe(endpoint, timeout, sched.tls_context()).await;

                    if outcome == ProbeOutcome::Unknown {
                        log::warn!(
                            "heartbeat: could not probe worker {endpoint} for lack of a local \
                             port or descriptor; leaving it in the pool"
                        );
                    } else if outcome == ProbeOutcome::Alive {
                        sched.worker_failures.remove(&endpoint);
                    } else {
                        let mut failures = sched.worker_failures.entry(endpoint).or_insert(0);
                        *failures += 1;
                        let count = *failures;
                        drop(failures);
                        if count >= super::MAX_WORKER_FAILURES {
                            log::warn!(
                                "heartbeat: worker {endpoint} failed {count} consecutive probes; removing"
                            );
                            sched.remove_worker(endpoint);
                        }
                    }
                }
            }
        });
    }

    /// The workers currently in the active pool.
    pub fn registered_workers(&self) -> Vec<SocketAddrV4> {
        self.server_uris.lock().iter().copied().collect()
    }

    /// Whether `endpoint` is currently in the active worker pool.
    pub fn is_worker_registered(&self, endpoint: &SocketAddrV4) -> bool {
        self.worker_capabilities.contains_key(endpoint)
    }

    /// Admit a worker to the pool.
    ///
    /// A worker whose registry fingerprint differs from the driver's, or that reports
    /// no fingerprint (0) while `allow_unversioned_workers` is off, runs different task
    /// code than the driver expects. It is refused and never receives a task. A driver
    /// without a fingerprint of its own has nothing to compare against and accepts any
    /// worker.
    ///
    /// The worker's [`PlatformInfo`](atomic_data::distributed::PlatformInfo) is checked too:
    /// endianness, pointer width, wire schema, `atomic`, DataFusion and Arrow versions must equal
    /// the driver's. A different CPU architecture or operating system is accepted and logged,
    /// because stage bucketing and the wire layout do not depend on them. A worker that
    /// advertises no platform is refused unless `allow_unversioned_workers` is set.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::WorkerRejected`] when the fingerprint check fails or the platform is
    /// missing, [`SchedulerError::IncompatiblePlatform`] when a platform field differs.
    pub fn register_worker(
        &self,
        endpoint: SocketAddrV4,
        capabilities: WorkerCapabilities,
    ) -> LibResult<()> {
        self.check_fingerprint(endpoint, &capabilities)?;
        self.check_platform(endpoint, &capabilities)?;
        self.worker_capabilities.insert(endpoint, capabilities);
        self.broadcast_sent.remove(&endpoint);
        self.connections.clear(&endpoint);
        let mut servers = self.server_uris.lock();
        if !servers.contains(&endpoint) {
            servers.push_back(endpoint);
        }
        Ok(())
    }

    fn check_platform(
        &self,
        endpoint: SocketAddrV4,
        capabilities: &WorkerCapabilities,
    ) -> LibResult<()> {
        let Some(worker) = &capabilities.platform else {
            if self.allow_unversioned_workers {
                log::warn!(
                    "worker {endpoint} (id={}) advertises no platform info; accepted because \
                     unversioned workers are allowed",
                    capabilities.worker_id
                );
                return Ok(());
            }
            let reason = "no platform info advertised (old binary?); \
                          allow_unversioned_workers is off"
                .to_string();
            log::error!(
                "refusing worker {endpoint} (id={}): {reason}",
                capabilities.worker_id
            );
            return Err(SchedulerError::WorkerRejected {
                endpoint: endpoint.to_string(),
                reason,
            });
        };
        if let Err(mismatch) = self.driver_platform.check_compatible(worker) {
            log::error!(
                "refusing worker {endpoint} (id={}): {mismatch}",
                capabilities.worker_id
            );
            return Err(SchedulerError::IncompatiblePlatform {
                endpoint: endpoint.to_string(),
                mismatch,
            });
        }
        if self.driver_platform.differs_in_target(worker) {
            log::info!(
                "worker {endpoint} (id={}) runs {}/{}, the driver {}/{}; accepted, because bucket \
                 assignment and the wire format do not depend on the target",
                capabilities.worker_id,
                worker.target_arch,
                worker.target_os,
                self.driver_platform.target_arch,
                self.driver_platform.target_os
            );
        }
        Ok(())
    }

    fn check_fingerprint(
        &self,
        endpoint: SocketAddrV4,
        capabilities: &WorkerCapabilities,
    ) -> LibResult<()> {
        let driver_fp = self.driver_fingerprint;
        let worker_fp = capabilities.registry_fingerprint;
        if driver_fp == 0 {
            return Ok(());
        }
        let reason = if worker_fp == 0 {
            if self.allow_unversioned_workers {
                log::warn!(
                    "worker {endpoint} (id={}) reports no registry fingerprint; accepted because \
                     unversioned workers are allowed",
                    capabilities.worker_id
                );
                return Ok(());
            }
            "no registry fingerprint advertised (old binary?); allow_unversioned_workers is off"
                .to_string()
        } else if worker_fp != driver_fp {
            format!(
                "registry fingerprint mismatch: driver={driver_fp:#018x}, worker={worker_fp:#018x}; \
                 redeploy the worker with the driver's binary"
            )
        } else {
            return Ok(());
        };
        log::error!(
            "refusing worker {endpoint} (id={}): {reason}",
            capabilities.worker_id
        );
        Err(SchedulerError::WorkerRejected {
            endpoint: endpoint.to_string(),
            reason,
        })
    }

    /// Remove a worker from the active pool and clean up its state.
    pub fn remove_worker(&self, endpoint: SocketAddrV4) {
        self.worker_capabilities.remove(&endpoint);
        self.server_uris.lock().retain(|e| *e != endpoint);
        self.inflight.remove(&endpoint);
        self.worker_failures.remove(&endpoint);
        self.broadcast_sent.remove(&endpoint);
        self.connections.clear(&endpoint);
        // Cached partitions on the dead worker are gone — forget their locations so
        // the next job recomputes them instead of dispatching a doomed cache read.
        self.invalidate_worker_cache(endpoint);
        // State shards pinned to this worker are now unreachable in-memory.
        // The next MergeState batch for those shards falls back to modulo placement
        // and reloads from checkpoint (cold-shard recovery).
        self.invalidate_worker_state(endpoint);
        // Clear any stale shuffle-map outputs from this worker so failed
        // shuffle stages can be re-submitted on surviving workers.
        if let Some(tracker) = atomic_data::env::get_map_output_tracker() {
            let cleared = tracker.unregister_outputs_on_host(&endpoint.ip().to_string());
            if cleared > 0 {
                log::warn!(
                    "worker {endpoint} removed: invalidated {cleared} map output(s) for recompute"
                );
            }
        }
    }

    /// Dynamically add a new worker after the driver has started.
    ///
    /// Called by the HTTP `/register` route (or directly in tests) when a new
    /// worker announces itself. Safe to call concurrently with in-flight jobs.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::WorkerRejected`], as for [`register_worker`](Self::register_worker).
    pub fn dynamically_add_worker(
        &self,
        endpoint: SocketAddrV4,
        capabilities: WorkerCapabilities,
    ) -> LibResult<()> {
        log::info!(
            "dynamic worker registration: {endpoint} (max_tasks={})",
            capabilities.max_tasks
        );
        self.register_worker(endpoint, capabilities)
    }

    /// Round-robin pick of the next available worker endpoint.
    pub fn next_executor(&self) -> LibResult<SocketAddrV4> {
        let mut servers = self.server_uris.lock();
        let endpoint = servers.pop_front().ok_or_else(|| {
            SchedulerError::NoCompatibleWorker("no registered workers".to_string())
        })?;
        servers.push_back(endpoint);
        Ok(endpoint)
    }

    /// Capacity-aware worker selection: pick a worker where in-flight count < max_tasks.
    pub fn next_executor_with_capacity(&self) -> LibResult<SocketAddrV4> {
        let mut servers = self.server_uris.lock();
        let len = servers.len();
        if len == 0 {
            return Err(SchedulerError::NoCompatibleWorker(
                "no registered workers".to_string(),
            ));
        }
        for _ in 0..len {
            let endpoint = servers.pop_front().ok_or_else(|| {
                SchedulerError::NoCompatibleWorker("no registered workers".to_string())
            })?;
            servers.push_back(endpoint);
            let max_tasks = self
                .worker_capabilities
                .get(&endpoint)
                .as_deref()
                .map(|c| c.max_tasks)
                .unwrap_or(1);
            let inflight = self
                .inflight
                .get(&endpoint)
                .map(|c| c.load(Ordering::Relaxed))
                .unwrap_or(0);
            if max_tasks > 0 && (inflight as u16) < max_tasks {
                return Ok(endpoint);
            }
        }
        Err(SchedulerError::NoCompatibleWorker(
            "all workers are at capacity".to_string(),
        ))
    }

    /// Claim an in-flight slot, queueing until one frees up.
    ///
    /// `preferred` is a placement hint (a cache or state holder); it is honored while that
    /// worker is registered, queueing for its slot, and ignored once it is gone. Capacity
    /// is checked and claimed under the placement lock, so concurrent callers can never
    /// push a worker past its `max_tasks`.
    ///
    /// # Errors
    ///
    /// `NoCompatibleWorker` when no registered worker can ever take a task.
    pub(crate) async fn acquire_slot(
        &self,
        preferred: Option<SocketAddrV4>,
    ) -> LibResult<(SocketAddrV4, InflightGuard)> {
        loop {
            let freed = self.capacity_freed.notified();
            tokio::pin!(freed);
            // Register interest before checking, so a slot released in between is not missed.
            freed.as_mut().enable();
            match self.try_place(preferred) {
                Placement::Placed(endpoint, guard) => return Ok((endpoint, guard)),
                Placement::NoWorker => {
                    return Err(SchedulerError::NoCompatibleWorker(
                        "no registered workers".to_string(),
                    ));
                }
                Placement::Busy => {}
            }
            tokio::select! {
                () = freed => {}
                () = crate::dispatch_rt::sleep(Duration::from_millis(50)) => {}
            }
        }
    }

    fn try_place(&self, preferred: Option<SocketAddrV4>) -> Placement {
        let mut servers = self.server_uris.lock();
        let only = preferred.filter(|endpoint| servers.contains(endpoint));
        let mut any_capable = false;
        for _ in 0..servers.len() {
            let Some(endpoint) = servers.pop_front() else {
                break;
            };
            servers.push_back(endpoint);
            if only.is_some_and(|wanted| wanted != endpoint) {
                continue;
            }
            let max_tasks = self
                .worker_capabilities
                .get(&endpoint)
                .map(|c| c.max_tasks)
                .unwrap_or(1);
            if max_tasks == 0 {
                continue;
            }
            any_capable = true;
            let counter = Arc::clone(
                &*self
                    .inflight
                    .entry(endpoint)
                    .or_insert_with(|| Arc::new(AtomicI16::new(0))),
            );
            if super::inflight::try_claim(&servers, &*counter, max_tasks) {
                let guard = InflightGuard {
                    counter,
                    freed: Arc::clone(&self.capacity_freed),
                };
                return Placement::Placed(endpoint, guard);
            }
        }
        if any_capable {
            Placement::Busy
        } else {
            Placement::NoWorker
        }
    }

    /// Unified capability check. For regular steps, `cap` is the `task_name`.
    /// For shuffle steps, `cap` is `"shuffle:<shuffle_key>"`.
    ///
    /// An empty `cap` means the op (e.g. `EngineAction::Cache`) is handled by the
    /// scheduler/worker runtime directly and never looked up in `TASK_REGISTRY`,
    /// so it requires no capability. An empty `registered_ops` list means "accept
    /// all" for backwards compatibility with workers that predate capability
    /// advertising.
    pub(crate) fn worker_has_capability(&self, endpoint: &SocketAddrV4, cap: &str) -> bool {
        if cap.is_empty() {
            return true;
        }
        self.worker_capabilities
            .get(endpoint)
            .map(|c| c.registered_ops.is_empty() || c.registered_ops.iter().any(|o| o == cap))
            .unwrap_or(false)
    }

    /// Resolve the required capability string for a pipeline op.
    ///
    /// Regular steps use their `task_name`. `ShuffleMap` steps use `"shuffle:<key>"` where
    /// `<key>` is the stringify-based type key — the first field of the
    /// rkyv-encoded `ShuffleMapPayload`.
    pub(crate) fn required_capability(op: &Step) -> String {
        match &op.kind {
            StepKind::Engine(EngineAction::ShuffleMap { .. }) => {
                let key = decode_payload::<ShuffleMapPayload>(&op.payload)
                    .map_or_else(|_| "<invalid-payload>".to_string(), |p| p.type_id);
                format!("shuffle:{key}")
            }
            // The reduce handler is a registered task; the step's own name is only a label.
            StepKind::Engine(EngineAction::ShuffleReduce { reduce_key, .. }) => reduce_key.clone(),
            // The SQL stage handler is a registered task under a fixed key.
            StepKind::Engine(EngineAction::SqlStage) => SQL_STAGE_KEY.to_string(),
            _ => op.task_name.clone(),
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/support/pki.rs"]
mod pki;

#[cfg(test)]
mod probe_tests {
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::Arc;
    use std::time::Duration;

    use atomic_data::tls::{TlsContext, TlsFiles};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::super::worker_pool::WorkerProbe;
    use super::pki::LoopbackPki;

    const TIMEOUT: Duration = Duration::from_secs(5);

    fn context(files: &TlsFiles) -> Arc<TlsContext> {
        Arc::new(TlsContext::from_files(files).expect("tls context"))
    }

    /// Serves one status line per connection; over TLS when `tls` is set.
    async fn serve(tls: Option<Arc<TlsContext>>) -> SocketAddrV4 {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, peer)) = listener.accept().await else {
                    return;
                };
                let tls = tls.clone();
                tokio::spawn(async move {
                    const REPLY: &[u8] = b"HTTP/1.0 200 OK\r\n\r\n";
                    match tls {
                        Some(tls) => {
                            if let Ok(mut stream) = tls.accept(&peer.to_string(), stream).await {
                                let mut buf = [0_u8; 512];
                                let _ = stream.read(&mut buf).await;
                                let _ = stream.write_all(REPLY).await;
                                let _ = stream.shutdown().await;
                            }
                        }
                        None => {
                            let mut stream = stream;
                            let mut buf = [0_u8; 512];
                            let _ = stream.read(&mut buf).await;
                            let _ = stream.write_all(REPLY).await;
                        }
                    }
                });
            }
        });
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
    }

    #[tokio::test]
    async fn test_probe_tls_alive() {
        let pki = LoopbackPki::new();
        let addr = serve(Some(context(&pki.node("worker")))).await;
        let client = context(&pki.node("driver"));
        assert!(
            WorkerProbe::Tcp
                .is_alive(addr, TIMEOUT, Some(client.clone()))
                .await
        );
        let http = WorkerProbe::Http { port: addr.port() };
        assert!(http.is_alive(addr, TIMEOUT, Some(client)).await);
    }

    #[tokio::test]
    async fn test_probe_tls_plain() {
        let pki = LoopbackPki::new();
        let client = context(&pki.node("driver"));

        // A TLS driver does not count a plaintext listener as alive.
        let plain = serve(None).await;
        assert!(
            !WorkerProbe::Tcp
                .is_alive(plain, TIMEOUT, Some(client.clone()))
                .await
        );
        let secured = serve(Some(context(&pki.node("worker")))).await;
        assert!(
            WorkerProbe::Tcp
                .is_alive(secured, TIMEOUT, Some(client))
                .await
        );
    }

    #[tokio::test]
    async fn test_probe_foreign_ca() {
        let pki = LoopbackPki::new();
        let addr = serve(Some(context(&pki.node("worker")))).await;
        let other = LoopbackPki::new();
        let client = context(&other.node("driver"));
        assert!(!WorkerProbe::Tcp.is_alive(addr, TIMEOUT, Some(client)).await);
    }
}
