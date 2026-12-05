use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_data::distributed::{
    TRANSPORT_HEADER_LEN, TransportFrameKind, WireDecode, WorkerCapabilities,
    parse_transport_header, try_encode_transport_frame,
};
use atomic_data::tls::{TlsContext, TlsError, classify_io, looks_like_tls_record};
use atomic_scheduler::DistributedScheduler;
use uuid::Uuid;

use crate::env::Config;
use crate::error::{ComputeError, ComputeResult};
use crate::executor::{Executor, Signal};
use crate::{env, registry};
use atomic_scheduler::LocalScheduler;
use atomic_utils::clean_up_work_dir;

use super::Context;

impl Context {
    pub(super) fn set_cleanup_process(&self) {
        let address_map = self.address_map.clone();
        let work_dir = self.work_dir.clone();
        let spawned = env::Env::run_in_async_rt(|| {
            tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    log::info!("received termination signal, cleaning up");
                    Context::driver_clean_up_directives(&work_dir, &address_map);
                    std::process::exit(0);
                }
            });
        });
        if let Err(e) = spawned {
            log::warn!("termination cleanup handler not installed: {e}");
        }
    }

    pub(super) fn init_local_scheduler(config: Config) -> ComputeResult<Arc<Self>> {
        let job_id = Uuid::new_v4().to_string();
        let job_work_dir = config.work_dir.join(format!("ns-session-{}", job_id));
        std::fs::create_dir_all(&job_work_dir).map_err(ComputeError::OutputWrite)?;

        let _ = env_logger::try_init();
        atomic_data::cache::init_partition_cache();
        let spill_dir = job_work_dir.join("rdd-cache");
        std::fs::create_dir_all(&spill_dir).ok();
        atomic_data::env::set_cache_spill_dir(spill_dir);
        if let Some(port) = config.metrics_port {
            if let Err(e) = atomic_scheduler::metrics::init_metrics() {
                log::warn!("metrics disabled: {e}");
            }
            env::Env::run_in_async_rt(|| {
                atomic_scheduler::metrics::start_metrics_server(port);
            })?;
        }
        let config = Arc::new(config);
        if let Err(e) = env::init_shuffle_in_async_rt(&config) {
            log::warn!("shuffle service could not start (wide transforms will be local-only): {e}");
        }
        let local = Arc::new(
            LocalScheduler::new_with_coalesce(
                config.max_task_failures,
                config.coalesce_shuffle_threshold_bytes,
            )
            .with_job_timeout(config.job_timeout),
        );
        let scheduler = atomic_scheduler::Schedulers::Local(local.clone());

        let accumulator_store: super::AccumulatorStore = Arc::new(dashmap::DashMap::new());
        let sink_store = Arc::clone(&accumulator_store);
        local.set_accumulator_sink(Arc::new(move |deltas| {
            super::broadcast::merge_deltas_into(&sink_store, deltas);
        }));

        Ok(Arc::new(Context {
            config,
            scheduler,
            driver_scheduler: local,
            next_rdd_id: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            address_map: vec![SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)],
            distributed_driver: false,
            work_dir: job_work_dir,
            broadcast_store: Arc::new(dashmap::DashMap::new()),
            accumulator_store,
            allocator: None,
            scoped: false,
            active_shuffle_stages: Arc::new(dashmap::DashMap::new()),
        }))
    }

    /// Connect to all registered workers and return a distributed driver context.
    pub(super) fn init_distributed_driver(config: Config) -> ComputeResult<Arc<Self>> {
        let job_id = Uuid::new_v4().to_string();
        let job_work_dir = config.work_dir.join(format!("ns-session-{}", job_id));

        std::fs::create_dir_all(&job_work_dir).map_err(ComputeError::OutputWrite)?;
        let _ = env_logger::try_init();
        atomic_data::cache::init_partition_cache();

        let config = Arc::new(config);
        let tls = config.tls_context()?;

        if let Err(e) = env::init_shuffle_in_async_rt(&config) {
            log::warn!("shuffle service could not start: {e}");
        }

        let mut dist_sched = DistributedScheduler::new(config.max_task_failures)
            .with_driver_fingerprint(*registry::REGISTRY_FINGERPRINT)
            .with_max_task_failures(config.max_task_failures)
            .with_job_timeout(config.job_timeout)
            .with_allow_unversioned_workers(config.allow_unversioned_workers);
        if let Some(tls) = &tls {
            dist_sched = dist_sched.with_tls(Arc::clone(tls));
        }
        let scheduler = Arc::new(dist_sched);
        let mut address_map = Vec::new();
        let mut rejected = Vec::new();
        let mut tls_failure = None;

        for &endpoint in &config.workers {
            log::info!("connecting to worker at {}", endpoint);
            match Context::probe_worker(endpoint, tls.as_deref()) {
                Ok(capabilities) => {
                    log::info!(
                        "worker {} ready (max_tasks={})",
                        capabilities.worker_id,
                        capabilities.max_tasks,
                    );
                    match scheduler.register_worker(endpoint, capabilities) {
                        Ok(()) => address_map.push(endpoint),
                        Err(e) => {
                            log::error!("{e}");
                            rejected.push(e.to_string());
                        }
                    }
                }
                Err(e) => {
                    log::warn!(
                        "worker {} unreachable during handshake, skipping: {}",
                        endpoint,
                        e
                    );
                    if let ComputeError::Tls(tls_error) = e {
                        tls_failure.get_or_insert(tls_error);
                    }
                }
            }
        }

        // The Kubernetes allocator starts with no standing workers and provisions
        // dedicated pods per job, so an empty pool is valid in that mode only.
        if address_map.is_empty() && config.allocator != crate::env::AllocatorKind::Kube {
            // A TLS mismatch is a configuration error, not an absent worker: say so.
            if let Some(tls_error) = tls_failure {
                return Err(tls_error.into());
            }
            let detail = if rejected.is_empty() {
                "no reachable workers found".to_string()
            } else {
                format!(
                    "every reachable worker was rejected: {}",
                    rejected.join("; ")
                )
            };
            return Err(ComputeError::WorkerHandshake(detail));
        }

        env::Env::run_in_async_rt(|| {
            scheduler.start_heartbeat(config.heartbeat_interval_secs, config.heartbeat_timeout_ms);
        })?;

        if let Some((host, port)) = config.worker_dns.clone() {
            let interval = config.heartbeat_interval_secs.max(10);
            let disc_sched = Arc::clone(&scheduler);
            let disc_tls = tls.clone();
            env::Env::run_in_async_rt(move || {
                Context::start_worker_discovery(disc_sched, disc_tls, host, port, interval);
            })?;
        }

        if let Some(port) = config.register_port {
            env::Env::run_in_async_rt(|| {
                atomic_scheduler::start_register_server(port, Arc::clone(&scheduler));
            })?;
            log::info!("worker registration endpoint started on port {port}");
        }

        let driver_scheduler = Arc::new(
            LocalScheduler::new_with_coalesce(
                config.max_task_failures,
                config.coalesce_shuffle_threshold_bytes,
            )
            .with_job_timeout(config.job_timeout),
        );
        let active_shuffle_stages: super::ActiveShuffleStages = Arc::new(dashmap::DashMap::new());
        Context::install_map_output_recovery(
            &driver_scheduler,
            Arc::clone(&scheduler),
            Arc::clone(&active_shuffle_stages),
        );

        let accumulator_store: super::AccumulatorStore = Arc::new(dashmap::DashMap::new());
        let sink_store = Arc::clone(&accumulator_store);
        scheduler.set_accumulator_sink(Arc::new(move |deltas| {
            super::broadcast::merge_deltas_into(&sink_store, deltas);
        }));
        let scheduler = atomic_scheduler::Schedulers::Distributed(scheduler);

        let allocator = Context::build_allocator(&config, &address_map);

        Ok(Arc::new(Context {
            config,
            scheduler,
            driver_scheduler,
            next_rdd_id: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            address_map,
            distributed_driver: true,
            work_dir: job_work_dir,
            broadcast_store: Arc::new(dashmap::DashMap::new()),
            accumulator_store,
            allocator: Some(allocator),
            scoped: false,
            active_shuffle_stages,
        }))
    }

    /// Select the worker allocator for `Context::with_workers` from `config`.
    /// `Static` scopes jobs over the existing pool; `Kube` provisions dedicated pods.
    fn build_allocator(
        config: &Config,
        address_map: &[SocketAddrV4],
    ) -> Arc<dyn atomic_scheduler::WorkerAllocator> {
        match config.allocator {
            crate::env::AllocatorKind::Kube => Context::build_kube_allocator(config, address_map),
            crate::env::AllocatorKind::Static => {
                Arc::new(atomic_scheduler::StaticAllocator::new(address_map.to_vec()))
            }
        }
    }

    crate::cfg_k8s! {
        fn build_kube_allocator(
            config: &Config,
            _address_map: &[SocketAddrV4],
        ) -> Arc<dyn atomic_scheduler::WorkerAllocator> {
            // Driver pod identity (downward API) becomes the OwnerReference on worker
            // pods so Kubernetes garbage-collects them if the driver dies.
            let owner = match (std::env::var("POD_NAME"), std::env::var("POD_UID")) {
                (Ok(name), Ok(uid)) => Some(atomic_k8s::DriverOwner { name, uid }),
                _ => None,
            };
            let kube_config = atomic_k8s::KubeConfig {
                namespace: config.kube.namespace.clone(),
                worker_image: config.kube.worker_image.clone(),
                service_account: config.kube.service_account.clone(),
                task_port: config.kube.task_port,
                ready_timeout: Duration::from_secs(config.kube.ready_timeout_secs),
                command: config.kube.command.clone(),
                owner,
            };
            Arc::new(atomic_k8s::KubeWorkerAllocator::new(kube_config))
        }
    } // cfg_k8s!

    crate::cfg_not_k8s! {
        fn build_kube_allocator(
            _config: &Config,
            address_map: &[SocketAddrV4],
        ) -> Arc<dyn atomic_scheduler::WorkerAllocator> {
            log::error!(
                "Config requested the Kubernetes allocator but this binary was built without the \
                `k8s` feature; falling back to the static worker pool"
            );
            Arc::new(atomic_scheduler::StaticAllocator::new(address_map.to_vec()))
        }
    } // cfg_not_k8s!

    pub(super) fn worker_clean_up_directives(
        run_result: ComputeResult<Signal>,
        work_dir: PathBuf,
    ) -> ! {
        clean_up_work_dir(&work_dir, true);
        match run_result {
            Err(err) => {
                log::error!("executor failed with error: {}", err);
                std::process::exit(1);
            }
            Ok(value) => {
                log::info!("executor closed gracefully with signal: {:?}", value);
                std::process::exit(0);
            }
        }
    }

    pub(crate) fn driver_clean_up_directives(
        work_dir: &std::path::Path,
        _executors: &[SocketAddrV4],
    ) {
        clean_up_work_dir(work_dir, true);
    }

    /// Periodically re-resolve `host:port` and register any endpoints that have appeared.
    pub(super) fn start_worker_discovery(
        scheduler: Arc<DistributedScheduler>,
        tls: Option<Arc<TlsContext>>,
        host: String,
        port: u16,
        interval_secs: u64,
    ) {
        tokio::spawn(async move {
            let interval = Duration::from_secs(interval_secs);
            loop {
                tokio::time::sleep(interval).await;
                let resolved = crate::app::resolve_worker_dns(&host, port);
                for endpoint in resolved {
                    if scheduler.is_worker_registered(&endpoint) {
                        continue;
                    }
                    let probe_tls = tls.clone();
                    let caps = tokio::task::spawn_blocking(move || {
                        Context::probe_worker(endpoint, probe_tls.as_deref())
                    })
                    .await;
                    match caps {
                        Ok(Ok(capabilities)) => {
                            log::info!("discovery: new worker {endpoint} via DNS {host}:{port}");
                            if let Err(e) = scheduler.dynamically_add_worker(endpoint, capabilities)
                            {
                                log::error!("discovery: {e}");
                            }
                        }
                        Ok(Err(e)) => {
                            log::debug!("discovery: {endpoint} not ready yet: {e}");
                        }
                        Err(e) => log::warn!("discovery: handshake task panicked: {e}"),
                    }
                }
            }
        });
    }

    /// Handshake with a worker: send a `WorkerCapabilities` request frame and decode the
    /// response. Retries for up to 10 seconds on transient failures.
    ///
    /// With `tls` the connection is mutual TLS and the worker must present a certificate
    /// the cluster CA signed; a worker that does not speak TLS fails with
    /// [`ComputeError::Tls`]. Without `tls` a worker that requires TLS fails the same way.
    /// Nothing but the handshake is sent before the peer is verified, so no task and no
    /// cluster token reaches a peer that failed it.
    pub fn probe_worker(
        endpoint: SocketAddrV4,
        tls: Option<&TlsContext>,
    ) -> ComputeResult<WorkerCapabilities> {
        let mut frame = Vec::new();
        if let Some(token) = atomic_data::env::get_auth_token() {
            frame.extend_from_slice(&try_encode_transport_frame(
                TransportFrameKind::Auth,
                token.as_bytes(),
            )?);
        }
        frame.extend_from_slice(&try_encode_transport_frame(
            TransportFrameKind::WorkerCapabilities,
            &[],
        )?);
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut last_err = None;

        while Instant::now() < deadline {
            let connected = match tls {
                Some(tls) => {
                    match tls.connect_blocking(
                        &endpoint.ip().to_string(),
                        SocketAddr::V4(endpoint),
                        PROBE_IO_TIMEOUT,
                    ) {
                        Ok(mut stream) => {
                            return Self::exchange(&mut stream, &frame, endpoint)
                                .map_err(|e| tls_probe_error(endpoint, e));
                        }
                        Err(TlsError::Connect { source, .. }) => Err(source),
                        Err(other) => return Err(other.into()),
                    }
                }
                None => TcpStream::connect_timeout(&SocketAddr::V4(endpoint), PROBE_IO_TIMEOUT),
            };
            match connected {
                Ok(mut stream) => {
                    stream
                        .set_read_timeout(Some(PROBE_IO_TIMEOUT))
                        .and_then(|()| stream.set_write_timeout(Some(PROBE_IO_TIMEOUT)))
                        .map_err(ComputeError::OutputWrite)?;
                    stream
                        .write_all(&frame)
                        .map_err(ComputeError::OutputWrite)?;
                    Self::refuse_tls_reply(&stream, endpoint)?;
                    return Self::read_capabilities(&mut stream, endpoint);
                }
                Err(err) => {
                    if err.kind() == std::io::ErrorKind::ConnectionRefused {
                        return Err(ComputeError::WorkerHandshake(format!(
                            "worker {} refused connection ({})",
                            endpoint, err
                        )));
                    }
                    last_err = Some(err.to_string());
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }

        Err(ComputeError::WorkerHandshake(format!(
            "timed out waiting for worker {} ({})",
            endpoint,
            last_err.unwrap_or_else(|| "no response".to_string())
        )))
    }

    fn exchange<S: Read + Write>(
        stream: &mut S,
        frame: &[u8],
        endpoint: SocketAddrV4,
    ) -> ComputeResult<WorkerCapabilities> {
        stream.write_all(frame).map_err(ComputeError::OutputWrite)?;
        stream.flush().map_err(ComputeError::OutputWrite)?;
        Self::read_capabilities(stream, endpoint)
    }

    /// A plaintext driver that reaches a TLS-only worker gets a TLS alert back instead of a
    /// transport frame.
    fn refuse_tls_reply(stream: &TcpStream, endpoint: SocketAddrV4) -> ComputeResult<()> {
        let mut head = [0_u8; 3];
        for _ in 0..20 {
            let n = stream.peek(&mut head).map_err(ComputeError::InputRead)?;
            if n >= head.len() {
                if looks_like_tls_record(&head) {
                    return Err(TlsError::PeerRequiresTls {
                        peer: endpoint.to_string(),
                    }
                    .into());
                }
                return Ok(());
            }
            if n == 0 {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    fn read_capabilities<R: Read>(
        stream: &mut R,
        endpoint: SocketAddrV4,
    ) -> ComputeResult<WorkerCapabilities> {
        let mut header = [0_u8; TRANSPORT_HEADER_LEN];
        stream
            .read_exact(&mut header)
            .map_err(ComputeError::InputRead)?;
        let (kind, payload_len) = parse_transport_header(&header)
            .map_err(|err| ComputeError::InvalidTransportFrame(err.to_string()))?;
        if kind != TransportFrameKind::WorkerCapabilities {
            return Err(ComputeError::WorkerHandshake(format!(
                "unexpected worker {endpoint} response frame: {:?}",
                kind
            )));
        }

        // Read incrementally so a peer that claims a large length cannot make
        // us allocate it up front.
        let mut payload = Vec::new();
        stream
            .take(payload_len as u64)
            .read_to_end(&mut payload)
            .map_err(ComputeError::InputRead)?;
        if payload.len() != payload_len {
            return Err(ComputeError::WorkerHandshake(format!(
                "worker handshake truncated: expected {payload_len} bytes, got {}",
                payload.len()
            )));
        }
        WorkerCapabilities::decode_wire(&payload)
            .map_err(|err| ComputeError::WorkerHandshake(err.to_string()))
    }

    /// Send a graceful-shutdown signal to every registered worker, over TLS when this
    /// process has a TLS identity.
    #[allow(dead_code)]
    pub(crate) fn drop_executors(address_map: &[SocketAddrV4], tls: Option<&TlsContext>) {
        use log::error;
        for socket_addr in address_map {
            log::debug!(
                "dropping executor {}:{}",
                socket_addr.ip(),
                socket_addr.port()
            );
            let envelope = crate::executor::SignalEnvelope {
                token: atomic_data::env::get_auth_token(),
                signal: Signal::ShutDownGracefully,
            };
            match serde_json::to_vec(&envelope) {
                Err(e) => error!("Failed to serialise shutdown signal: {}", e),
                Ok(json) => {
                    let signal_addr = SocketAddrV4::new(*socket_addr.ip(), socket_addr.port() + 10);
                    let mut signal = (json.len() as u32).to_le_bytes().to_vec();
                    signal.extend_from_slice(&json);
                    if let Err(e) = Self::send_signal(signal_addr, &signal, tls) {
                        error!("Failed to stop the executor at {signal_addr}: {e}");
                    }
                }
            }
        }
    }

    fn send_signal(
        addr: SocketAddrV4,
        signal: &[u8],
        tls: Option<&TlsContext>,
    ) -> ComputeResult<()> {
        match tls {
            Some(tls) => {
                let mut stream = tls.connect_blocking(
                    &addr.ip().to_string(),
                    SocketAddr::V4(addr),
                    PROBE_IO_TIMEOUT,
                )?;
                stream
                    .write_all(signal)
                    .map_err(ComputeError::OutputWrite)?;
                stream.flush().map_err(ComputeError::OutputWrite)
            }
            None => {
                let mut stream =
                    TcpStream::connect_timeout(&SocketAddr::V4(addr), PROBE_IO_TIMEOUT)
                        .map_err(ComputeError::OutputWrite)?;
                stream.write_all(signal).map_err(ComputeError::OutputWrite)
            }
        }
    }
}

/// Connect and read timeout for the driver's synchronous worker handshake.
const PROBE_IO_TIMEOUT: Duration = Duration::from_secs(10);

/// An I/O failure on the TLS handshake exchange that is really a TLS failure (the worker
/// sent an alert, for instance rejecting this driver's certificate) is reported as one.
fn tls_probe_error(endpoint: SocketAddrV4, err: ComputeError) -> ComputeError {
    match &err {
        ComputeError::InputRead(io) | ComputeError::OutputWrite(io) => {
            classify_io(&endpoint.to_string(), io).map_or(err, ComputeError::Tls)
        }
        _ => err,
    }
}

/// Start the worker process.
///
/// Initialises the shuffle service from `config`, then enters the TCP
/// task-executor loop. This function **never returns** — it terminates the
/// process when the executor shuts down.
pub fn start_worker(config: Config) -> ! {
    let work_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_default();

    let _ = env_logger::try_init();

    if let Err(e) = env::init_shuffle_in_async_rt(&config) {
        log::warn!("shuffle service could not start on worker: {e}");
    }

    #[cfg(feature = "js")]
    warmup_js();

    let result = config
        .validate()
        .map_err(ComputeError::from)
        .and_then(|()| {
            config
                .worker
                .as_ref()
                .map(|w| (w.port, w.max_concurrent_tasks))
                .ok_or(ComputeError::GetOrCreateConfig(
                    "start_worker called without a WorkerConfig — use Config::worker(ip, port)",
                ))
        })
        .and_then(|(port, max_tasks)| {
            let mut executor = Executor::new(port, max_tasks);
            if let Some(tls) = config.tls_context()? {
                executor = executor.with_tls(tls);
            }
            Arc::new(executor).worker()
        });

    Context::worker_clean_up_directives(result, work_dir)
}

crate::cfg_js! {
    fn warmup_js() {
        let n = num_cpus::get().max(1);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let handles: Vec<_> = (0..n)
                .map(|_| {
                    handle
                        .spawn_blocking(|| crate::runtimes::js::JsDispatcher::with_runtime(|_| {}))
                })
                .collect();
            for h in handles {
                let _ = tokio::task::block_in_place(|| handle.block_on(h));
            }
            log::info!("JS V8 runtime warmed up on {n} blocking threads");
        } else {
            log::debug!("JS V8 warmup skipped: no tokio runtime available");
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/support/pki.rs"]
mod pki;

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::time::Duration;

    use super::*;

    /// A task port whose signal port (`port + 10`) is also free.
    fn free_port() -> u16 {
        loop {
            let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
            let port = probe.local_addr().expect("addr").port();
            drop(probe);
            if port < u16::MAX - 10 && TcpListener::bind((Ipv4Addr::LOCALHOST, port + 10)).is_ok() {
                return port;
            }
        }
    }

    #[test]
    fn test_stop_signals_tls() {
        let pki = super::pki::LoopbackPki::new();
        let tls = Arc::new(TlsContext::from_files(&pki.node("worker")).expect("worker TLS"));
        let port = free_port();
        let executor = Arc::new(Executor::new(port, 2).with_tls(tls));
        let handle = std::thread::spawn(move || executor.worker());
        let signal = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port + 10);
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(signal).is_err() {
            assert!(Instant::now() < deadline, "worker never started");
            std::thread::sleep(Duration::from_millis(20));
        }

        // A driver without TLS cannot stop a TLS worker.
        Context::drop_executors(&[SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)], None);
        std::thread::sleep(Duration::from_millis(500));
        assert!(!handle.is_finished());

        let driver = TlsContext::from_files(&pki.node("driver")).expect("driver TLS");
        Context::drop_executors(
            &[SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)],
            Some(&driver),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while !handle.is_finished() {
            assert!(Instant::now() < deadline, "worker did not stop");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
