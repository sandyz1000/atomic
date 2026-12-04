use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::time::Duration;

pub use atomic_scheduler::distributed::DEFAULT_MAX_TASK_FAILURES;

mod log_config;
mod runtime;

pub use log_config::*;
pub use runtime::*;

/// Default bound (ms) for `Context::stop()` to wait for in-flight distributed
/// tasks to drain before proceeding with shutdown.
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 30_000;

/// Env var namespace shared by [`Config::from_env`] and [`allocator_from_env`].
const PREFIX: &str = "ATOMIC_";

/// Read `ATOMIC_<suffix>` and parse it as `T`, yielding `None` when the variable
/// is unset or unparseable.
fn env_opt<T: std::str::FromStr>(suffix: &str) -> Option<T> {
    std::env::var(format!("{PREFIX}{suffix}"))
        .ok()
        .and_then(|s| s.parse().ok())
}

/// The `ATOMIC_TLS_*` settings, read the same way by every `Config` constructor.
#[derive(Debug, Default, PartialEq, Eq)]
struct TlsEnv {
    ca_cert: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    server_name: Option<String>,
}

impl TlsEnv {
    fn read() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let get = |suffix: &str| {
            lookup(&format!("{PREFIX}{suffix}")).filter(|value| !value.trim().is_empty())
        };
        Self {
            ca_cert: get("TLS_CA_CERT").map(PathBuf::from),
            cert: get("TLS_CERT").map(PathBuf::from),
            key: get("TLS_KEY").map(PathBuf::from),
            server_name: get("TLS_SERVER_NAME"),
        }
    }
}

/// Read `ATOMIC_<suffix>` as a flag: `1` or `true` (any case) enable it, anything else
/// (including unset) leaves it off.
fn env_flag(suffix: &str) -> bool {
    std::env::var(format!("{PREFIX}{suffix}"))
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"))
        .unwrap_or(false)
}

/// Configuration for a worker process.
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub port: u16,
    pub max_concurrent_tasks: u16,
}

impl WorkerConfig {
    pub fn new(port: u16) -> Self {
        WorkerConfig {
            port,
            max_concurrent_tasks: num_cpus::get().max(1) as u16,
        }
    }
}

/// How the driver obtains workers for a job run via [`Context::with_workers`].
///
/// [`Static`](AllocatorKind::Static) scopes jobs over the existing, already-running
/// worker pool. [`Kube`](AllocatorKind::Kube) creates dedicated pods per job via the
/// Kubernetes API (requires the `k8s` feature).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllocatorKind {
    #[default]
    Static,
    Kube,
}

/// Settings for the Kubernetes worker allocator. Used only when
/// [`Config::allocator`] is [`AllocatorKind::Kube`].
#[derive(Debug, Clone)]
pub struct KubeAllocatorConfig {
    /// Namespace the driver creates worker pods in.
    pub namespace: String,
    /// Container image for worker pods (typically the same image as the driver).
    pub worker_image: String,
    /// Service account bound to worker pods. `None` uses the namespace default.
    pub service_account: Option<String>,
    /// TCP port the worker listens on for task envelopes.
    pub task_port: u16,
    /// How long to wait for a worker pod to become `Running`+`Ready` before failing.
    pub ready_timeout_secs: u64,
    /// Container entrypoint override; empty uses the image's own entrypoint. The
    /// worker flags (`--worker --port <task_port>`) are always appended as args.
    pub command: Vec<String>,
}

impl Default for KubeAllocatorConfig {
    fn default() -> Self {
        Self {
            namespace: "default".to_string(),
            worker_image: String::new(),
            service_account: None,
            task_port: 10001,
            ready_timeout_secs: 120,
            command: Vec::new(),
        }
    }
}

/// Runtime configuration for a driver or worker process.
///
/// Build this at the program entry point — using [`Config::local`],
/// [`Config::distributed_driver`], or [`Config::worker`] — and pass it to
/// [`Context::new_with_config`] or [`start_worker`].
///
/// This replaces the global `OnceCell<Configuration>` pattern: configuration is
/// loaded once, up front, and flows through the program rather than being read
/// from environment variables on demand.
#[derive(Clone, Debug)]
pub struct Config {
    /// IP address of this host (used by shuffle server and worker registration).
    pub local_ip: Ipv4Addr,
    /// Directory for temporary job / shuffle files.
    pub work_dir: PathBuf,
    /// Deployment mode.
    pub mode: DeploymentMode,
    /// Port for the shuffle HTTP server (None = OS-assigned).
    pub shuffle_port: Option<u16>,
    /// Remote worker addresses (distributed-driver only).
    pub workers: Vec<SocketAddrV4>,
    /// `(host, port)` of a DNS name to periodically re-resolve for live worker
    /// discovery (e.g. a Kubernetes headless Service). When `Some`, the driver
    /// re-resolves it every `heartbeat_interval_secs` and registers any newly
    /// appeared endpoints via `dynamically_add_worker`. `None` (default) means
    /// the worker set is fixed at startup. Set by `AtomicApp` from
    /// `--workers dns:<host>:<port>`.
    pub worker_dns: Option<(String, u16)>,
    /// Worker-specific settings; `Some` only for worker processes.
    pub worker: Option<WorkerConfig>,
    /// Logging configuration.
    pub log: LogConfig,
    /// When `Some(bytes)`, shuffle buckets that would push in-memory usage above this threshold
    /// are spilled to disk.  `None` keeps all shuffle data in memory (default).
    pub shuffle_spill_threshold: Option<usize>,
    /// TCP port for the Prometheus `/metrics` HTTP endpoint on the driver.
    /// `None` (default) disables the metrics server.
    pub metrics_port: Option<u16>,
    /// Adaptive shuffle coalescing threshold (bytes).  After the shuffle-map stage
    /// completes, reduce partitions whose total byte content is smaller than
    /// `coalesce_shuffle_threshold_bytes / original_num_partitions` are merged with
    /// adjacent partitions.  `0` (default) disables coalescing.
    pub coalesce_shuffle_threshold_bytes: u64,
    /// How often (in seconds) the driver sends a heartbeat probe to each worker.
    /// `0` (default) disables proactive heartbeating; failures are still detected
    /// reactively via TCP errors during task dispatch.
    pub heartbeat_interval_secs: u64,
    /// Per-probe timeout in milliseconds for the heartbeat HTTP GET `/health` call.
    /// Only used when `heartbeat_interval_secs > 0`.  Default: 2000 ms.
    pub heartbeat_timeout_ms: u64,
    /// Path to the cluster CA certificate (PEM) used for mutual TLS.
    ///
    /// The three `tls_*` paths are one setting: all set enables mutual TLS on every
    /// connection of this process (task port, signal port, shuffle HTTP, map-output tracker,
    /// worker registration, and every connection this process dials); all unset leaves the
    /// cluster plaintext; a partial set is rejected by [`Config::validate`]. Every
    /// constructor ([`Config::local`], [`Config::distributed_driver`], [`Config::worker`],
    /// [`Config::from_env`]) reads `ATOMIC_TLS_CA_CERT`, `ATOMIC_TLS_CERT` and `ATOMIC_TLS_KEY`
    /// (an empty value counts as unset). Precedence, highest first: a field assigned after
    /// construction (or the matching `--tls-*` flag of `atomic-worker`), then the
    /// environment variable, then off.
    pub tls_ca_cert: Option<std::path::PathBuf>,
    /// Path to this process's TLS certificate chain (PEM). It must be valid for both server
    /// and client use, because every process both listens and dials.
    pub tls_cert: Option<std::path::PathBuf>,
    /// Path to this process's TLS private key (PEM).
    pub tls_key: Option<std::path::PathBuf>,
    /// Shared DNS name every node certificate carries as a subject alternative name. When
    /// set, clients verify server certificates against this name instead of the IP address
    /// or host name they dialled; useful where addresses are not known when certificates
    /// are issued (Kubernetes pods). Requires the three `tls_*` paths. Env var:
    /// `ATOMIC_TLS_SERVER_NAME`. `None` (default) verifies the dialled address.
    pub tls_server_name: Option<String>,
    /// Shared cluster auth token. When set, worker TCP connections must open with a
    /// matching `Auth` frame and shuffle/registration HTTP requests must carry
    /// `Authorization: Bearer <token>`. Must be identical on the driver and every
    /// worker. `None` (default) disables authentication — only safe on a trusted
    /// network. Env var: `ATOMIC_AUTH_TOKEN`.
    pub auth_token: Option<String>,
    /// TCP port for the worker self-registration HTTP endpoint (`POST /register`).
    /// When set, the driver starts an HTTP listener; workers can POST a
    /// `RegisterRequest` JSON body to dynamically join the cluster at runtime.
    /// `None` (default) disables the registration endpoint.
    /// Env var: `ATOMIC_REGISTER_PORT`.
    pub register_port: Option<u16>,
    /// Reduce-partition count at or above which shuffle writes use the consolidated
    /// (sort-shuffle) layout — one DATA blob + offset INDEX per map task instead of one
    /// bucket per reduce partition. `None` (default) falls back to the
    /// `ATOMIC_SORT_SHUFFLE_THRESHOLD` env var, otherwise 200.
    pub sort_shuffle_threshold: Option<usize>,
    /// Bounded wait (ms) for in-flight distributed tasks to finish when
    /// `Context::stop()` is called. Default: 30000 (30s). The shutdown proceeds
    /// after the timeout regardless — workers are long-running daemons and an
    /// abandoned task is simply recomputed on the next job.
    pub drain_timeout_ms: u64,
    /// How [`Context::with_workers`] provisions workers. Default
    /// [`AllocatorKind::Static`] (scope over the existing pool).
    /// Env var: `ATOMIC_ALLOCATOR` (`static` | `kube`).
    pub allocator: AllocatorKind,
    /// Kubernetes allocator settings; consulted only when `allocator == Kube`.
    pub kube: KubeAllocatorConfig,
    /// Failures one `(stage, partition)` may accumulate, across stage resubmits, before
    /// the job fails with a typed error. Default [`DEFAULT_MAX_TASK_FAILURES`].
    /// Env var: `ATOMIC_MAX_TASK_FAILURES`.
    pub max_task_failures: usize,
    /// Wall-clock budget for one job, covering queueing, dispatch retries and stage
    /// resubmits. `None` (default) leaves a job bounded only by the per-task limits.
    /// Env var: `ATOMIC_JOB_TIMEOUT_SECS` (`0` or unset disables it).
    pub job_timeout: Option<Duration>,
    /// Accept workers that report registry fingerprint 0 (an old binary with no version
    /// information). Default `false`: such workers are refused, like any worker whose
    /// fingerprint differs from the driver's. Env var: `ATOMIC_ALLOW_UNVERSIONED_WORKERS`.
    pub allow_unversioned_workers: bool,
    /// Run Python and JavaScript steps on this worker. Default `false`: such steps fail with a
    /// typed error. Even when `true`, a non-empty `auth_token` is required. Limits come from
    /// `ATOMIC_CODE_TIMEOUT_SECS`, `ATOMIC_CODE_HEAP_MB`, `ATOMIC_CODE_MAX_OUTPUT_MB` and
    /// `ATOMIC_CODE_MAX_SOURCE_BYTES`. Env var: `ATOMIC_ALLOW_CODE_SHIPPING` (`1` or `true`).
    pub allow_code_shipping: bool,
}

/// Errors raised by [`Config::validate`].
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("worker config requires a non-zero listening port")]
    ZeroWorkerPort,

    #[error(
        "distributed driver requires at least one worker (`workers`) or \
         a `worker_dns` discovery target"
    )]
    NoWorkers,

    #[error("TLS requires tls_ca_cert, tls_cert, and tls_key together; only {0} set")]
    PartialTls(String),

    #[error("{name} does not exist or is not a file: {path}")]
    TlsFileMissing { name: String, path: String },

    #[error("tls_server_name requires tls_ca_cert, tls_cert, and tls_key")]
    TlsServerNameWithoutTls,

    #[error(transparent)]
    Tls(#[from] atomic_data::tls::TlsError),

    #[error("{0} must not be 0")]
    ZeroPort(String),

    #[error("max_task_failures must not be 0")]
    ZeroTaskFailures,

    #[error("ATOMIC_LOCAL_IP is required in distributed mode")]
    MissingLocalIp,

    #[error("ATOMIC_SLAVE_PORT is required for worker processes")]
    MissingSlavePort,
}

/// Read `ATOMIC_ALLOCATOR`/`ATOMIC_K8S_*` from the environment. Shared by
/// [`Config::from_env`] and [`crate::app::AtomicApp::build`] — the latter otherwise has no
/// path to `AllocatorKind::Kube` since it builds its `Config` via [`Config::local`] /
/// [`Config::distributed_driver`], not `from_env`.
pub(crate) fn allocator_from_env() -> (AllocatorKind, KubeAllocatorConfig) {
    let allocator = std::env::var(format!("{PREFIX}ALLOCATOR"))
        .ok()
        .and_then(|s| {
            serde_json::from_str::<AllocatorKind>(&format!("\"{}\"", s.to_lowercase())).ok()
        })
        .unwrap_or_default();

    let kube = KubeAllocatorConfig {
        namespace: std::env::var(format!("{PREFIX}K8S_NAMESPACE"))
            .unwrap_or_else(|_| "default".to_string()),
        worker_image: std::env::var(format!("{PREFIX}K8S_WORKER_IMAGE")).unwrap_or_default(),
        service_account: std::env::var(format!("{PREFIX}K8S_SERVICE_ACCOUNT")).ok(),
        task_port: std::env::var(format!("{PREFIX}K8S_TASK_PORT"))
            .ok()
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(10001),
        ready_timeout_secs: std::env::var(format!("{PREFIX}K8S_READY_TIMEOUT_SECS"))
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(120),
        command: Vec::new(),
    };

    (allocator, kube)
}

impl Config {
    /// Local-mode driver: all tasks run in-process on the driver.
    pub fn local() -> Self {
        let tls = TlsEnv::read();
        Config {
            local_ip: Ipv4Addr::LOCALHOST,
            work_dir: std::env::temp_dir(),
            mode: DeploymentMode::Local,
            shuffle_port: env_opt::<u16>("SHUFFLE_SERVICE_PORT"),
            workers: vec![],
            worker_dns: None,
            worker: None,
            log: LogConfig::default(),
            shuffle_spill_threshold: None,
            metrics_port: None,
            coalesce_shuffle_threshold_bytes: 0,
            heartbeat_interval_secs: 0,
            heartbeat_timeout_ms: 2000,
            tls_ca_cert: tls.ca_cert,
            tls_cert: tls.cert,
            tls_key: tls.key,
            tls_server_name: tls.server_name,
            auth_token: std::env::var(format!("{PREFIX}AUTH_TOKEN")).ok(),
            register_port: None,
            sort_shuffle_threshold: None,
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            allocator: AllocatorKind::Static,
            kube: KubeAllocatorConfig::default(),
            max_task_failures: DEFAULT_MAX_TASK_FAILURES,
            job_timeout: None,
            allow_unversioned_workers: false,
            allow_code_shipping: env_flag("ALLOW_CODE_SHIPPING"),
        }
    }

    /// Distributed-mode driver: dispatches tasks to the given workers.
    pub fn distributed_driver(local_ip: Ipv4Addr, workers: Vec<SocketAddrV4>) -> Self {
        let tls = TlsEnv::read();
        Config {
            local_ip,
            work_dir: std::env::temp_dir(),
            mode: DeploymentMode::Distributed,
            shuffle_port: env_opt::<u16>("SHUFFLE_SERVICE_PORT"),
            workers,
            worker_dns: None,
            worker: None,
            log: LogConfig::default(),
            shuffle_spill_threshold: None,
            metrics_port: None,
            coalesce_shuffle_threshold_bytes: 0,
            heartbeat_interval_secs: 0,
            heartbeat_timeout_ms: 2000,
            tls_ca_cert: tls.ca_cert,
            tls_cert: tls.cert,
            tls_key: tls.key,
            tls_server_name: tls.server_name,
            auth_token: std::env::var(format!("{PREFIX}AUTH_TOKEN")).ok(),
            register_port: None,
            sort_shuffle_threshold: None,
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            allocator: AllocatorKind::Static,
            kube: KubeAllocatorConfig::default(),
            max_task_failures: DEFAULT_MAX_TASK_FAILURES,
            job_timeout: None,
            allow_unversioned_workers: false,
            allow_code_shipping: env_flag("ALLOW_CODE_SHIPPING"),
        }
    }

    /// Distributed-mode worker: listens for tasks on the given port.
    pub fn worker(local_ip: Ipv4Addr, port: u16) -> Self {
        let tls = TlsEnv::read();
        Config {
            local_ip,
            work_dir: std::env::temp_dir(),
            mode: DeploymentMode::Distributed,
            shuffle_port: env_opt::<u16>("SHUFFLE_SERVICE_PORT"),
            workers: vec![],
            worker_dns: None,
            worker: Some(WorkerConfig::new(port)),
            log: LogConfig::default(),
            shuffle_spill_threshold: None,
            metrics_port: None,
            coalesce_shuffle_threshold_bytes: 0,
            heartbeat_interval_secs: 0,
            heartbeat_timeout_ms: 2000,
            tls_ca_cert: tls.ca_cert,
            tls_cert: tls.cert,
            tls_key: tls.key,
            tls_server_name: tls.server_name,
            auth_token: std::env::var(format!("{PREFIX}AUTH_TOKEN")).ok(),
            register_port: None,
            sort_shuffle_threshold: None,
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            allocator: AllocatorKind::Static,
            kube: KubeAllocatorConfig::default(),
            max_task_failures: DEFAULT_MAX_TASK_FAILURES,
            job_timeout: None,
            allow_unversioned_workers: false,
            allow_code_shipping: env_flag("ALLOW_CODE_SHIPPING"),
        }
    }

    /// Load configuration from environment variables.
    ///
    /// Use this when you cannot explicitly construct `Config` at the entry point
    /// (e.g. Python/JS bindings, legacy code). Prefers explicit constructors for
    /// new Rust programs.
    pub fn from_env() -> Result<Self, ConfigError> {
        let _ = dotenvy::dotenv();

        let mode = std::env::var(format!("{PREFIX}DEPLOYMENT_MODE"))
            .ok()
            .and_then(|s| {
                serde_json::from_str::<DeploymentMode>(&format!("\"{}\"", s.to_lowercase())).ok()
            })
            .unwrap_or(DeploymentMode::Local);

        let work_dir = std::env::var(format!("{PREFIX}LOCAL_DIR"))
            .ok()
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);

        let log_level = std::env::var(format!("{PREFIX}LOG_LEVEL"))
            .ok()
            .and_then(|s| {
                serde_json::from_str::<LogLevel>(&format!("\"{}\"", s.to_lowercase())).ok()
            })
            .unwrap_or(LogLevel::Info);

        let log_cleanup = env_opt::<bool>("LOG_CLEANUP").unwrap_or(!cfg!(debug_assertions));

        let local_ip: Ipv4Addr = match env_opt::<Ipv4Addr>("LOCAL_IP") {
            Some(ip) => ip,
            None if mode == DeploymentMode::Distributed => return Err(ConfigError::MissingLocalIp),
            None => Ipv4Addr::LOCALHOST,
        };

        let shuffle_port = env_opt::<u16>("SHUFFLE_SERVICE_PORT");

        let slave_deployment = env_opt::<bool>("SLAVE_DEPLOYMENT").unwrap_or(false);

        let worker = if slave_deployment {
            let port = env_opt::<u16>("SLAVE_PORT").ok_or(ConfigError::MissingSlavePort)?;
            let max_concurrent_tasks = env_opt::<u16>("WORKER_MAX_CONCURRENT_TASKS")
                .unwrap_or_else(|| num_cpus::get().max(1) as u16);
            Some(WorkerConfig {
                port,
                max_concurrent_tasks,
            })
        } else {
            None
        };

        let shuffle_spill_threshold = env_opt::<usize>("SHUFFLE_SPILL_THRESHOLD");
        let metrics_port = env_opt::<u16>("METRICS_PORT");
        let coalesce_shuffle_threshold_bytes =
            env_opt::<u64>("COALESCE_SHUFFLE_THRESHOLD_BYTES").unwrap_or(0);
        let heartbeat_interval_secs = env_opt::<u64>("HEARTBEAT_INTERVAL_SECS").unwrap_or(0);
        let heartbeat_timeout_ms = env_opt::<u64>("HEARTBEAT_TIMEOUT_MS").unwrap_or(2000);

        let auth_token = std::env::var(format!("{PREFIX}AUTH_TOKEN")).ok();

        let register_port = env_opt::<u16>("REGISTER_PORT");
        let sort_shuffle_threshold = env_opt::<usize>("SORT_SHUFFLE_THRESHOLD");
        let drain_timeout_ms =
            env_opt::<u64>("DRAIN_TIMEOUT_MS").unwrap_or(DEFAULT_DRAIN_TIMEOUT_MS);

        let (allocator, kube) = allocator_from_env();

        let max_task_failures = env_opt::<usize>("MAX_TASK_FAILURES")
            .unwrap_or(DEFAULT_MAX_TASK_FAILURES)
            .max(1);
        let job_timeout = env_opt::<u64>("JOB_TIMEOUT_SECS")
            .filter(|secs| *secs > 0)
            .map(Duration::from_secs);
        let allow_unversioned_workers =
            env_opt::<bool>("ALLOW_UNVERSIONED_WORKERS").unwrap_or(false);
        let allow_code_shipping = env_flag("ALLOW_CODE_SHIPPING");

        let tls = TlsEnv::read();
        // In env-var mode, workers come from hosts.conf — resolved by the caller.
        Ok(Config {
            local_ip,
            work_dir,
            mode,
            shuffle_port,
            workers: vec![],
            worker_dns: None,
            worker,
            log: LogConfig {
                log_level,
                log_cleanup,
            },
            shuffle_spill_threshold,
            metrics_port,
            coalesce_shuffle_threshold_bytes,
            heartbeat_interval_secs,
            heartbeat_timeout_ms,
            tls_ca_cert: tls.ca_cert,
            tls_cert: tls.cert,
            tls_key: tls.key,
            tls_server_name: tls.server_name,
            auth_token,
            register_port,
            sort_shuffle_threshold,
            drain_timeout_ms,
            allocator,
            kube,
            max_task_failures,
            job_timeout,
            allow_unversioned_workers,
            allow_code_shipping,
        })
    }

    /// Enable mutual TLS with the given CA certificate, node certificate and key.
    pub fn with_tls(
        mut self,
        ca_cert: impl Into<PathBuf>,
        cert: impl Into<PathBuf>,
        key: impl Into<PathBuf>,
    ) -> Self {
        self.tls_ca_cert = Some(ca_cert.into());
        self.tls_cert = Some(cert.into());
        self.tls_key = Some(key.into());
        self
    }

    /// Verify server certificates against `name` instead of the dialled address.
    pub fn with_tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    /// The TLS files, when all three paths are set.
    pub fn tls_files(&self) -> Option<atomic_data::tls::TlsFiles> {
        Some(atomic_data::tls::TlsFiles {
            ca_cert: self.tls_ca_cert.clone()?,
            cert: self.tls_cert.clone()?,
            key: self.tls_key.clone()?,
            server_name: self.tls_server_name.clone(),
        })
    }

    /// Build this process's TLS identity: `None` when TLS is off.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Tls`] when a file is unreadable or the key does not match the
    /// certificate.
    pub fn tls_context(
        &self,
    ) -> Result<Option<std::sync::Arc<atomic_data::tls::TlsContext>>, ConfigError> {
        self.tls_files()
            .map(|files| atomic_data::tls::TlsContext::from_files(&files).map(std::sync::Arc::new))
            .transpose()
            .map_err(ConfigError::from)
    }

    /// Allow or refuse Python and JavaScript steps on this process.
    pub fn with_code_shipping(mut self, allow: bool) -> Self {
        self.allow_code_shipping = allow;
        self
    }

    /// Enable code shipping for a driver and workers on one machine: sets
    /// `allow_code_shipping` and, when no token is configured, generates a random one. Meant
    /// for loopback-only local setups; a remote cluster sets both explicitly.
    pub fn with_local_code_shipping(mut self) -> Self {
        self.allow_code_shipping = true;
        if self.auth_token.as_deref().is_none_or(str::is_empty) {
            self.auth_token = Some(uuid::Uuid::new_v4().simple().to_string());
        }
        self
    }

    pub fn is_local(&self) -> bool {
        self.mode == DeploymentMode::Local
    }

    pub fn is_distributed(&self) -> bool {
        self.mode == DeploymentMode::Distributed
    }

    /// Validate configuration invariants before `Context::new_with_config` acts on them.
    ///
    /// Catches misconfiguration up front (no reachable workers configured, a worker
    /// with no listening port, a partial TLS cert/key/CA triple, a TLS file that
    /// doesn't exist) instead of failing deep inside connection or handshake code
    /// with a less direct error.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_task_failures == 0 {
            return Err(ConfigError::ZeroTaskFailures);
        }
        if self.mode == DeploymentMode::Distributed {
            if let Some(worker) = &self.worker {
                if worker.port == 0 {
                    return Err(ConfigError::ZeroWorkerPort);
                }
            } else if self.workers.is_empty()
                && self.worker_dns.is_none()
                && self.allocator != AllocatorKind::Kube
            {
                // The Kubernetes allocator provisions workers per job, so a driver
                // with no standing pool is valid — it starts empty and `with_workers`
                // creates dedicated pods on demand.
                return Err(ConfigError::NoWorkers);
            }
        }

        let tls_fields = [
            ("tls_ca_cert", &self.tls_ca_cert),
            ("tls_cert", &self.tls_cert),
            ("tls_key", &self.tls_key),
        ];
        let tls_set: Vec<&str> = tls_fields
            .iter()
            .filter(|(_, v)| v.is_some())
            .map(|(name, _)| *name)
            .collect();
        if !tls_set.is_empty() && tls_set.len() < tls_fields.len() {
            return Err(ConfigError::PartialTls(tls_set.join(", ")));
        }
        for (name, path) in tls_fields
            .iter()
            .filter_map(|(n, v)| v.as_ref().map(|p| (n, p)))
        {
            if !path.is_file() {
                return Err(ConfigError::TlsFileMissing {
                    name: name.to_string(),
                    path: path.display().to_string(),
                });
            }
        }

        if self.tls_server_name.is_some() && tls_set.is_empty() {
            return Err(ConfigError::TlsServerNameWithoutTls);
        }
        // Load the certificates now so an unreadable or mismatched identity stops the
        // process at startup rather than at the first connection.
        self.tls_context()?;

        for (name, port) in [
            ("shuffle_port", self.shuffle_port),
            ("metrics_port", self.metrics_port),
            ("register_port", self.register_port),
        ] {
            if port == Some(0) {
                return Err(ConfigError::ZeroPort(name.to_string()));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod config_validate_tests {
    use super::*;

    #[test]
    fn local_config_valid() {
        assert!(Config::local().validate().is_ok());
    }

    #[test]
    fn test_retry_defaults() {
        let config = Config::local();
        assert_eq!(config.max_task_failures, DEFAULT_MAX_TASK_FAILURES);
        assert_eq!(config.job_timeout, None);
        assert!(!config.allow_unversioned_workers);
    }

    #[test]
    fn test_code_shipping_off() {
        let config = Config::local();
        assert!(!config.allow_code_shipping);
    }

    #[test]
    fn test_local_code_shipping() {
        let config = Config::local().with_local_code_shipping();
        assert!(config.allow_code_shipping);
        assert!(config.auth_token.as_deref().is_some_and(|t| t.len() >= 16));
    }

    #[test]
    fn test_local_keeps_token() {
        let mut config = Config::local();
        config.auth_token = Some("mine".into());
        let config = config.with_local_code_shipping();
        assert_eq!(config.auth_token.as_deref(), Some("mine"));
    }

    #[test]
    fn test_zero_failures() {
        let mut config = Config::local();
        config.max_task_failures = 0;
        assert!(matches!(
            config.validate(),
            Err(ConfigError::ZeroTaskFailures)
        ));
    }

    #[test]
    fn driver_needs_workers() {
        let config = Config::distributed_driver(Ipv4Addr::LOCALHOST, vec![]);
        assert!(config.validate().is_err());
    }

    #[test]
    fn driver_dns_valid() {
        let mut config = Config::distributed_driver(Ipv4Addr::LOCALHOST, vec![]);
        config.worker_dns = Some(("workers.svc".to_string(), 10001));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn worker_rejects_zero() {
        let mut config = Config::worker(Ipv4Addr::LOCALHOST, 10001);
        config.worker.as_mut().unwrap().port = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn metrics_zero_port() {
        let mut config = Config::local();
        config.metrics_port = Some(0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_partial_tls() {
        let mut config = Config::local();
        config.tls_cert = Some(PathBuf::from("/tmp/does-not-matter.pem"));
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_missing_tls() {
        let mut config = Config::local();
        config.tls_ca_cert = Some(PathBuf::from("/nonexistent/ca.pem"));
        config.tls_cert = Some(PathBuf::from("/nonexistent/cert.pem"));
        config.tls_key = Some(PathBuf::from("/nonexistent/key.pem"));
        assert!(config.validate().is_err());
    }
}

#[cfg(test)]
mod tls_env_tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> TlsEnv {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        TlsEnv::from_lookup(|name| map.get(name).cloned())
    }

    #[test]
    fn test_names_read() {
        let tls = lookup(&[
            ("ATOMIC_TLS_CA_CERT", "/t/ca.crt"),
            ("ATOMIC_TLS_CERT", "/t/tls.crt"),
            ("ATOMIC_TLS_KEY", "/t/tls.key"),
            ("ATOMIC_TLS_SERVER_NAME", "atomic-node"),
        ]);
        assert_eq!(tls.ca_cert, Some(PathBuf::from("/t/ca.crt")));
        assert_eq!(tls.cert, Some(PathBuf::from("/t/tls.crt")));
        assert_eq!(tls.key, Some(PathBuf::from("/t/tls.key")));
        assert_eq!(tls.server_name.as_deref(), Some("atomic-node"));
    }

    #[test]
    fn test_empty_is_unset() {
        let tls = lookup(&[("ATOMIC_TLS_CA_CERT", ""), ("ATOMIC_TLS_KEY", "  ")]);
        assert_eq!(tls, TlsEnv::default());
    }

    #[test]
    fn test_name_needs_tls() {
        let config = Config::local().with_tls_server_name("atomic-node");
        assert!(matches!(
            config.validate(),
            Err(ConfigError::TlsServerNameWithoutTls)
        ));
    }

    #[test]
    fn test_bad_pem_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let junk = dir.path().join("junk.pem");
        std::fs::write(&junk, "not a pem file").unwrap();
        let config = Config::local().with_tls(&junk, &junk, &junk);
        assert!(matches!(config.validate(), Err(ConfigError::Tls(_))));
    }
}

#[cfg(test)]
mod allocator_from_env_tests {
    use super::*;
    use std::sync::Mutex;

    // `allocator_from_env` reads process-global env vars; serialize the tests that
    // touch them so parallel test threads don't clobber each other's values.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    const KEYS: &[&str] = &[
        "ATOMIC_ALLOCATOR",
        "ATOMIC_K8S_NAMESPACE",
        "ATOMIC_K8S_WORKER_IMAGE",
        "ATOMIC_K8S_SERVICE_ACCOUNT",
        "ATOMIC_K8S_TASK_PORT",
        "ATOMIC_K8S_READY_TIMEOUT_SECS",
    ];

    fn clear_env() {
        for key in KEYS {
            unsafe { std::env::remove_var(key) };
        }
    }

    #[test]
    fn defaults_to_static() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();
        let (allocator, kube) = allocator_from_env();
        assert_eq!(allocator, AllocatorKind::Static);
        assert_eq!(kube.namespace, "default");
        assert_eq!(kube.task_port, 10001);
        assert_eq!(kube.ready_timeout_secs, 120);
    }

    #[test]
    fn reads_kube_settings() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();
        unsafe {
            std::env::set_var("ATOMIC_ALLOCATOR", "kube");
            std::env::set_var("ATOMIC_K8S_NAMESPACE", "jobs");
            std::env::set_var("ATOMIC_K8S_WORKER_IMAGE", "myrepo/atomic:0.1");
            std::env::set_var("ATOMIC_K8S_TASK_PORT", "12345");
        }
        let (allocator, kube) = allocator_from_env();
        clear_env();
        assert_eq!(allocator, AllocatorKind::Kube);
        assert_eq!(kube.namespace, "jobs");
        assert_eq!(kube.worker_image, "myrepo/atomic:0.1");
        assert_eq!(kube.task_port, 12345);
    }

    /// `AtomicApp::build()` itself parses real process argv and isn't unit-testable
    /// directly; this confirms the overlay line it runs doesn't disturb the rest of
    /// a `Config` built via the non-`from_env` constructors it actually uses.
    #[test]
    fn overlay_preserves_fields() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();
        let mut config = Config::local();
        let work_dir_before = config.work_dir.clone();
        (config.allocator, config.kube) = allocator_from_env();
        assert_eq!(config.mode, DeploymentMode::Local);
        assert_eq!(config.work_dir, work_dir_before);
        assert_eq!(config.allocator, AllocatorKind::Static);
    }
}
