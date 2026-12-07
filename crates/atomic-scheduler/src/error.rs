use atomic_data::error::DataError;
use atomic_data::partial::PartialJobError;

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("Other error")]
    Other,

    #[error("operation not supported: {0}")]
    UnsupportedOperation(&'static str),

    #[error("stage {0} is not registered with this scheduler")]
    UnknownStage(usize),

    #[error("shuffle {0} has no map stage registered with this scheduler")]
    UnknownShuffle(usize),

    #[error("transport error: {0}")]
    Transport(String),

    #[error("no compatible worker available for {0}")]
    NoCompatibleWorker(String),

    #[error("artifact resolution failed for {0}")]
    ArtifactResolution(String),

    #[error("Downcast failure {0}")]
    DowncastFailure(String),

    /// A task returned `FatalFailure` or exhausted retries with `RetryableFailure`.
    #[error("task failed: {0}")]
    TaskFailed(String),

    /// A SQL stage task failed in a way the driver can tell apart (memory, timeout, row cap,
    /// plan decode).
    #[error("sql stage {stage_id} task {task} failed: {}", failure.message)]
    SqlTask {
        stage_id: u32,
        task: usize,
        failure: atomic_data::distributed::SqlFailure,
    },

    /// A task (or stage) exceeded the per-task failure limit.
    #[error("max task failures reached: {0}")]
    MaxTaskFailures(String),

    /// A job was aborted because lost shuffle output could not be recovered.
    #[error("job aborted: {0}")]
    JobAborted(String),

    /// The job was cancelled by `cancel_job` before it finished.
    #[error("job {0} was cancelled")]
    Cancelled(usize),

    /// The job ran past its `job_timeout` deadline.
    #[error("job {run_id} exceeded its {timeout:?} deadline")]
    JobTimeout {
        run_id: usize,
        timeout: std::time::Duration,
    },

    /// This process ran out of a local resource (ephemeral ports, file descriptors, socket
    /// buffers) and kept running out through the whole backoff. The peer is not at fault, so
    /// this never counts toward declaring a worker dead.
    #[error("local resource exhaustion: {0}")]
    LocalResourceExhausted(String),

    /// A worker was refused at registration and will receive no tasks.
    #[error("worker {endpoint} rejected: {reason}")]
    WorkerRejected { endpoint: String, reason: String },

    /// A worker was refused at registration because its platform or build differs from the
    /// driver's in a field that must match. `mismatch.field` names the field.
    #[error("worker {endpoint} rejected: {mismatch}")]
    IncompatiblePlatform {
        endpoint: String,
        mismatch: atomic_data::distributed::PlatformMismatch,
    },

    #[error(transparent)]
    PartialJobError(#[from] PartialJobError),

    /// TLS is absent on one side, misconfigured, or a peer's identity was rejected. The
    /// task was not delivered in plaintext.
    #[error(transparent)]
    Tls(#[from] atomic_data::tls::TlsError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Base(#[from] DataError),
}

pub type LibResult<T> = Result<T, SchedulerError>;

impl SchedulerError {
    /// Whether the failure is this process running out of ports or descriptors rather than a
    /// peer misbehaving.
    pub fn is_local_resource(&self) -> bool {
        match self {
            SchedulerError::LocalResourceExhausted(_) => true,
            SchedulerError::Io(io) => atomic_data::local_resource::is_local_resource_error(io),
            _ => false,
        }
    }
}
