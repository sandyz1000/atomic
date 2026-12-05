use atomic_data::error::DataError;
use atomic_data::partial::PartialJobError;

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("Other error")]
    Other,

    #[error("operation not supported: {0}")]
    UnsupportedOperation(&'static str),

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

    /// A worker was refused at registration and will receive no tasks.
    #[error("worker {endpoint} rejected: {reason}")]
    WorkerRejected { endpoint: String, reason: String },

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
