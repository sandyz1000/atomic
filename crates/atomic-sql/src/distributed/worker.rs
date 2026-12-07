//! The handler a worker registers for `EngineAction::SqlStage`, and the production store and
//! bucket source behind it.
//!
//! `atomic-compute` cannot depend on this crate, so the handler registers itself as a task
//! under [`SQL_STAGE_KEY`]. Any binary that links `atomic-sql` (the driver and every worker run
//! one binary) therefore carries it in the task registry and its fingerprint.

use std::path::PathBuf;
use std::sync::{Arc, LazyLock, OnceLock};

use atomic_compute::registry::TaskEntry;
use atomic_data::distributed::{
    SQL_STAGE_KEY, SqlFailureKind, SqlStagePayload, TaskAction, WireDecode,
};
use atomic_data::shuffle::cache::{ShuffleCache, write_consolidated};
use atomic_data::shuffle::error::ShuffleError;
use atomic_data::shuffle::fetcher::ShuffleFetcher;
use futures::future::BoxFuture;
use tokio::runtime::{Builder, Runtime};

use super::shuffle_input::{BucketFetchError, BucketSource};
use super::task::{
    RuntimeHook, StageOutput, StageOutputStore, StageRuntime, StageTaskError, run_stage_task,
};
use super::worker_tables::WorkerTables;

/// Environment variable naming the directory a worker spills stage data to.
pub const SPILL_DIR_ENV: &str = "ATOMIC_SQL_SPILL_DIR";

static RUNTIME_HOOK: OnceLock<RuntimeHook> = OnceLock::new();

/// Install a hook that runs on the runtime environment of every stage task on this worker.
///
/// Call it once, before the worker starts serving, to register object stores. Credentials come
/// from the worker's own environment; plans never carry them. Returns `false` when a hook was
/// already installed.
pub fn set_runtime_hook(hook: RuntimeHook) -> bool {
    RUNTIME_HOOK.set(hook).is_ok()
}

/// Stage tasks run here, not on the runtime that serves task connections or shuffle fetches:
/// a plan keeps every core busy, and the shuffle server must stay responsive meanwhile.
static STAGE_RT: LazyLock<Option<Runtime>> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .thread_name("atomic-sql-stage")
        .enable_all()
        .build()
        .inspect_err(|e| log::error!("failed to build the SQL stage runtime: {e}"))
        .ok()
});

/// Stores stage output in the worker's shuffle cache, keyed `(shuffle, task, bucket)`.
///
/// The buckets use the consolidated layout (one data blob and one offset index per task), so
/// the shuffle server's existing `/shuffle/{shuffle}/{task}/{bucket}` route serves them and an
/// empty bucket is a zero-length slice rather than a missing key.
struct CacheStore(Arc<dyn ShuffleCache>);

impl StageOutputStore for CacheStore {
    fn store(
        &self,
        shuffle_id: usize,
        task_index: usize,
        buckets: Vec<Vec<u8>>,
    ) -> Result<(), StageTaskError> {
        write_consolidated(self.0.as_ref(), shuffle_id, task_index, &buckets).map_err(|e| {
            StageTaskError::new(
                SqlFailureKind::Execution,
                format!("store stage output: {e}"),
            )
        })
    }
}

/// Fetches buckets from the shuffle servers named in the task's input locations.
#[derive(Debug)]
struct NetworkSource;

impl BucketSource for NetworkSource {
    fn fetch<'a>(
        &'a self,
        input: &'a atomic_data::distributed::SqlStageInputRef,
        bucket: u32,
    ) -> BoxFuture<'a, Result<Vec<Vec<u8>>, BucketFetchError>> {
        Box::pin(async move {
            ShuffleFetcher::fetch_buckets_at(
                input.shuffle_id,
                bucket as usize,
                input.locations.clone(),
            )
            .await
            .map_err(|error| match error {
                ShuffleError::FetchFailed {
                    shuffle_id,
                    map_id,
                    server_uri,
                } => BucketFetchError::Lost(atomic_data::distributed::FetchFailedInfo {
                    shuffle_id,
                    map_id,
                    server_uri,
                }),
                other => BucketFetchError::Other(other.to_string()),
            })
        })
    }
}

fn worker_runtime() -> Result<StageRuntime, StageTaskError> {
    let cache = atomic_data::env::get_shuffle_cache().ok_or_else(|| {
        StageTaskError::new(
            SqlFailureKind::Execution,
            "this process has no shuffle store; it is not a worker",
        )
    })?;
    let spill_dir = std::env::var_os(SPILL_DIR_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("atomic-sql-spill"));
    Ok(StageRuntime {
        tables: Some(Arc::new(WorkerTables::new(Arc::clone(&cache)))),
        store: Arc::new(CacheStore(cache)),
        source: Arc::new(NetworkSource),
        spill_dir: Some(spill_dir),
        runtime_hook: RUNTIME_HOOK.get().cloned(),
    })
}

/// The task index travels as eight little-endian bytes in the handler's `data`.
fn task_index(data: &[u8]) -> Result<usize, StageTaskError> {
    <[u8; 8]>::try_from(data)
        .ok()
        .and_then(|bytes| usize::try_from(u64::from_le_bytes(bytes)).ok())
        .ok_or_else(|| StageTaskError::new(SqlFailureKind::Decode, "malformed stage task index"))
}

fn run(payload: &[u8], data: &[u8]) -> Result<Vec<u8>, StageTaskError> {
    let payload = SqlStagePayload::decode_wire(payload)
        .map_err(|e| StageTaskError::new(SqlFailureKind::Decode, format!("stage payload: {e}")))?;
    let task_index = task_index(data)?;
    let runtime = worker_runtime()?;
    let stage_rt = STAGE_RT.as_ref().ok_or_else(|| {
        StageTaskError::new(
            SqlFailureKind::Execution,
            "the SQL stage runtime could not be built on this worker",
        )
    })?;

    // The plan runs on its own runtime; this thread only waits. A panic inside the task drops
    // the sender, which surfaces as a typed failure instead of taking the worker down.
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let cancel = atomic_compute::task_cancel::current();
    stage_rt.spawn(async move {
        let work = run_stage_task(&runtime, &payload, task_index);
        let outcome = match cancel {
            Some(token) => tokio::select! {
                outcome = work => outcome,
                () = token.cancelled() => {
                    log::info!(
                        "sql stage {} task {task_index} cancelled: the driver closed its connection",
                        payload.stage_id
                    );
                    Err(StageTaskError::new(SqlFailureKind::Cancelled, "driver closed the connection"))
                }
            },
            None => work.await,
        };
        let _ = tx.send(outcome);
    });
    let output = rx.recv().map_err(|_| {
        StageTaskError::new(SqlFailureKind::Execution, "stage task aborted unexpectedly")
    })??;
    Ok(match output {
        StageOutput::Stored { .. } => Vec::new(),
        StageOutput::Rows { ipc, .. } => ipc,
    })
}

/// `TaskHandlerFn` for `EngineAction::SqlStage`. Failures come back as one marker line
/// (`SqlFailure` or `FetchFailedInfo`) that the scheduler turns into a typed error.
fn sql_stage_handler(_action: &TaskAction, payload: &[u8], data: &[u8]) -> Result<Vec<u8>, String> {
    run(payload, data).map_err(|e| e.to_line())
}

inventory::submit! {
    TaskEntry {
        task_name: SQL_STAGE_KEY,
        body_hash: 0,
        handler: sql_stage_handler,
    }
}

/// Referenced by the driver path so the linker keeps this module, and with it the handler
/// registration above, in every binary that can submit SQL jobs.
pub(crate) fn registered_key() -> &'static str {
    SQL_STAGE_KEY
}
