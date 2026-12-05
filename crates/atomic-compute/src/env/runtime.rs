use std::sync::Arc;

use atomic_data::shuffle::config::ShuffleConfig;
use atomic_data::shuffle::error::ShuffleError;
use once_cell::sync::Lazy;
use tokio::runtime::{Handle, Runtime};

use crate::error::{ComputeError, ComputeResult};

pub const THREAD_PREFIX: &str = "_ATOMIC";

static ASYNC_RT: Lazy<Option<Runtime>> = Lazy::new(Env::build_async_executor);

/// Dedicated, process-lifetime runtime that hosts the shuffle HTTP server and its
/// status-checker task. Unlike [`ASYNC_RT`], this is always built — the shuffle server
/// must outlive any per-job or per-test runtime that happens to be ambient when
/// `init_shuffle` runs. Hosting the server here keeps it responsive across concurrent
/// `Context`s whose own runtimes may be parked or torn down. `None` when the OS refused the
/// threads; callers report that as a local resource failure.
static SHUFFLE_RT: Lazy<Option<Runtime>> = Lazy::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("atomic-shuffle")
        .build()
        .inspect_err(|e| log::error!("failed to build the dedicated shuffle runtime: {e}"))
        .ok()
});

/// Minimal env handle — only provides the async-runtime helper.
pub struct Env;

impl Env {
    /// Run a function inside the existing Tokio context (or the internal one).
    ///
    /// # Errors
    ///
    /// [`ComputeError::NoAsyncRuntime`] when the caller is outside a Tokio context and the
    /// internal runtime was not built.
    pub fn run_in_async_rt<F, R>(func: F) -> ComputeResult<R>
    where
        F: FnOnce() -> R,
    {
        if let Ok(handle) = Handle::try_current() {
            let _guard = handle.enter();
            Ok(func())
        } else if let Some(rt) = &*ASYNC_RT {
            let _guard = rt.enter();
            Ok(func())
        } else {
            Err(ComputeError::NoAsyncRuntime)
        }
    }

    /// Drive a shuffle-fetch future to completion on the dedicated multi-thread [`SHUFFLE_RT`],
    /// blocking the calling thread on a channel for the result.
    ///
    /// `ShuffledRdd::compute` runs synchronously inside whatever runtime drove the action — a
    /// current-thread `#[tokio::test]`, a multi-thread worker, or (via `run_in_async_rt`) the
    /// internal `ASYNC_RT` — and a bare `Handle::current().block_on` panics ("runtime within a
    /// runtime") on the current-thread case while `block_in_place` panics on the current-thread
    /// case too. Spawning the fetch on `SHUFFLE_RT` (whose worker threads also host the shuffle
    /// HTTP server, so a reactor is guaranteed) and only *waiting* here sidesteps both: this
    /// thread never drives the fetch, so its own runtime flavor is irrelevant.
    ///
    /// # Errors
    ///
    /// [`ShuffleError::LocalResourceExhausted`] when the shuffle runtime could not be built,
    /// [`ShuffleError::InternalError`] when the fetch task ended without a result.
    pub fn block_on_shuffle_rt<F, T>(fut: F) -> Result<T, ShuffleError>
    where
        F: std::future::Future<Output = Result<T, ShuffleError>> + Send + 'static,
        T: Send + 'static,
    {
        let rt = SHUFFLE_RT.as_ref().ok_or_else(|| {
            ShuffleError::LocalResourceExhausted("the shuffle runtime could not be built".into())
        })?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        rt.spawn(async move {
            let _ = tx.send(fut.await);
        });
        rx.recv().map_err(|_| {
            log::error!("shuffle fetch task dropped without producing a result");
            ShuffleError::InternalError
        })?
    }

    fn build_async_executor() -> Option<Runtime> {
        if Handle::try_current().is_ok() {
            None
        } else {
            Some(
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .inspect_err(|e| log::error!("failed to build the Tokio runtime: {e}"))
                    .ok()?,
            )
        }
    }
}

/// [`init_shuffle`] on the ambient Tokio runtime, or the internal one when there is none.
pub fn init_shuffle_in_async_rt(
    config: &super::Config,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    Env::run_in_async_rt(|| init_shuffle(config))?
}

/// Initialise the shuffle infrastructure: starts the `ShuffleManager` HTTP server and
/// populates the `SHUFFLE_CACHE` and `SHUFFLE_SERVER_URI` statics in `atomic_data::env`.
///
/// This is idempotent — subsequent calls are no-ops.
/// Must be called before submitting any jobs that involve wide transformations.
pub fn init_shuffle(
    config: &super::Config,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use atomic_data::shuffle::cache::{DashMapShuffleCache, SpillableShuffleCache};
    use atomic_data::shuffle::manager::ShuffleManager;

    // Serialize initialisation so the check-then-set below is atomic. Without this,
    // concurrent `Context::new` calls (e.g. parallel tests) race past the `is_some()`
    // check and each start a ShuffleManager, leaving the cache / server URI / tracker
    // pointing at different instances — which deadlocks the reduce-stage fetch.
    static INIT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _init_guard = INIT_LOCK.lock().unwrap_or_else(|p| p.into_inner());

    // Both driver and worker call init_shuffle, so this is the one place the
    // cluster auth token becomes visible to the transport and shuffle layers.
    if let Some(token) = &config.auth_token {
        atomic_data::env::set_auth_token(token.clone());
    }

    // The same identity secures every listener and dialer in this process, so it is
    // installed once, next to the token, before anything binds a port or connects.
    let tls = config.tls_context()?;
    if let Some(tls) = &tls {
        atomic_data::env::set_tls(Arc::clone(tls));
    }

    crate::runtimes::code_policy::apply_config(config.allow_code_shipping);

    // Install the PipelineTask dispatch hook (see atomic_data::task::PipelineExecutor's doc
    // comment for why this is a process-global rather than a direct dependency) — stateless,
    // safe to set on every call, including the idempotent-return path below.
    atomic_data::env::set_pipeline_executor(std::sync::Arc::new(
        crate::runtimes::native::ComputeEnginePipelineExecutor::new(),
    ));

    if atomic_data::env::get_shuffle_server_uri().is_some() {
        return Ok(());
    }

    let mut shuffle_config = ShuffleConfig::new(
        config.local_ip,
        config.work_dir.clone(),
        config.shuffle_port,
        config.log.log_cleanup,
    );
    shuffle_config.tls = tls;

    let cache: Arc<dyn atomic_data::shuffle::cache::ShuffleCache> =
        if let Some(threshold) = config.shuffle_spill_threshold {
            Arc::new(SpillableShuffleCache::new(
                shuffle_config.effective_spill_dir(),
                threshold,
            ))
        } else {
            Arc::new(DashMapShuffleCache::default())
        };
    atomic_data::env::set_shuffle_cache(cache.clone());

    // Programmatic sort-shuffle threshold; absent it falls back to ATOMIC_SORT_SHUFFLE_THRESHOLD / 200.
    if let Some(n) = config.sort_shuffle_threshold {
        atomic_data::env::set_sort_shuffle_threshold(n);
    }

    let tracker = Arc::new(atomic_data::shuffle::MapOutputTracker::default());
    atomic_data::env::set_map_output_tracker(tracker);

    // Host the server's accept loop + status checker on the dedicated, process-lifetime
    // runtime rather than whatever runtime is ambient here — otherwise the server dies
    // when a per-test/per-job runtime is parked or dropped (which deadlocks concurrent
    // reduce-stage fetches).
    let shuffle_rt = SHUFFLE_RT
        .as_ref()
        .ok_or("failed to start ShuffleManager: the shuffle runtime could not be built")?;
    let mgr = {
        let _guard = shuffle_rt.enter();
        ShuffleManager::new(shuffle_config.clone(), cache)
            .map_err(|e| format!("failed to start ShuffleManager: {e}"))?
    };

    let uri = mgr.get_server_uri();
    atomic_data::env::set_shuffle_server_uri(uri.clone());
    log::info!("shuffle service started at {uri}");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shuffle_rt_outcome() {
        let ok = Env::block_on_shuffle_rt(async { Ok::<_, ShuffleError>(5) });
        assert_eq!(ok.unwrap(), 5);
        let err = Env::block_on_shuffle_rt(async { Err::<u8, _>(ShuffleError::FailedFetchOp) });
        assert!(matches!(err, Err(ShuffleError::FailedFetchOp)));
    }

    #[test]
    fn test_shuffle_rt_dropped() {
        // A fetch task that dies never sends a result; the caller gets an error, not a panic.
        let err = Env::block_on_shuffle_rt(async {
            let fail = std::hint::black_box(true);
            if fail {
                panic!("fetch task died");
            }
            Ok::<u8, ShuffleError>(1)
        });
        assert!(matches!(err, Err(ShuffleError::InternalError)));
    }

    #[test]
    fn test_async_rt_outside() {
        assert_eq!(Env::run_in_async_rt(|| 7).unwrap(), 7);
    }
}
