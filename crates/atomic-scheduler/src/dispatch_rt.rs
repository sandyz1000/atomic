//! A process-wide multi-thread runtime that owns task dispatch and scheduler timers.
//!
//! Drivers run the scheduler's event loop under `futures::executor::block_on`, often
//! inside a current-thread Tokio runtime whose only thread is the one blocked on that
//! loop. Anything the loop needs to make progress (worker round trips, timers) therefore
//! cannot depend on the ambient runtime being driven. Hosting both here makes them
//! independent of the caller's runtime flavor.

use std::future::Future;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::runtime::{Builder, Runtime};
use tokio::task::{JoinError, JoinHandle};

// A process that cannot start its dispatch threads cannot run any job, and `spawn` hands out
// `JoinHandle`s that only this runtime can create: failing at first use, before a task is
// accepted, is the one honest outcome.
#[expect(
    clippy::expect_used,
    reason = "no dispatch runtime means no jobs can run; fails at first use"
)]
static DISPATCH_RT: LazyLock<Runtime> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("atomic-dispatch")
        .enable_all()
        .build()
        .expect("failed to build the scheduler dispatch runtime")
});

/// Drive a job's event loop to completion on the calling thread.
///
/// The loop is polled by `futures::executor::block_on`, usually from inside a Tokio
/// runtime's own `block_on` (a `#[tokio::test]`, a driver's `main`). Tokio gives each poll of
/// that outer future a fixed budget of operations and refreshes it only when the poll
/// returns; the nested executor never returns until the job is done, so once a long-lived
/// caller has spent the budget every Tokio resource inside the loop answers `Pending` and
/// wakes itself at once. The job then spins at full speed without progress. Running the
/// loop `unconstrained` takes it out of that accounting.
pub fn block_on_job<F: Future>(fut: F) -> F::Output {
    futures::executor::block_on(tokio::task::unconstrained(fut))
}

/// Spawn `fut` on the dispatch runtime. The task keeps running if the handle is dropped.
pub(crate) fn spawn<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    DISPATCH_RT.spawn(fut)
}

/// A dispatch-runtime task that is aborted when this future is dropped, so cancelling the
/// caller also closes the connections and timers the task holds.
pub(crate) struct Scoped<T>(JoinHandle<T>);

impl<T> Future for Scoped<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for Scoped<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run `fut` on the dispatch runtime for as long as the returned future is alive.
pub(crate) fn spawn_scoped<F>(fut: F) -> Scoped<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    Scoped(spawn(fut))
}

/// Sleep for `duration` without requiring the caller's runtime to be driven.
pub(crate) async fn sleep(duration: Duration) {
    // The timer is created inside the spawned task: `tokio::time::sleep` registers with the
    // runtime that is current where it is *called*, which here must be the dispatch runtime,
    // not a caller runtime that may be blocked.
    // A join error means the runtime is shutting down; waking early is correct then.
    let _ = spawn_scoped(async move { tokio::time::sleep(duration).await }).await;
}
