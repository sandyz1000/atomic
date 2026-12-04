//! Running a query's async DataFusion work from the synchronous batch loop.

use std::future::Future;

use tokio::runtime::{Builder, Handle, Runtime};

use crate::errors::{StructuredError, StructuredResult};

/// The tokio runtime a query owns for its DataFusion plans.
///
/// A plain [`Runtime`] panics when dropped (or blocked on) from inside another tokio
/// runtime, which is where `Trigger::Once` and `Trigger::AvailableNow` queries live when
/// the caller starts them from an async `main`. This wrapper shuts the runtime down in the
/// background on drop and runs blocking work through [`block_on_query`].
pub(crate) struct QueryRuntime(Option<Runtime>);

impl QueryRuntime {
    pub(crate) fn new() -> StructuredResult<Self> {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map(|rt| QueryRuntime(Some(rt)))
            .map_err(|e| StructuredError::Source(e.to_string()))
    }
}

impl Drop for QueryRuntime {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            rt.shutdown_background();
        }
    }
}

/// Drive `fut` to completion on the query's own runtime.
///
/// `Runtime::block_on` panics when called from a thread that is already inside a tokio
/// runtime. In that case the future runs on a scoped helper thread instead, so the
/// caller's runtime worker is blocked but never re-entered.
pub(crate) fn block_on_query<T, F>(runtime: &QueryRuntime, fut: F) -> StructuredResult<T>
where
    F: Future<Output = StructuredResult<T>> + Send,
    T: Send,
{
    let Some(rt) = &runtime.0 else {
        return Err(StructuredError::Source(
            "the query runtime was already shut down".into(),
        ));
    };
    if Handle::try_current().is_ok() {
        std::thread::scope(|scope| match scope.spawn(|| rt.block_on(fut)).join() {
            Ok(out) => out,
            Err(panic) => std::panic::resume_unwind(panic),
        })
    } else {
        rt.block_on(fut)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plain_thread() {
        let rt = QueryRuntime::new().unwrap();
        assert_eq!(block_on_query(&rt, async { Ok(7) }).unwrap(), 7);
    }

    #[test]
    fn test_nested_runtime() {
        let outer = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let inner = QueryRuntime::new().unwrap();
        let out = outer.block_on(async {
            let out = block_on_query(&inner, async { Ok(11) });
            // Dropping the query runtime inside the outer runtime must not panic.
            drop(inner);
            out
        });
        assert_eq!(out.unwrap(), 11);
    }
}
