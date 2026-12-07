//! Cooperative cancellation of the task a worker thread is running.
//!
//! A worker runs each task on a blocking thread and, while it runs, watches the driver's
//! connection. When the driver closes it (the job was cancelled, timed out, or the driver
//! died) the worker cancels the token installed for that thread, and a handler that supports
//! it stops early instead of running to the end for a result nobody will read.

use std::cell::RefCell;

use tokio_util::sync::CancellationToken;

thread_local! {
    static CURRENT: RefCell<Option<CancellationToken>> = const { RefCell::new(None) };
}

/// The token of the task running on this thread, if a worker installed one.
pub fn current() -> Option<CancellationToken> {
    CURRENT.with(|slot| slot.borrow().clone())
}

/// Installs `token` for the current thread until dropped.
pub(crate) struct Scope;

impl Scope {
    pub(crate) fn enter(token: CancellationToken) -> Self {
        CURRENT.with(|slot| *slot.borrow_mut() = Some(token));
        Self
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.with(|slot| *slot.borrow_mut() = None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_installs_and_clears() {
        assert!(current().is_none());
        let token = CancellationToken::new();
        {
            let _scope = Scope::enter(token.clone());
            assert!(!current().expect("installed").is_cancelled());
            token.cancel();
            assert!(current().expect("installed").is_cancelled());
        }
        assert!(current().is_none());
    }
}
