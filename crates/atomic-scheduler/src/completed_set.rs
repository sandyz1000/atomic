//! The set of output partitions of a job that already have a result.
//!
//! `JobTracker::finished` holds one flag per output partition. A stage resubmit or a
//! duplicated result frame can deliver a second result for the same partition, so the event
//! loop counts a result only when [`mark_finished`] says it was the first. The functions
//! are written against [`FlagStore`] so the `loom` models in this file
//! (`RUSTFLAGS="--cfg atomic_loom" cargo test --release -p atomic-scheduler loom_`) run
//! the production code over a `loom` mutex.

/// Per-partition flags behind one lock.
pub(crate) trait FlagStore {
    fn with_flags<R>(&self, f: impl FnOnce(&mut Vec<bool>) -> R) -> R;
}

impl FlagStore for parking_lot::Mutex<Vec<bool>> {
    fn with_flags<R>(&self, f: impl FnOnce(&mut Vec<bool>) -> R) -> R {
        f(&mut self.lock())
    }
}

/// Whether `output_id` already has a result. An unknown id has none.
pub(crate) fn is_finished<S: FlagStore + ?Sized>(store: &S, output_id: usize) -> bool {
    store.with_flags(|flags| flags.get(output_id).copied().unwrap_or(false))
}

/// Marks `output_id` finished. Returns `true` only for the call that set the flag, so
/// exactly one of any number of racing deliveries counts toward the job's total.
pub(crate) fn mark_finished<S: FlagStore + ?Sized>(store: &S, output_id: usize) -> bool {
    store.with_flags(|flags| match flags.get_mut(output_id) {
        Some(flag) if !*flag => {
            *flag = true;
            true
        }
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;

    use super::*;

    #[test]
    fn test_first_counts() {
        let store = Mutex::new(vec![false; 2]);
        assert!(mark_finished(&store, 1));
        assert!(!mark_finished(&store, 1));
        assert!(is_finished(&store, 1));
        assert!(!is_finished(&store, 0));
    }

    #[test]
    fn test_unknown_id() {
        let store = Mutex::new(vec![false; 1]);
        assert!(!mark_finished(&store, 5));
        assert!(!is_finished(&store, 5));
    }
}

/// What the models establish: however three deliveries interleave (up to three preemptions
/// per execution), each partition is counted once, and the total equals the number of distinct partitions delivered. They do not
/// cover the rest of `on_event_success` (the listener call, result storage).
#[cfg(all(test, atomic_loom))]
mod loom_models {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::{Arc, Mutex};
    use loom::thread;

    use super::*;

    impl FlagStore for Mutex<Vec<bool>> {
        fn with_flags<R>(&self, f: impl FnOnce(&mut Vec<bool>) -> R) -> R {
            f(&mut self.lock().unwrap())
        }
    }

    /// Three threads are too many to explore exhaustively; bound the preemptions per
    /// execution (loom's documented way to keep a model tractable).
    fn bounded() -> loom::model::Builder {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        builder
    }

    fn deliver(
        flags: &Arc<Mutex<Vec<bool>>>,
        counted: &Arc<AtomicUsize>,
        output_id: usize,
    ) -> thread::JoinHandle<()> {
        let (flags, counted) = (Arc::clone(flags), Arc::clone(counted));
        thread::spawn(move || {
            if !is_finished(&*flags, output_id) && mark_finished(&*flags, output_id) {
                counted.fetch_add(1, Ordering::SeqCst);
            }
        })
    }

    #[test]
    fn loom_duplicate_counts_once() {
        bounded().check(|| {
            let flags = Arc::new(Mutex::new(vec![false; 1]));
            let counted = Arc::new(AtomicUsize::new(0));
            let handles = [
                deliver(&flags, &counted, 0),
                deliver(&flags, &counted, 0),
                deliver(&flags, &counted, 0),
            ];
            for handle in handles {
                handle.join().unwrap();
            }
            assert_eq!(counted.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn loom_counts_distinct_partitions() {
        bounded().check(|| {
            let flags = Arc::new(Mutex::new(vec![false; 2]));
            let counted = Arc::new(AtomicUsize::new(0));
            let handles = [
                deliver(&flags, &counted, 0),
                deliver(&flags, &counted, 1),
                deliver(&flags, &counted, 0),
            ];
            for handle in handles {
                handle.join().unwrap();
            }
            assert_eq!(counted.load(Ordering::SeqCst), 2);
            assert!(is_finished(&*flags, 0) && is_finished(&*flags, 1));
        });
    }
}
