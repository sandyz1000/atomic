//! In-flight slot accounting for one worker.
//!
//! A worker may run at most `max_tasks` tasks. [`try_claim`] takes a slot and [`release`]
//! gives it back; `DistributedScheduler::try_place` and `InflightGuard` call them. Both are
//! written against [`SlotCounter`] so the `loom` models in this file
//! (`RUSTFLAGS="--cfg atomic_loom" cargo test --release -p atomic-scheduler loom_`) run the
//! production functions over `loom` atomics.

use std::sync::atomic::{AtomicI16, Ordering};

/// An in-flight task counter.
pub(crate) trait SlotCounter {
    fn load(&self) -> i16;
    fn increment(&self);
    fn decrement(&self);
}

impl SlotCounter for AtomicI16 {
    fn load(&self) -> i16 {
        AtomicI16::load(self, Ordering::Relaxed)
    }

    fn increment(&self) {
        self.fetch_add(1, Ordering::Relaxed);
    }

    fn decrement(&self) {
        self.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Claims one slot if fewer than `max_tasks` are in flight. Returns whether it did.
///
/// The load and the increment are separate steps, so claims must not overlap: `placement`
/// is the placement lock (or its guard), held by the caller for the whole call. Releases
/// need no lock; a release that lands between the load and the increment only makes the
/// claim fail when it could have succeeded.
pub(crate) fn try_claim<C, L>(_placement: &L, counter: &C, max_tasks: u16) -> bool
where
    C: SlotCounter + ?Sized,
    L: ?Sized,
{
    if (counter.load().max(0) as u16) < max_tasks {
        counter.increment();
        true
    } else {
        false
    }
}

/// Gives back a slot taken by [`try_claim`].
pub(crate) fn release<C: SlotCounter + ?Sized>(counter: &C) {
    counter.decrement();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_claim_cap() {
        let counter = AtomicI16::new(0);
        assert!(try_claim(&(), &counter, 2));
        assert!(try_claim(&(), &counter, 2));
        assert!(!try_claim(&(), &counter, 2));
        release(&counter);
        assert!(try_claim(&(), &counter, 2));
    }

    #[test]
    fn test_zero_capacity() {
        assert!(!try_claim(&(), &AtomicI16::new(0), 0));
    }
}

/// What the models establish: with claims serialised by one lock and releases lock-free,
/// no interleaving puts more than `max_tasks` in flight (the three-thread model explores
/// every interleaving with at most three preemptions), and the counter returns to zero
/// once every claimant has released. `loom_unlocked_claim_overshoots` is the control: the
/// same functions without the lock do overshoot, so the models can fail.
///
/// What they do not establish: that `try_place` really holds the lock around `try_claim`
/// (the `_placement` parameter makes the requirement visible, not checked), and nothing
/// about waking queued tasks.
#[cfg(all(test, atomic_loom))]
mod loom_models {
    use loom::sync::atomic::{AtomicI16 as LoomI16, Ordering};
    use loom::sync::{Arc, Mutex};
    use loom::thread;

    use super::*;

    impl SlotCounter for LoomI16 {
        fn load(&self) -> i16 {
            LoomI16::load(self, Ordering::Relaxed)
        }

        fn increment(&self) {
            self.fetch_add(1, Ordering::Relaxed);
        }

        fn decrement(&self) {
            self.fetch_sub(1, Ordering::Relaxed);
        }
    }

    struct Pool {
        placement: Mutex<()>,
        counter: LoomI16,
        peak: LoomI16,
    }

    impl Pool {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                placement: Mutex::new(()),
                counter: LoomI16::new(0),
                peak: LoomI16::new(0),
            })
        }

        /// Claim under the lock, observe, then release without it.
        fn run_one(&self, max_tasks: u16) -> bool {
            let claimed = {
                let held = self.placement.lock().unwrap();
                try_claim(&held, &self.counter, max_tasks)
            };
            if claimed {
                let now = self.counter.load(Ordering::Relaxed);
                self.peak.fetch_max(now, Ordering::Relaxed);
                release(&self.counter);
            }
            claimed
        }
    }

    /// Three threads are too many to explore exhaustively; bound the preemptions per
    /// execution (loom's documented way to keep a model tractable).
    fn bounded() -> loom::model::Builder {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        builder
    }

    #[test]
    fn loom_claims_stay_within_cap() {
        bounded().check(|| {
            let pool = Pool::new();
            let handles: Vec<_> = (0..3)
                .map(|_| {
                    let pool = Arc::clone(&pool);
                    thread::spawn(move || pool.run_one(2))
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            assert!(pool.peak.load(Ordering::Relaxed) <= 2);
            assert_eq!(pool.counter.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn loom_full_worker_refuses() {
        loom::model(|| {
            let pool = Pool::new();
            assert!(try_claim(&(), &pool.counter, 1));

            let contender = {
                let pool = Arc::clone(&pool);
                thread::spawn(move || pool.run_one(1))
            };
            assert!(!contender.join().unwrap(), "the slot is still held");

            release(&pool.counter);
            assert!(pool.run_one(1));
        });
    }

    #[test]
    fn loom_release_races_claim() {
        loom::model(|| {
            let pool = Pool::new();
            {
                let held = pool.placement.lock().unwrap();
                assert!(try_claim(&held, &pool.counter, 1));
            }
            let releaser = {
                let pool = Arc::clone(&pool);
                thread::spawn(move || release(&pool.counter))
            };
            let claimed = pool.run_one(1);
            releaser.join().unwrap();

            // Either order is allowed; the count must still balance to zero.
            let _ = claimed;
            assert_eq!(pool.counter.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    #[should_panic(expected = "overshoot")]
    fn loom_unlocked_claim_overshoots() {
        loom::model(|| {
            let counter = Arc::new(LoomI16::new(0));
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let counter = Arc::clone(&counter);
                    thread::spawn(move || try_claim(&(), &*counter, 1))
                })
                .collect();
            let granted = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .filter(|claimed| *claimed)
                .count();
            assert!(granted <= 1, "overshoot: {granted} claims for 1 slot");
        });
    }
}
