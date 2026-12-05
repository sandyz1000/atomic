//! Slot bookkeeping behind [`MapOutputTracker`](super::MapOutputTracker).
//!
//! The tracker keeps, per shuffle, one `Option<String>` slot per map task, and a set of
//! shuffle ids whose slots are being fetched from the master. The decisions that matter
//! under concurrency live here, written against two small traits instead of `DashMap` and
//! `DashSet`, so the `loom` models in this file (`RUSTFLAGS="--cfg atomic_loom" cargo test
//! --release -p atomic-data loom_`) run the production functions over a lock that `loom`
//! can schedule.
//!
//! The contract a store must keep is per-entry mutual exclusion: [`SlotStore::with_slots`]
//! runs its closure with no other access to that shuffle's slots. `DashMap` gives that with
//! its shard lock.

use dashmap::{DashMap, DashSet};

use super::map_output::MapOutputError;

/// One shuffle's slots, indexed by `map_id`.
pub(crate) type Slots = Vec<Option<String>>;

/// Per-shuffle slot storage with per-entry mutual exclusion.
pub(crate) trait SlotStore {
    /// Runs `f` on the shuffle's slots with exclusive access, or returns `None` when the
    /// shuffle is not registered.
    fn with_slots<R>(&self, shuffle_id: usize, f: impl FnOnce(&mut Slots) -> R) -> Option<R>;

    /// Runs `f` on every shuffle's slots, one shuffle at a time.
    fn for_each_slots(&self, f: &mut dyn FnMut(&mut Slots));

    /// Stores `slots` unless the shuffle is already registered. Returns whether it stored.
    fn insert_if_absent(&self, shuffle_id: usize, slots: Slots) -> bool;

    /// Stores `slots`, replacing any earlier value.
    fn replace(&self, shuffle_id: usize, slots: Slots);
}

impl SlotStore for DashMap<usize, Slots> {
    fn with_slots<R>(&self, shuffle_id: usize, f: impl FnOnce(&mut Slots) -> R) -> Option<R> {
        self.get_mut(&shuffle_id).map(|mut entry| f(&mut entry))
    }

    fn for_each_slots(&self, f: &mut dyn FnMut(&mut Slots)) {
        for mut entry in self.iter_mut() {
            f(entry.value_mut());
        }
    }

    fn insert_if_absent(&self, shuffle_id: usize, slots: Slots) -> bool {
        match self.entry(shuffle_id) {
            dashmap::Entry::Occupied(_) => false,
            dashmap::Entry::Vacant(vacant) => {
                vacant.insert(slots);
                true
            }
        }
    }

    fn replace(&self, shuffle_id: usize, slots: Slots) {
        self.insert(shuffle_id, slots);
    }
}

/// Registers `num_maps` empty slots for a shuffle that has none yet. The check and the
/// insert are one step, so a registration racing a `register_output` cannot erase it.
pub(crate) fn register_shuffle<S: SlotStore + ?Sized>(
    store: &S,
    shuffle_id: usize,
    num_maps: usize,
) -> bool {
    store.insert_if_absent(shuffle_id, vec![None; num_maps])
}

/// Records where map task `map_id` of a shuffle wrote its output.
///
/// # Errors
///
/// [`MapOutputError::ShuffleIdNotFound`] or [`MapOutputError::MapIdOutOfBounds`].
pub(crate) fn register_output<S: SlotStore + ?Sized>(
    store: &S,
    shuffle_id: usize,
    map_id: usize,
    server_uri: String,
) -> Result<(), MapOutputError> {
    store
        .with_slots(shuffle_id, |slots| {
            let num_maps = slots.len();
            let slot = slots
                .get_mut(map_id)
                .ok_or(MapOutputError::MapIdOutOfBounds {
                    shuffle_id,
                    map_id,
                    num_maps,
                })?;
            *slot = Some(server_uri);
            Ok(())
        })
        .ok_or(MapOutputError::ShuffleIdNotFound(shuffle_id))?
}

/// Clears slot `map_id` only if it still holds `server_uri`. Returns `None` when the
/// shuffle is unknown, otherwise whether the slot was cleared.
///
/// The comparison and the clear happen under one hold of the entry, so a fresh
/// registration that lands after the caller read the old URI is never wiped by the stale
/// unregister.
pub(crate) fn clear_if_holds<S: SlotStore + ?Sized>(
    store: &S,
    shuffle_id: usize,
    map_id: usize,
    server_uri: &str,
) -> Option<bool> {
    store.with_slots(shuffle_id, |slots| {
        match slots
            .get_mut(map_id)
            .filter(|slot| slot.as_deref() == Some(server_uri))
        {
            Some(slot) => {
                *slot = None;
                true
            }
            None => false,
        }
    })
}

/// Clears every slot whose URI satisfies `matches`, across all shuffles. Returns how many
/// slots were cleared.
pub(crate) fn clear_where<S: SlotStore + ?Sized>(
    store: &S,
    mut matches: impl FnMut(&str) -> bool,
) -> usize {
    let mut cleared = 0;
    store.for_each_slots(&mut |slots| {
        for slot in slots.iter_mut() {
            if slot.as_deref().is_some_and(&mut matches) {
                *slot = None;
                cleared += 1;
            }
        }
    });
    cleared
}

/// A copy of the shuffle's slots, or `None` when it is not registered.
pub(crate) fn snapshot<S: SlotStore + ?Sized>(store: &S, shuffle_id: usize) -> Option<Slots> {
    store.with_slots(shuffle_id, |slots| slots.clone())
}

/// A set of shuffle ids with a fetch in flight.
pub(crate) trait FetchMarks {
    /// Adds the id. Returns whether it was absent.
    fn insert(&self, shuffle_id: usize) -> bool;
    fn remove(&self, shuffle_id: usize);
    fn contains(&self, shuffle_id: usize) -> bool;
}

impl FetchMarks for DashSet<usize> {
    fn insert(&self, shuffle_id: usize) -> bool {
        DashSet::insert(self, shuffle_id)
    }

    fn remove(&self, shuffle_id: usize) {
        DashSet::remove(self, &shuffle_id);
    }

    fn contains(&self, shuffle_id: usize) -> bool {
        DashSet::contains(self, &shuffle_id)
    }
}

/// Proof that the caller is the one fetching a shuffle. Dropping it clears the mark,
/// including when the fetch fails, so waiters never spin on a mark nobody will clear.
pub(crate) struct FetchClaim<'a, M: FetchMarks + ?Sized> {
    marks: &'a M,
    shuffle_id: usize,
}

impl<M: FetchMarks + ?Sized> Drop for FetchClaim<'_, M> {
    fn drop(&mut self) {
        self.marks.remove(self.shuffle_id);
    }
}

/// Claims the right to fetch `shuffle_id`, or `None` when another caller already has it.
pub(crate) fn claim_fetch<M: FetchMarks + ?Sized>(
    marks: &M,
    shuffle_id: usize,
) -> Option<FetchClaim<'_, M>> {
    // Lazy on purpose: building a claim that is then dropped would clear the other
    // claimant's mark.
    marks
        .insert(shuffle_id)
        .then(|| FetchClaim { marks, shuffle_id })
}

/// Whether some caller is still fetching `shuffle_id`.
pub(crate) fn fetch_pending<M: FetchMarks + ?Sized>(marks: &M, shuffle_id: usize) -> bool {
    marks.contains(shuffle_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uri(n: u8) -> String {
        format!("http://10.0.0.{n}:9000")
    }

    #[test]
    fn test_stale_clear_kept() {
        let store: DashMap<usize, Slots> = DashMap::new();
        register_shuffle(&store, 0, 1);
        register_output(&store, 0, 0, uri(2)).unwrap();
        assert_eq!(clear_if_holds(&store, 0, 0, &uri(1)), Some(false));
        assert_eq!(snapshot(&store, 0), Some(vec![Some(uri(2))]));
    }

    #[test]
    fn test_clear_matching() {
        let store: DashMap<usize, Slots> = DashMap::new();
        register_shuffle(&store, 0, 2);
        register_output(&store, 0, 1, uri(1)).unwrap();
        assert_eq!(clear_if_holds(&store, 0, 1, &uri(1)), Some(true));
        assert_eq!(snapshot(&store, 0), Some(vec![None, None]));
        assert_eq!(clear_if_holds(&store, 9, 0, &uri(1)), None);
    }

    #[test]
    fn test_register_twice() {
        let store: DashMap<usize, Slots> = DashMap::new();
        assert!(register_shuffle(&store, 0, 2));
        register_output(&store, 0, 0, uri(1)).unwrap();
        assert!(
            !register_shuffle(&store, 0, 2),
            "second call must not reset"
        );
        assert_eq!(snapshot(&store, 0), Some(vec![Some(uri(1)), None]));
    }

    #[test]
    fn test_register_errors() {
        let store: DashMap<usize, Slots> = DashMap::new();
        assert!(matches!(
            register_output(&store, 3, 0, uri(1)),
            Err(MapOutputError::ShuffleIdNotFound(3))
        ));
        register_shuffle(&store, 3, 1);
        assert!(matches!(
            register_output(&store, 3, 5, uri(1)),
            Err(MapOutputError::MapIdOutOfBounds { map_id: 5, .. })
        ));
    }

    #[test]
    fn test_claim_exclusive() {
        let marks: DashSet<usize> = DashSet::new();
        let first = claim_fetch(&marks, 1).expect("first claim");
        assert!(claim_fetch(&marks, 1).is_none());
        assert!(fetch_pending(&marks, 1));
        drop(first);
        assert!(!fetch_pending(&marks, 1));
        assert!(claim_fetch(&marks, 1).is_some());
    }
}

/// Models run with `RUSTFLAGS="--cfg atomic_loom" cargo test --release -p atomic-data loom_`.
///
/// They call the functions above over a store whose lock is a `loom` mutex. What they
/// establish: for every interleaving of the threads, the per-entry operations compose
/// without losing an update or a mark. What they do not establish: that `DashMap`'s shard
/// locking honours the per-entry contract (it is a dependency, not modelled), nor anything
/// about the network fetch itself.
#[cfg(all(test, atomic_loom))]
mod loom_models {
    use std::collections::{HashMap, HashSet};

    use loom::sync::{Arc, Mutex};
    use loom::thread;

    use super::*;

    #[derive(Default)]
    struct LoomStore(Mutex<HashMap<usize, Slots>>);

    impl SlotStore for LoomStore {
        fn with_slots<R>(&self, shuffle_id: usize, f: impl FnOnce(&mut Slots) -> R) -> Option<R> {
            self.0.lock().unwrap().get_mut(&shuffle_id).map(f)
        }

        fn for_each_slots(&self, f: &mut dyn FnMut(&mut Slots)) {
            // One hold for the whole walk: stricter than a sharded map, which is safe for
            // models that only assert per-entry atomicity.
            for slots in self.0.lock().unwrap().values_mut() {
                f(slots);
            }
        }

        fn insert_if_absent(&self, shuffle_id: usize, slots: Slots) -> bool {
            let mut map = self.0.lock().unwrap();
            if map.contains_key(&shuffle_id) {
                return false;
            }
            map.insert(shuffle_id, slots);
            true
        }

        fn replace(&self, shuffle_id: usize, slots: Slots) {
            self.0.lock().unwrap().insert(shuffle_id, slots);
        }
    }

    #[derive(Default)]
    struct LoomMarks(Mutex<HashSet<usize>>);

    impl FetchMarks for LoomMarks {
        fn insert(&self, shuffle_id: usize) -> bool {
            self.0.lock().unwrap().insert(shuffle_id)
        }

        fn remove(&self, shuffle_id: usize) {
            self.0.lock().unwrap().remove(&shuffle_id);
        }

        fn contains(&self, shuffle_id: usize) -> bool {
            self.0.lock().unwrap().contains(&shuffle_id)
        }
    }

    fn uri(name: &str) -> String {
        format!("http://{name}:9000")
    }

    #[test]
    fn loom_stale_clear_never_wipes_new() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            register_shuffle(&*store, 0, 1);
            register_output(&*store, 0, 0, uri("old")).unwrap();

            let registrar = {
                let store = Arc::clone(&store);
                thread::spawn(move || register_output(&*store, 0, 0, uri("new")).unwrap())
            };
            let reaper = {
                let store = Arc::clone(&store);
                thread::spawn(move || clear_if_holds(&*store, 0, 0, &uri("old")))
            };
            registrar.join().unwrap();
            reaper.join().unwrap();

            assert_eq!(snapshot(&*store, 0), Some(vec![Some(uri("new"))]));
        });
    }

    #[test]
    fn loom_register_keeps_other_slots() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            register_shuffle(&*store, 0, 2);

            let handles: Vec<_> = (0..2)
                .map(|map_id| {
                    let store = Arc::clone(&store);
                    thread::spawn(move || {
                        register_output(&*store, 0, map_id, uri(&format!("w{map_id}"))).unwrap();
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }

            assert_eq!(
                snapshot(&*store, 0),
                Some(vec![Some(uri("w0")), Some(uri("w1"))])
            );
        });
    }

    #[test]
    fn loom_register_shuffle_keeps_output() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            let first = {
                let store = Arc::clone(&store);
                thread::spawn(move || register_shuffle(&*store, 0, 1))
            };
            let second = {
                let store = Arc::clone(&store);
                thread::spawn(move || {
                    register_shuffle(&*store, 0, 1);
                    register_output(&*store, 0, 0, uri("w")).unwrap();
                })
            };
            first.join().unwrap();
            second.join().unwrap();

            assert_eq!(snapshot(&*store, 0), Some(vec![Some(uri("w"))]));
        });
    }

    #[test]
    fn loom_host_clear_counts_exactly() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            register_shuffle(&*store, 0, 2);
            register_output(&*store, 0, 0, uri("dead")).unwrap();

            let reaper = {
                let store = Arc::clone(&store);
                thread::spawn(move || clear_where(&*store, |u| u == uri("dead")))
            };
            let registrar = {
                let store = Arc::clone(&store);
                thread::spawn(move || register_output(&*store, 0, 1, uri("dead")).unwrap())
            };
            let cleared = reaper.join().unwrap();
            registrar.join().unwrap();

            let left = snapshot(&*store, 0).unwrap();
            assert_eq!(left[0], None);
            match left[1] {
                Some(_) => assert_eq!(cleared, 1, "registered after the sweep"),
                None => assert_eq!(cleared, 2, "registered before the sweep"),
            }
        });
    }

    #[test]
    fn loom_snapshot_never_torn() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            register_shuffle(&*store, 0, 2);

            let writer = {
                let store = Arc::clone(&store);
                thread::spawn(move || {
                    store.replace(0, vec![Some(uri("a")), Some(uri("b"))]);
                })
            };
            let seen = snapshot(&*store, 0).unwrap();
            writer.join().unwrap();

            assert_eq!(seen.len(), 2);
            assert!(seen == [None, None] || seen == [Some(uri("a")), Some(uri("b"))]);
        });
    }

    /// The shape of `get_server_uris` on a non-master: claim the fetch or wait for the
    /// claimant, then read the slots. `publish` says whether the claimant's fetch succeeds.
    fn get_slots(store: &LoomStore, marks: &LoomMarks, publish: bool) -> Option<Slots> {
        if let Some(slots) = snapshot(store, 0) {
            return Some(slots);
        }
        match claim_fetch(marks, 0) {
            Some(_claim) => {
                if publish {
                    store.replace(0, vec![Some(uri("master"))]);
                }
                snapshot(store, 0)
            }
            None => {
                while fetch_pending(marks, 0) {
                    thread::yield_now();
                }
                snapshot(store, 0)
            }
        }
    }

    #[test]
    fn loom_fetch_waiter_sees_result() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            let marks = Arc::new(LoomMarks::default());

            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let (store, marks) = (Arc::clone(&store), Arc::clone(&marks));
                    thread::spawn(move || get_slots(&store, &marks, true))
                })
                .collect();
            for handle in handles {
                assert_eq!(handle.join().unwrap(), Some(vec![Some(uri("master"))]));
            }
            assert!(!fetch_pending(&*marks, 0), "no mark left behind");
        });
    }

    #[test]
    fn loom_failed_fetch_releases_waiter() {
        loom::model(|| {
            let store = Arc::new(LoomStore::default());
            let marks = Arc::new(LoomMarks::default());

            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let (store, marks) = (Arc::clone(&store), Arc::clone(&marks));
                    thread::spawn(move || get_slots(&store, &marks, false))
                })
                .collect();
            for handle in handles {
                assert_eq!(handle.join().unwrap(), None);
            }
            assert!(
                !fetch_pending(&*marks, 0),
                "failed fetch must clear the mark"
            );
        });
    }
}
