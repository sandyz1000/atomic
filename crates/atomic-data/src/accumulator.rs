use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::distributed::{WireDecode, WireEncode};
use crate::error::DataResult;

static NEXT_ACCUMULATOR_ID: AtomicUsize = AtomicUsize::new(1);

pub fn next_accumulator_id() -> usize {
    NEXT_ACCUMULATOR_ID.fetch_add(1, Ordering::SeqCst)
}

// Workers accumulate deltas here during task execution. NativeBackend serialises
// and returns them in TaskResultEnvelope::accumulator_deltas after the op loop.
thread_local! {
    static ACCUMULATOR_DELTAS: RefCell<Vec<(usize, Vec<u8>)>> = const { RefCell::new(Vec::new()) };
}

/// Record a rkyv-encoded delta for accumulator `id` in the task-local registry.
/// Called by `Accumulator::add` inside `#[task]` functions.
///
/// Every call is kept as its own entry, in call order; the driver folds them into the
/// accumulator one by one with the merge function registered for `id`.
pub fn add_delta(id: usize, delta_bytes: Vec<u8>) {
    ACCUMULATOR_DELTAS.with(|d| d.borrow_mut().push((id, delta_bytes)));
}

/// Drain and return all pending deltas accumulated during the current task, in the order
/// they were added. Called by `NativeBackend::execute` after the op loop.
pub fn drain_deltas() -> Vec<(usize, Vec<u8>)> {
    ACCUMULATOR_DELTAS.with(|d| std::mem::take(&mut *d.borrow_mut()))
}

/// A distributed accumulator.
///
/// On the driver, created by `Context::accumulator(init)`. On workers, task code calls
/// `accumulator.try_add(delta)` which stores the delta in the task-local registry.
/// After the task finishes, `NativeBackend` serialises all deltas and returns them in
/// `TaskResultEnvelope::accumulator_deltas`. The driver scheduler merges them via
/// the registered merge function into the driver-side value.
///
/// Read the current (driver-side) value with `accumulator.value()`.
#[derive(Debug, Clone)]
pub struct Accumulator<T> {
    pub id: usize,
    _phantom: PhantomData<T>,
}

impl<T> Accumulator<T>
where
    T: WireEncode + WireDecode,
{
    pub fn new(id: usize) -> Self {
        Accumulator {
            id,
            _phantom: PhantomData,
        }
    }

    /// Accumulate a delta from inside a `#[task]` function (worker side).
    ///
    /// Each call is recorded; the driver-side merge function folds every delta into the
    /// accumulator, so two `add` calls in one task contribute both values.
    ///
    /// # Errors
    ///
    /// Fails if `delta` cannot be encoded for the wire; nothing is recorded in that case.
    pub fn try_add(&self, delta: T) -> DataResult<()> {
        add_delta(self.id, delta.encode_wire()?);
        Ok(())
    }
}

/// A type-erased merge function: takes `(current_bytes, delta_bytes)` and returns
/// merged bytes, or an error if the delta could not be decoded/re-encoded.
/// Registered once per accumulator at `Context::accumulator()` time.
///
/// A delta arrives over the network from a worker, so a malformed payload (stale
/// binary, transport corruption) must be a recoverable error on the driver, not a
/// panic that takes down the whole process.
pub type MergeFn = Box<dyn Fn(Vec<u8>, Vec<u8>) -> DataResult<Vec<u8>> + Send + Sync>;

/// Type-safe helper to build a `MergeFn` from a user-supplied `Fn(T, T) -> T`.
pub fn make_merge_fn<T, F>(merge: F) -> MergeFn
where
    T: WireEncode + WireDecode,
    F: Fn(T, T) -> T + Send + Sync + 'static,
{
    Box::new(move |cur_bytes: Vec<u8>, delta_bytes: Vec<u8>| {
        let cur = T::decode_wire(&cur_bytes)?;
        let delta = T::decode_wire(&delta_bytes)?;
        merge(cur, delta).encode_wire()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_try_add_records() {
        let _ = drain_deltas();
        let acc = Accumulator::<i64>::new(next_accumulator_id());
        acc.try_add(3).unwrap();
        acc.try_add(4).unwrap();
        let deltas = drain_deltas();
        assert_eq!(deltas.len(), 2);
        assert!(deltas.iter().all(|(id, _)| *id == acc.id));
    }

    #[test]
    fn test_bad_delta_merge() {
        let merge = make_merge_fn::<i64, _>(|a, b| a + b);
        let current = 1i64.encode_wire().unwrap();
        // A delta from a stale worker that does not decode is an error, not a panic.
        assert!(merge(current, vec![1, 2, 3]).is_err());
    }
}
