//! Deterministic crash injection for the batch commit protocol.
//!
//! A [`CrashInjector`] is armed with one [`CrashPoint`]; the first time execution reaches
//! that point it returns [`StructuredError::InjectedCrash`], which stops the batch exactly
//! where a process death would. Tests then rebuild the query from the same checkpoint
//! directory and compare the committed output with an uninterrupted run. Production code
//! never arms an injector, so every `hit` is a no-op.

use parking_lot::Mutex;

use crate::errors::{StructuredError, StructuredResult};

/// A named point in the per-batch commit sequence where a crash can be injected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// The batch is computed and its state staged; nothing has reached the sink.
    BeforeSink,
    /// The sink has the batch's output; the checkpoint does not yet record the batch.
    AfterSink,
    /// The checkpoint write is cut short: a truncated temporary file is left behind and
    /// the previous committed checkpoint stays authoritative.
    TruncatedCheckpoint,
    /// The checkpoint is durable; the source has not yet been told the batch committed.
    AfterCommit,
}

/// Arms at most one [`CrashPoint`]; it fires once and then disarms.
#[derive(Debug, Default)]
pub struct CrashInjector {
    /// The armed point and how many arrivals at it to let through first.
    armed: Mutex<Option<(CrashPoint, usize)>>,
}

impl CrashInjector {
    /// An injector that crashes the first time `point` is reached.
    pub fn at(point: CrashPoint) -> Self {
        CrashInjector::at_nth(point, 0)
    }

    /// An injector that lets `skip` arrivals at `point` pass, then crashes on the next
    /// one: `at_nth(point, 2)` crashes the third batch.
    pub fn at_nth(point: CrashPoint, skip: usize) -> Self {
        CrashInjector {
            armed: Mutex::new(Some((point, skip))),
        }
    }

    /// Whether this arrival at `point` is the armed one; disarms the injector when it is.
    pub(crate) fn fires(&self, point: CrashPoint) -> bool {
        let mut armed = self.armed.lock();
        match armed.as_mut() {
            Some((p, skip)) if *p == point => {
                if *skip == 0 {
                    *armed = None;
                    true
                } else {
                    *skip -= 1;
                    false
                }
            }
            _ => false,
        }
    }

    /// Return an injected-crash error when `point` is the armed point.
    pub(crate) fn hit(&self, point: CrashPoint) -> StructuredResult<()> {
        if self.fires(point) {
            return Err(StructuredError::InjectedCrash(point));
        }
        Ok(())
    }
}
