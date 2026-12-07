//! The per-engine half of the batch commit protocol.
//!
//! An engine processes a batch into *staged* state, the runner writes the batch's output
//! to the sink under its batch id, and only then does the engine [`commit`](BatchCommit::commit):
//! one atomic checkpoint records the batch id, the source offsets and the state together.
//! A batch is replayed after a restart exactly when no checkpoint names it, so sinks that
//! overwrite by batch id see no duplicates and no gaps.
//!
//! [`BatchCommit`] owns the source-offset and batch-id bookkeeping shared by every engine;
//! the engine itself owns its state bytes.

use std::sync::Arc;

use parking_lot::Mutex;

use crate::checkpoint::{CheckpointStore, CommitRecord};
use crate::errors::StructuredResult;
use crate::source::StreamSource;

#[derive(Default)]
struct Committed {
    batch_id: Option<u64>,
    offsets: Option<Vec<u8>>,
}

pub(crate) struct BatchCommit {
    store: Option<CheckpointStore>,
    source: Arc<dyn StreamSource>,
    committed: Mutex<Committed>,
    /// Source offsets captured after the current batch read its input.
    staged_offsets: Mutex<Option<Vec<u8>>>,
}

impl BatchCommit {
    /// Load the last committed record (if a store is configured), reposition the source
    /// after it, and return the engine state bytes it carried.
    pub(crate) fn open(
        store: Option<CheckpointStore>,
        source: Arc<dyn StreamSource>,
    ) -> StructuredResult<(Self, Option<Vec<u8>>)> {
        let record = match &store {
            Some(s) => s.load()?,
            None => None,
        };
        let (committed, state) = match record {
            Some(rec) => {
                if let Some(offsets) = &rec.offsets {
                    source.restore_offsets(offsets)?;
                }
                (
                    Committed {
                        batch_id: Some(rec.batch_id),
                        offsets: rec.offsets,
                    },
                    Some(rec.state),
                )
            }
            None => (
                Committed {
                    batch_id: None,
                    offsets: source.checkpoint_offsets(),
                },
                None,
            ),
        };
        Ok((
            BatchCommit {
                store,
                source,
                committed: Mutex::new(committed),
                staged_offsets: Mutex::new(None),
            },
            state,
        ))
    }

    /// Id of the last committed batch, or `None` before the first commit.
    pub(crate) fn committed_batch_id(&self) -> Option<u64> {
        self.committed.lock().batch_id
    }

    /// Capture the source position after the current batch has read its input.
    pub(crate) fn stage_offsets(&self) {
        *self.staged_offsets.lock() = self.source.checkpoint_offsets();
    }

    /// Durably record `batch_id`, the staged source offsets and `state`. A failed write
    /// leaves the previous commit authoritative.
    pub(crate) fn commit(
        &self,
        batch_id: u64,
        state: impl FnOnce() -> StructuredResult<Vec<u8>>,
    ) -> StructuredResult<()> {
        let offsets = self.staged_offsets.lock().take();
        if let Some(store) = &self.store {
            store.save(&CommitRecord {
                batch_id,
                offsets: offsets.clone(),
                state: state()?,
            })?;
        }
        let mut committed = self.committed.lock();
        committed.batch_id = Some(batch_id);
        committed.offsets = offsets;
        Ok(())
    }

    /// Discard the staged batch: reposition the source at the last committed offsets so
    /// the same rows are produced again.
    pub(crate) fn abort(&self) {
        *self.staged_offsets.lock() = None;
        let offsets = self.committed.lock().offsets.clone();
        if let Some(offsets) = offsets
            && let Err(e) = self.source.restore_offsets(&offsets)
        {
            log::error!("could not rewind source after a failed batch: {e}");
        }
    }
}
