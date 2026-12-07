//! Late-bound stage inputs.
//!
//! A serialized stage plan names the upstream stage it reads (`stage_id`) but never says where
//! the bytes live. At execution time the executor installs a [`StageInput`] in the task's
//! `SessionConfig`; [`StageReaderExec`](super::StageReaderExec) looks it up and asks it for a
//! bucket. This keeps the plan location-independent, so the same bytes run on any worker.

use std::collections::HashMap;
use std::fmt::Debug;
use std::io::Cursor;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionConfig;
use futures::stream::{self, BoxStream};

/// A stream of decoded batches for one bucket of one upstream stage.
pub type BatchStream = BoxStream<'static, Result<RecordBatch>>;

/// Supplies the batches an upstream stage produced for one output bucket.
///
/// `bucket` is the reader's output partition index. Bucket `b` holds the rows every map task of
/// `stage_id` routed to bucket `b`, in map-task order. An implementation backed by Atomic's
/// shuffle store fetches the Arrow IPC blobs of that bucket from each map output and decodes them
/// with [`decode_ipc_blob`].
pub trait StageInput: Send + Sync + Debug {
    fn read(&self, stage_id: u32, bucket: u32) -> Result<BatchStream>;
}

/// The `SessionConfig` extension that carries the active [`StageInput`].
///
/// `SessionConfig::with_extension` stores sized types only, so the trait object is wrapped.
#[derive(Debug, Clone)]
pub struct StageInputHandle(pub Arc<dyn StageInput>);

/// Install `input` in `config` so readers executing under it can resolve their buckets.
pub fn install_stage_input(config: SessionConfig, input: Arc<dyn StageInput>) -> SessionConfig {
    config.with_extension(Arc::new(StageInputHandle(input)))
}

/// Decode one Arrow IPC stream blob produced by [`StageWriterExec`](super::StageWriterExec).
pub fn decode_ipc_blob(blob: &[u8]) -> Result<Vec<RecordBatch>> {
    let reader = StreamReader::try_new(Cursor::new(blob), None)?;
    reader
        .map(|batch| batch.map_err(DataFusionError::from))
        .collect()
}

type BlobKey = (u32, u32);
type Blobs = Vec<(u32, Vec<u8>)>;

/// A [`StageInput`] that keeps every blob in memory, for tests and the local runner.
///
/// Blobs are stored as written (Arrow IPC bytes) and decoded on read, so the in-process path
/// exercises the same bytes a shuffle store would carry.
#[derive(Debug, Default)]
pub struct InMemoryStageInput {
    blobs: Mutex<HashMap<BlobKey, Blobs>>,
}

impl InMemoryStageInput {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `blob` as map task `task`'s output for `(stage_id, bucket)`.
    pub fn put(&self, stage_id: u32, task: u32, bucket: u32, blob: Vec<u8>) {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((stage_id, bucket))
            .or_default()
            .push((task, blob));
    }

    /// Number of blobs stored for `(stage_id, bucket)`.
    pub fn blob_count(&self, stage_id: u32, bucket: u32) -> usize {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(stage_id, bucket))
            .map_or(0, Vec::len)
    }
}

impl StageInput for InMemoryStageInput {
    fn read(&self, stage_id: u32, bucket: u32) -> Result<BatchStream> {
        let mut blobs = self
            .blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(stage_id, bucket))
            .cloned()
            .unwrap_or_default();
        // Map-task order, so a reader sees a deterministic sequence.
        blobs.sort_by_key(|(task, _)| *task);
        let batches = blobs
            .iter()
            .map(|(_, blob)| decode_ipc_blob(blob))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::pin(stream::iter(
            batches.into_iter().flatten().map(Ok),
        )))
    }
}
