//! The worker-side [`StageInput`]: stage readers fetch the buckets that upstream stage tasks
//! stored in the workers' shuffle stores.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::Arc;

use atomic_data::distributed::{FetchFailedInfo, SqlStageInputRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt, TryStreamExt};

use super::frames::unpack_frames;
use crate::stages::{BatchStream, StageInput, decode_ipc_blob};

/// Why a bucket fetch failed.
#[derive(Debug, thiserror::Error)]
pub enum BucketFetchError {
    /// One map output could not be read: its server is gone, restarted without it, or the
    /// bucket is corrupt. The scheduler reruns that map task.
    #[error("{}", .0.to_line())]
    Lost(FetchFailedInfo),

    #[error("shuffle fetch failed: {0}")]
    Other(String),
}

/// Where a stage task reads upstream buckets from.
///
/// The production source is the worker's `ShuffleFetcher`; tests substitute an in-memory one.
pub trait BucketSource: Send + Sync + Debug {
    /// The bytes every map output of `input` holds for `bucket`, indexed by map task. An output
    /// that is registered but holds nothing for the bucket is an empty `Vec`; an output that
    /// cannot be read at all is an error, never an empty `Vec`.
    fn fetch<'a>(
        &'a self,
        input: &'a SqlStageInputRef,
        bucket: u32,
    ) -> BoxFuture<'a, std::result::Result<Vec<Vec<u8>>, BucketFetchError>>;
}

/// A [`StageInput`] over a [`BucketSource`], bound to the locations of one task's inputs.
///
/// Bucket `b` of stage `s` is the rows every map task of `s` routed to `b`, in map-task order.
pub struct ShuffleStageInput {
    source: Arc<dyn BucketSource>,
    inputs: HashMap<u32, Arc<SqlStageInputRef>>,
}

impl ShuffleStageInput {
    pub fn new(source: Arc<dyn BucketSource>, inputs: &[SqlStageInputRef]) -> Self {
        Self {
            source,
            inputs: inputs
                .iter()
                .map(|input| (input.stage_id, Arc::new(input.clone())))
                .collect(),
        }
    }
}

impl Debug for ShuffleStageInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShuffleStageInput")
            .field("stages", &self.inputs.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl StageInput for ShuffleStageInput {
    fn read(&self, stage_id: u32, bucket: u32) -> Result<BatchStream> {
        let input = self.inputs.get(&stage_id).cloned().ok_or_else(|| {
            DataFusionError::Execution(format!(
                "stage plan reads stage {stage_id}, which the task has no input for"
            ))
        })?;
        let source = Arc::clone(&self.source);
        let fetched = stream::once(async move {
            let outputs = source
                .fetch(&input, bucket)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Ok::<_, DataFusionError>(stream::iter(
                outputs
                    .into_iter()
                    .enumerate()
                    .map(move |(map_id, bytes)| decode_output(&input, map_id, &bytes)),
            ))
        });
        Ok(fetched
            .try_flatten()
            .map_ok(|batches| stream::iter(batches.into_iter().map(Ok)))
            .try_flatten()
            .boxed())
    }
}

/// Decode one map output's bucket. A bucket that does not decode is as lost as one that cannot
/// be reached: rerunning the map task rewrites it.
fn decode_output(
    input: &SqlStageInputRef,
    map_id: usize,
    bytes: &[u8],
) -> Result<Vec<RecordBatch>> {
    let lost = |reason: String| {
        log::error!(
            "stage {} map {map_id}: unreadable bucket: {reason}",
            input.stage_id
        );
        DataFusionError::External(Box::new(BucketFetchError::Lost(FetchFailedInfo {
            shuffle_id: input.shuffle_id,
            map_id,
            server_uri: input
                .locations
                .get(map_id)
                .cloned()
                .flatten()
                .unwrap_or_default(),
        })))
    };
    let mut batches = Vec::new();
    for blob in unpack_frames(bytes).map_err(|e| lost(e.to_string()))? {
        batches.extend(decode_ipc_blob(blob).map_err(|e| lost(e.to_string()))?);
    }
    Ok(batches)
}
