//! The stage root: [`StageWriterExec`].
//!
//! A stage's tasks each execute one partition of the plan under the writer. The writer turns the
//! task's rows into Arrow IPC blobs, one per output bucket, which the executor stores in the
//! shuffle store. A later stage reads them back through
//! [`StageReaderExec`](super::StageReaderExec).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{ArrayRef, LargeBinaryArray, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::{StreamExt, stream};

use super::stable_hash::{bucket_for, stable_hash_arrays};

/// The most buckets a stage output may declare. A plan arrives as bytes, so the count is not
/// trusted: an unbounded one would allocate per-bucket state for billions of buckets.
pub(crate) const MAX_OUTPUT_BUCKETS: usize = 1 << 20;

/// Default buffered bytes at which a task flushes its pending buckets as IPC blobs.
const DEFAULT_FLUSH_BYTES: usize = 16 * 1024 * 1024;

/// How a stage's output rows are routed to buckets.
///
/// The bucket count is the partition count of the matching
/// [`StageReaderExec`](super::StageReaderExec).
#[derive(Debug, Clone)]
pub enum OutputPartitioning {
    /// Rows go to bucket `bucket_for(stable_hash(exprs), buckets)`. The hash is the build
    /// independent function of [`stable_hash`](super::stable_hash), so every writer feeding one
    /// downstream operator agrees on a key's bucket whatever its CPU. Every map task writes every
    /// bucket.
    Hash {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        buckets: usize,
    },
    /// Map task `t` writes only bucket `t`. Preserves per-partition row order, which a
    /// `SortPreservingMergeExec` reader depends on.
    Passthrough { buckets: usize },
    /// Every map task writes bucket 0. Used for broadcast build sides.
    Single,
    /// The query's final stage. Batches pass through unchanged and nothing is bucketed.
    Result,
}

impl OutputPartitioning {
    /// The number of buckets (reader partitions) this output produces.
    pub fn buckets(&self) -> usize {
        match self {
            Self::Hash { buckets, .. } | Self::Passthrough { buckets } => *buckets,
            Self::Single | Self::Result => 1,
        }
    }
}

impl fmt::Display for OutputPartitioning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hash { exprs, buckets } => {
                let exprs = exprs
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(f, "hash([{exprs}], {buckets})")
            }
            Self::Passthrough { buckets } => write!(f, "passthrough({buckets})"),
            Self::Single => write!(f, "single"),
            Self::Result => write!(f, "result"),
        }
    }
}

/// Compression applied to each IPC blob. Readers detect it from the IPC stream itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IpcCompression {
    #[default]
    None,
    Lz4,
    Zstd,
}

impl IpcCompression {
    fn to_arrow(self) -> Option<CompressionType> {
        match self {
            Self::None => None,
            Self::Lz4 => Some(CompressionType::LZ4_FRAME),
            Self::Zstd => Some(CompressionType::ZSTD),
        }
    }

    pub(crate) fn to_wire(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Lz4 => 1,
            Self::Zstd => 2,
        }
    }

    pub(crate) fn from_wire(value: u32) -> Result<Self> {
        match value {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Zstd),
            other => Err(DataFusionError::Internal(format!(
                "unknown IPC compression code {other}"
            ))),
        }
    }
}

/// The schema of a non-final [`StageWriterExec`] output: `(bucket, blob)` rows.
///
/// Each row is one Arrow IPC stream holding the batches routed to `bucket`.
pub fn blob_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("bucket", DataType::UInt32, false),
            Field::new("blob", DataType::LargeBinary, false),
        ]))
    }))
}

/// Split a [`blob_schema`] batch into `(bucket, ipc_bytes)` pairs.
pub fn blob_rows(batch: &RecordBatch) -> Result<Vec<(u32, &[u8])>> {
    let buckets = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .ok_or_else(|| DataFusionError::Internal("blob batch: bucket is not UInt32".into()))?;
    let blobs = batch
        .column(1)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| DataFusionError::Internal("blob batch: blob is not LargeBinary".into()))?;
    Ok((0..batch.num_rows())
        .map(|row| (buckets.value(row), blobs.value(row)))
        .collect())
}

/// Root of a stage plan. Executes its input and emits [`blob_schema`] rows, or passes batches
/// through unchanged for [`OutputPartitioning::Result`].
#[derive(Debug)]
pub struct StageWriterExec {
    stage_id: u32,
    input: Arc<dyn ExecutionPlan>,
    output: OutputPartitioning,
    compression: IpcCompression,
    flush_bytes: usize,
    properties: Arc<PlanProperties>,
}

impl StageWriterExec {
    pub fn new(
        stage_id: u32,
        input: Arc<dyn ExecutionPlan>,
        output: OutputPartitioning,
        compression: IpcCompression,
    ) -> Self {
        let properties = match output {
            OutputPartitioning::Result => Arc::clone(input.properties()),
            _ => Arc::new(PlanProperties::new(
                EquivalenceProperties::new(blob_schema()),
                Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
                input.pipeline_behavior(),
                input.boundedness(),
            )),
        };
        Self {
            stage_id,
            input,
            output,
            compression,
            flush_bytes: DEFAULT_FLUSH_BYTES,
            properties,
        }
    }

    /// Buffer at most about `bytes` of rows before emitting blobs. Smaller values give more,
    /// smaller blobs per bucket. The setting is local: it is not part of the encoded plan.
    pub fn with_flush_bytes(mut self, bytes: usize) -> Self {
        self.flush_bytes = bytes;
        self
    }

    pub fn stage_id(&self) -> u32 {
        self.stage_id
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn output(&self) -> &OutputPartitioning {
        &self.output
    }

    pub fn compression(&self) -> IpcCompression {
        self.compression
    }
}

impl DisplayAs for StageWriterExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StageWriterExec: stage={}, output={}",
            self.stage_id, self.output
        )?;
        if self.compression != IpcCompression::None {
            write!(f, ", compression={:?}", self.compression)?;
        }
        Ok(())
    }
}

impl ExecutionPlan for StageWriterExec {
    fn name(&self) -> &str {
        "StageWriterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "StageWriterExec takes exactly one child".into(),
            ));
        }
        Ok(Arc::new(
            Self::new(
                self.stage_id,
                children.swap_remove(0),
                self.output.clone(),
                self.compression,
            )
            .with_flush_bytes(self.flush_bytes),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        if matches!(self.output, OutputPartitioning::Result) {
            return Ok(input);
        }
        let state = WriteState {
            input_schema: self.input.schema(),
            input,
            router: Router::new(&self.output, partition)?,
            compression: self.compression,
            flush_bytes: self.flush_bytes,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            finished: false,
        };
        let blobs = stream::try_unfold(state, |mut state| async move {
            Ok(state.next_blob_batch().await?.map(|batch| (batch, state)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            blob_schema(),
            blobs,
        )))
    }
}

enum Router {
    Hash {
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        buckets: usize,
    },
    Fixed(u32),
}

impl Router {
    fn new(output: &OutputPartitioning, partition: usize) -> Result<Self> {
        match output {
            OutputPartitioning::Hash { exprs, buckets } => {
                if *buckets == 0 || *buckets > MAX_OUTPUT_BUCKETS {
                    return Err(DataFusionError::Internal(format!(
                        "hash output needs between 1 and {MAX_OUTPUT_BUCKETS} buckets, got {buckets}"
                    )));
                }
                Ok(Self::Hash {
                    exprs: exprs.clone(),
                    buckets: *buckets,
                })
            }
            OutputPartitioning::Passthrough { .. } => Ok(Self::Fixed(bucket_id(partition)?)),
            OutputPartitioning::Single => Ok(Self::Fixed(0)),
            OutputPartitioning::Result => Err(DataFusionError::Internal(
                "a result stage does not route rows to buckets".into(),
            )),
        }
    }

    fn route(&mut self, batch: RecordBatch, mut sink: impl FnMut(u32, RecordBatch)) -> Result<()> {
        match self {
            Self::Fixed(bucket) => {
                sink(*bucket, batch);
                Ok(())
            }
            Self::Hash { exprs, buckets } => {
                let keys = exprs
                    .iter()
                    .map(|expr| expr.evaluate(&batch)?.into_array(batch.num_rows()))
                    .collect::<Result<Vec<ArrayRef>>>()?;
                let hashes = stable_hash_arrays(&keys, batch.num_rows())?;
                let mut rows: Vec<Vec<u32>> = vec![Vec::new(); *buckets];
                for (row, hash) in hashes.into_iter().enumerate() {
                    rows[bucket_for(hash, *buckets)].push(row_index(row)?);
                }
                let all_in_one = rows.iter().filter(|r| !r.is_empty()).count() == 1;
                for (bucket, indices) in rows.into_iter().enumerate() {
                    if indices.is_empty() {
                        continue;
                    }
                    let part = if all_in_one {
                        batch.clone()
                    } else {
                        take_record_batch(&batch, &UInt32Array::from(indices))?
                    };
                    sink(bucket_id(bucket)?, part);
                }
                Ok(())
            }
        }
    }
}

fn row_index(row: usize) -> Result<u32> {
    u32::try_from(row)
        .map_err(|_| DataFusionError::Internal(format!("row index {row} exceeds u32")))
}

fn bucket_id(bucket: usize) -> Result<u32> {
    u32::try_from(bucket)
        .map_err(|_| DataFusionError::Internal(format!("bucket index {bucket} exceeds u32")))
}

struct WriteState {
    input_schema: SchemaRef,
    input: SendableRecordBatchStream,
    router: Router,
    compression: IpcCompression,
    flush_bytes: usize,
    pending: BTreeMap<u32, Vec<RecordBatch>>,
    pending_bytes: usize,
    finished: bool,
}

impl WriteState {
    /// Pull input until enough is buffered, then emit the buffered buckets as one batch of blobs.
    async fn next_blob_batch(&mut self) -> Result<Option<RecordBatch>> {
        while !self.finished {
            match self.input.next().await.transpose()? {
                Some(batch) if batch.num_rows() == 0 => {}
                Some(batch) => {
                    let pending = &mut self.pending;
                    let bytes = &mut self.pending_bytes;
                    self.router.route(batch, |bucket, part| {
                        *bytes += part.get_array_memory_size();
                        pending.entry(bucket).or_default().push(part);
                    })?;
                    if self.pending_bytes >= self.flush_bytes {
                        return self.flush().map(Some);
                    }
                }
                None => self.finished = true,
            }
        }
        if self.pending.is_empty() {
            Ok(None)
        } else {
            self.flush().map(Some)
        }
    }

    fn flush(&mut self) -> Result<RecordBatch> {
        let pending = std::mem::take(&mut self.pending);
        self.pending_bytes = 0;
        let mut buckets = Vec::with_capacity(pending.len());
        let mut blobs = Vec::with_capacity(pending.len());
        for (bucket, batches) in pending {
            buckets.push(bucket);
            blobs.push(encode_blob(&self.input_schema, &batches, self.compression)?);
        }
        Ok(RecordBatch::try_new(
            blob_schema(),
            vec![
                Arc::new(UInt32Array::from(buckets)),
                Arc::new(LargeBinaryArray::from_iter_values(blobs)),
            ],
        )?)
    }
}

fn encode_blob(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    compression: IpcCompression,
) -> Result<Vec<u8>> {
    let options = IpcWriteOptions::default().try_with_compression(compression.to_arrow())?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), schema, options)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(writer.into_inner()?)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::prelude::SessionContext;
    use futures::TryStreamExt;

    use super::super::input::decode_ipc_blob;
    use super::*;

    /// Partition `p` holds keys `p * stride + 0..rows_each`.
    fn source_with(partitions: usize, rows_each: i64, stride: i64) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let parts = (0..partitions as i64)
            .map(|p| {
                // Many small batches, so a small flush threshold produces several blobs.
                (0..rows_each)
                    .step_by(10)
                    .map(|at| {
                        let values = (0..10).map(|i| p * stride + at + i).collect::<Vec<_>>();
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(Int64Array::from(values))],
                        )
                        .expect("batch")
                    })
                    .collect()
            })
            .collect::<Vec<Vec<RecordBatch>>>();
        MemorySourceConfig::try_new_exec(&parts, schema, None).expect("source")
    }

    fn source(partitions: usize, rows_each: i64) -> Arc<dyn ExecutionPlan> {
        source_with(partitions, rows_each, 1000)
    }

    async fn blobs(writer: &StageWriterExec, partition: usize) -> Vec<(u32, Vec<i64>)> {
        let context = SessionContext::new().task_ctx();
        let batches: Vec<RecordBatch> = writer
            .execute(partition, context)
            .expect("execute")
            .try_collect()
            .await
            .expect("collect");
        let mut out = Vec::new();
        for batch in &batches {
            for (bucket, blob) in blob_rows(batch).expect("blob rows") {
                let keys = decode_ipc_blob(blob)
                    .expect("decode")
                    .iter()
                    .flat_map(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("ints")
                            .values()
                            .to_vec()
                    })
                    .collect();
                out.push((bucket, keys));
            }
        }
        out
    }

    #[tokio::test]
    async fn test_hash_complete() {
        let input = source(1, 100);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let output = OutputPartitioning::Hash {
            exprs: vec![key],
            buckets: 4,
        };
        let writer =
            StageWriterExec::new(1, input, output, IpcCompression::Lz4).with_flush_bytes(1);
        let written = blobs(&writer, 0).await;
        assert!(
            written.len() > 4,
            "a tiny flush threshold should emit many blobs"
        );
        let mut keys: Vec<i64> = written.iter().flat_map(|(_, k)| k.clone()).collect();
        keys.sort_unstable();
        assert_eq!(keys, (0..100).collect::<Vec<_>>());
        assert!(written.iter().all(|(bucket, _)| *bucket < 4));
    }

    #[tokio::test]
    async fn test_hash_stable() {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let output = OutputPartitioning::Hash {
            exprs: vec![key],
            buckets: 3,
        };
        // The same key must land in the same bucket whichever map task writes it.
        let a = StageWriterExec::new(1, source_with(2, 50, 0), output, IpcCompression::None);
        let mut bucket_of = std::collections::HashMap::new();
        for task in 0..2 {
            for (bucket, keys) in blobs(&a, task).await {
                for key in keys {
                    assert_eq!(*bucket_of.entry(key).or_insert(bucket), bucket);
                }
            }
        }
    }

    #[test]
    fn test_bucket_cap() {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        for buckets in [0, MAX_OUTPUT_BUCKETS + 1] {
            let output = OutputPartitioning::Hash {
                exprs: vec![key.clone()],
                buckets,
            };
            let err = Router::new(&output, 0).err().expect("must be rejected");
            assert!(err.to_string().contains("buckets"), "{err}");
        }
    }

    #[tokio::test]
    async fn test_hash_buckets() {
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let output = OutputPartitioning::Hash {
            exprs: vec![key],
            buckets: 5,
        };
        let writer = StageWriterExec::new(1, source(1, 60), output, IpcCompression::None);
        for (bucket, keys) in blobs(&writer, 0).await {
            let column: ArrayRef = Arc::new(Int64Array::from(keys.clone()));
            let hashes = stable_hash_arrays(&[column], keys.len()).expect("hash");
            for hash in hashes {
                assert_eq!(bucket_for(hash, 5), bucket as usize);
            }
        }
    }

    #[tokio::test]
    async fn test_passthrough_bucket() {
        let writer = StageWriterExec::new(
            1,
            source(3, 20),
            OutputPartitioning::Passthrough { buckets: 3 },
            IpcCompression::Zstd,
        );
        let written = blobs(&writer, 2).await;
        assert!(written.iter().all(|(bucket, _)| *bucket == 2));
        let keys: Vec<i64> = written.into_iter().flat_map(|(_, k)| k).collect();
        assert_eq!(keys, (2000..2020).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn test_single_bucket() {
        let writer = StageWriterExec::new(
            1,
            source(2, 10),
            OutputPartitioning::Single,
            IpcCompression::None,
        );
        assert!(
            blobs(&writer, 1)
                .await
                .iter()
                .all(|(bucket, _)| *bucket == 0)
        );
    }

    #[tokio::test]
    async fn test_empty_no_blobs() {
        let writer = StageWriterExec::new(
            1,
            source(1, 0),
            OutputPartitioning::Single,
            IpcCompression::None,
        );
        assert!(blobs(&writer, 0).await.is_empty());
    }
}
