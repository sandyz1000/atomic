//! The table scan leaf: [`TableScanExec`].
//!
//! A table registered from an RDD or from a persisted query result keeps its partitions on the
//! workers. The leaf names the table and the kind of store it lives in, never the bytes and
//! never a worker. At execution time the executor installs a [`TableSource`] in the task's
//! `SessionConfig`, exactly as it installs a `StageInput` for a stage reader, so the same plan
//! bytes run on the worker that holds partition `i`, or in this process under the local runner.

use std::fmt::{self, Debug};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::prelude::SessionConfig;
use datafusion_proto::protobuf;
use futures::StreamExt;
use prost::Message;

use super::input::BatchStream;

/// `kind` of a table scan node, shared with the other stage node messages so the codec can tell
/// them apart by their first field.
pub(super) const KIND_TABLE_SCAN: u32 = 3;

const SOURCE_RDD_CACHE: u32 = 1;
const SOURCE_STAGE_OUTPUT: u32 = 2;

/// Where a table's partitions are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TableSourceKind {
    /// RDD partition bytes in the worker's partition cache, keyed `(rdd_id, partition)`.
    RddCache { rdd_id: usize },
    /// A persisted query result: partition `p` is map output `p` of `shuffle_id` in the
    /// worker's shuffle store, bucket 0.
    StageOutput { shuffle_id: usize },
}

impl TableSourceKind {
    fn to_wire(self) -> (u32, u64) {
        match self {
            Self::RddCache { rdd_id } => (SOURCE_RDD_CACHE, rdd_id as u64),
            Self::StageOutput { shuffle_id } => (SOURCE_STAGE_OUTPUT, shuffle_id as u64),
        }
    }

    fn from_wire(source: u32, id: u64) -> Result<Self> {
        let id = usize::try_from(id)
            .map_err(|_| DataFusionError::Internal("table source id exceeds usize".into()))?;
        match source {
            SOURCE_RDD_CACHE => Ok(Self::RddCache { rdd_id: id }),
            SOURCE_STAGE_OUTPUT => Ok(Self::StageOutput { shuffle_id: id }),
            other => Err(DataFusionError::Internal(format!(
                "unknown table source kind {other}"
            ))),
        }
    }
}

/// The table a scan reads: its identity and where it is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableRef {
    pub table_id: u64,
    pub kind: TableSourceKind,
}

/// Supplies the batches of one table partition.
///
/// A worker implementation reads its own stores and fails with a typed miss when it does not
/// hold the partition. The in-process implementation reads partitions through the context.
pub trait TableSource: Send + Sync + Debug {
    /// The batches of `partition` with the table's full schema, before any projection.
    fn read(&self, table: &TableRef, partition: usize) -> Result<BatchStream>;
}

/// The `SessionConfig` extension that carries the active [`TableSource`].
#[derive(Debug, Clone)]
pub struct TableSourceHandle(pub Arc<dyn TableSource>);

/// Install `source` in `config` so table scans executing under it can read their partitions.
pub fn install_table_source(config: SessionConfig, source: Arc<dyn TableSource>) -> SessionConfig {
    config.with_extension(Arc::new(TableSourceHandle(source)))
}

/// Scans partition `i` of a registered table as output partition `i`.
#[derive(Debug)]
pub struct TableScanExec {
    table: TableRef,
    table_schema: SchemaRef,
    partition_count: usize,
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl TableScanExec {
    /// `table_schema` is the table's full schema; `projection` selects the columns the scan
    /// outputs, `None` for all of them.
    pub fn try_new(
        table: TableRef,
        table_schema: SchemaRef,
        partition_count: usize,
        projection: Option<Vec<usize>>,
    ) -> Result<Self> {
        let schema = match &projection {
            Some(indices) => Arc::new(table_schema.project(indices)?),
            None => Arc::clone(&table_schema),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partition_count.max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            table,
            table_schema,
            partition_count,
            projection,
            properties,
        })
    }

    pub fn table(&self) -> TableRef {
        self.table
    }

    pub fn table_schema(&self) -> &SchemaRef {
        &self.table_schema
    }

    pub fn partition_count(&self) -> usize {
        self.partition_count
    }

    pub fn projection(&self) -> Option<&[usize]> {
        self.projection.as_deref()
    }
}

impl DisplayAs for TableScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let (source, id) = match self.table.kind {
            TableSourceKind::RddCache { rdd_id } => ("rdd_cache", rdd_id),
            TableSourceKind::StageOutput { shuffle_id } => ("stage_output", shuffle_id),
        };
        write!(
            f,
            "TableScanExec: table={}, source={source}({id}), partitions={}",
            self.table.table_id, self.partition_count
        )?;
        if let Some(projection) = &self.projection {
            write!(f, ", projection={projection:?}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for TableScanExec {
    fn name(&self) -> &str {
        "TableScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "TableScanExec has no children".into(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.partition_count {
            return Err(DataFusionError::Internal(format!(
                "TableScanExec table {} has {} partitions, asked for {partition}",
                self.table.table_id, self.partition_count
            )));
        }
        let handle = context
            .session_config()
            .get_extension::<TableSourceHandle>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "no TableSource installed; cannot scan table {}",
                    self.table.table_id
                ))
            })?;
        let batches = handle.0.read(&self.table, partition)?;
        let projection = self.projection.clone();
        let batches = batches.map(move |batch| match (&projection, batch) {
            (Some(indices), Ok(batch)) => Ok(batch.project(indices)?),
            (_, batch) => batch,
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

/// The wire form of a [`TableScanExec`]. Field 1 is the node `kind`, which the stage node codec
/// reads first; the other tags stay clear of the stage node message.
#[derive(Clone, PartialEq, prost::Message)]
struct TableScanProto {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint64, tag = "10")]
    table_id: u64,
    #[prost(message, optional, tag = "11")]
    schema: Option<protobuf::Schema>,
    #[prost(uint64, tag = "12")]
    partition_count: u64,
    /// `projection` is meaningful only when this is set, so `Some([])` survives the wire.
    #[prost(bool, tag = "13")]
    has_projection: bool,
    #[prost(uint32, repeated, tag = "14")]
    projection: Vec<u32>,
    #[prost(uint32, tag = "15")]
    source: u32,
    #[prost(uint64, tag = "16")]
    source_id: u64,
}

impl TableScanExec {
    /// Append this node's wire form to `buf`.
    pub(super) fn encode_node(&self, buf: &mut Vec<u8>) -> Result<()> {
        let (source, source_id) = self.table.kind.to_wire();
        let projection = self
            .projection
            .iter()
            .flatten()
            .map(|&index| {
                u32::try_from(index)
                    .map_err(|_| DataFusionError::Internal("projection index exceeds u32".into()))
            })
            .collect::<Result<Vec<_>>>()?;
        TableScanProto {
            kind: KIND_TABLE_SCAN,
            table_id: self.table.table_id,
            schema: Some(self.table_schema.as_ref().try_into()?),
            partition_count: self.partition_count as u64,
            has_projection: self.projection.is_some(),
            projection,
            source,
            source_id,
        }
        .encode(buf)
        .map_err(|e| DataFusionError::Internal(format!("encode table scan: {e}")))
    }

    /// Rebuild a node from [`encode_node`](Self::encode_node) bytes.
    pub(super) fn decode_node(buf: &[u8]) -> Result<Self> {
        let message = TableScanProto::decode(buf)
            .map_err(|e| DataFusionError::Internal(format!("decode table scan: {e}")))?;
        let schema: Schema = message
            .schema
            .as_ref()
            .ok_or_else(|| DataFusionError::Internal("table scan has no schema".into()))?
            .try_into()?;
        let partition_count = usize::try_from(message.partition_count)
            .map_err(|_| DataFusionError::Internal("partition count exceeds usize".into()))?;
        let projection = message
            .has_projection
            .then(|| message.projection.iter().map(|&i| i as usize).collect());
        Self::try_new(
            TableRef {
                table_id: message.table_id,
                kind: TableSourceKind::from_wire(message.source, message.source_id)?,
            },
            Arc::new(schema),
            partition_count,
            projection,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;
    use futures::stream;

    use super::*;
    use crate::stages::AtomicPhysicalCodec;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Int64, true),
        ]))
    }

    fn batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(
                    ids.iter().map(|i| format!("n{i}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    ids.iter().map(|i| i * 10).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch")
    }

    fn table(kind: TableSourceKind) -> TableRef {
        TableRef { table_id: 9, kind }
    }

    #[derive(Debug, Default)]
    struct MemorySource {
        partitions: HashMap<usize, Vec<RecordBatch>>,
    }

    impl TableSource for MemorySource {
        fn read(&self, _table: &TableRef, partition: usize) -> Result<BatchStream> {
            let batches =
                self.partitions.get(&partition).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("no partition {partition}"))
                })?;
            Ok(Box::pin(stream::iter(batches.into_iter().map(Ok))))
        }
    }

    fn context_with(source: MemorySource) -> Arc<TaskContext> {
        let config = install_table_source(SessionConfig::new(), Arc::new(source));
        let ctx = datafusion::execution::context::SessionContext::new_with_config(config);
        ctx.task_ctx()
    }

    fn roundtrip(scan: &Arc<TableScanExec>) -> Arc<dyn ExecutionPlan> {
        let codec = AtomicPhysicalCodec::default();
        let bytes = codec.encode_plan(scan.clone()).expect("encode");
        let context = datafusion::execution::context::SessionContext::new().task_ctx();
        codec.decode_plan(&bytes, &context).expect("decode")
    }

    #[test]
    fn codec_roundtrip() {
        let scan = Arc::new(
            TableScanExec::try_new(
                table(TableSourceKind::RddCache { rdd_id: 77 }),
                schema(),
                3,
                Some(vec![2, 0]),
            )
            .expect("scan"),
        );
        let decoded = roundtrip(&scan);
        let decoded = decoded.downcast_ref::<TableScanExec>().expect("scan node");
        assert_eq!(decoded.table(), scan.table());
        assert_eq!(decoded.partition_count(), 3);
        assert_eq!(decoded.projection(), Some(&[2, 0][..]));
        assert_eq!(decoded.table_schema().as_ref(), schema().as_ref());
        assert_eq!(decoded.schema().field(0).name(), "score");
    }

    #[test]
    fn codec_stage_output() {
        let scan = Arc::new(
            TableScanExec::try_new(
                table(TableSourceKind::StageOutput {
                    shuffle_id: 1 << 33,
                }),
                schema(),
                2,
                None,
            )
            .expect("scan"),
        );
        let decoded = roundtrip(&scan);
        let decoded = decoded.downcast_ref::<TableScanExec>().expect("scan node");
        assert_eq!(
            decoded.table().kind,
            TableSourceKind::StageOutput {
                shuffle_id: 1 << 33
            }
        );
        assert_eq!(decoded.projection(), None);
    }

    #[test]
    fn codec_empty_projection() {
        let scan = Arc::new(
            TableScanExec::try_new(
                table(TableSourceKind::RddCache { rdd_id: 1 }),
                schema(),
                1,
                Some(Vec::new()),
            )
            .expect("scan"),
        );
        let decoded = roundtrip(&scan);
        let decoded = decoded.downcast_ref::<TableScanExec>().expect("scan node");
        assert_eq!(decoded.projection(), Some(&[][..]));
        assert_eq!(decoded.schema().fields().len(), 0);
    }

    #[tokio::test]
    async fn scan_projects() {
        let mut source = MemorySource::default();
        source
            .partitions
            .insert(1, vec![batch(&[1, 2]), batch(&[3])]);
        let scan = TableScanExec::try_new(
            table(TableSourceKind::RddCache { rdd_id: 1 }),
            schema(),
            2,
            Some(vec![1]),
        )
        .expect("scan");
        let batches: Vec<RecordBatch> = scan
            .execute(1, context_with(source))
            .expect("execute")
            .try_collect()
            .await
            .expect("collect");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(batches[0].schema().field(0).name(), "name");
        assert_eq!(batches[0].num_columns(), 1);
    }

    #[tokio::test]
    async fn scan_keeps_rows() {
        let mut source = MemorySource::default();
        source.partitions.insert(0, vec![batch(&[1, 2, 3])]);
        let scan = TableScanExec::try_new(
            table(TableSourceKind::RddCache { rdd_id: 1 }),
            schema(),
            1,
            Some(Vec::new()),
        )
        .expect("scan");
        let batches: Vec<RecordBatch> = scan
            .execute(0, context_with(source))
            .expect("execute")
            .try_collect()
            .await
            .expect("collect");
        assert_eq!(batches[0].num_rows(), 3);
        assert_eq!(batches[0].num_columns(), 0);
    }

    #[test]
    fn scan_without_source() {
        let scan = TableScanExec::try_new(
            table(TableSourceKind::RddCache { rdd_id: 1 }),
            schema(),
            1,
            None,
        )
        .expect("scan");
        let context = datafusion::execution::context::SessionContext::new().task_ctx();
        let error = scan.execute(0, context).err().expect("no source");
        assert!(error.to_string().contains("no TableSource installed"));
    }

    #[test]
    fn scan_past_end() {
        let scan = TableScanExec::try_new(
            table(TableSourceKind::RddCache { rdd_id: 1 }),
            schema(),
            2,
            None,
        )
        .expect("scan");
        let error = scan
            .execute(2, context_with(MemorySource::default()))
            .err()
            .expect("past the end");
        assert!(error.to_string().contains("has 2 partitions"));
    }

    #[test]
    fn unknown_source_rejected() {
        assert!(TableSourceKind::from_wire(9, 1).is_err());
    }
}
