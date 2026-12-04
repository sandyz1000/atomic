//! The stage leaf: [`StageReaderExec`].

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};

use super::input::StageInputHandle;

/// Reads bucket `r` of an upstream stage as output partition `r`.
///
/// The node serializes only the upstream stage id, the schema and the output partitioning. Where
/// the bytes live is bound at execution time through the [`StageInputHandle`] extension in the
/// task's `SessionConfig`.
#[derive(Debug)]
pub struct StageReaderExec {
    stage_id: u32,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl StageReaderExec {
    /// `partitioning` is the upstream writer's bucketing: `Hash` when rows were hashed,
    /// `UnknownPartitioning(n)` for passthrough and single-bucket outputs.
    pub fn new(stage_id: u32, schema: SchemaRef, partitioning: Partitioning) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            stage_id,
            schema,
            properties,
        }
    }

    pub fn stage_id(&self) -> u32 {
        self.stage_id
    }
}

impl DisplayAs for StageReaderExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StageReaderExec: stage={}, partitioning={}",
            self.stage_id,
            self.properties.output_partitioning()
        )
    }
}

impl ExecutionPlan for StageReaderExec {
    fn name(&self) -> &str {
        "StageReaderExec"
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
                "StageReaderExec has no children".into(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let buckets = self.properties.output_partitioning().partition_count();
        if partition >= buckets {
            return Err(DataFusionError::Internal(format!(
                "StageReaderExec stage {} has {buckets} buckets, asked for {partition}",
                self.stage_id
            )));
        }
        let handle = context
            .session_config()
            .get_extension::<StageInputHandle>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "no StageInput installed; cannot read stage {}",
                    self.stage_id
                ))
            })?;
        let bucket = u32::try_from(partition)
            .map_err(|_| DataFusionError::Internal("bucket index exceeds u32".into()))?;
        let batches = handle.0.read(self.stage_id, bucket)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}
