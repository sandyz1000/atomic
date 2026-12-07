//! Wire encoding of stage plans.
//!
//! Plans travel as `datafusion-proto` protobuf. [`AtomicPhysicalCodec`] adds the two Atomic nodes
//! and resolves registered scalar UDFs by name. Everything else goes to an inner codec, so user
//! codecs compose.
//! The bytes are opaque to the transport: callers carry them as `Vec<u8>`.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{AggregateUDF, ScalarUDF, WindowUDF};
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_proto::physical_plan::from_proto::parse_protobuf_partitioning;
use datafusion_proto::physical_plan::to_proto::serialize_partitioning;
use datafusion_proto::physical_plan::{
    AsExecutionPlan, DefaultPhysicalExtensionCodec, DefaultPhysicalProtoConverter,
    PhysicalExtensionCodec, PhysicalPlanDecodeContext,
};
use datafusion_proto::protobuf::{self, PhysicalPlanNode};
use prost::Message;

use super::reader::StageReaderExec;
use super::table_scan::{KIND_TABLE_SCAN, TableScanExec};
use super::writer::{IpcCompression, MAX_OUTPUT_BUCKETS, OutputPartitioning, StageWriterExec};
use crate::script_udf::{ScriptPolicy, ScriptScalarUdf, wire as script_wire};
use crate::udf_registry::{
    UdfError, UdfKind, lookup_aggregate_udf, lookup_scalar_udf, lookup_window_udf,
};
use atomic_compute::sandbox::SandboxLimits;

const KIND_WRITER: u32 = 1;
const KIND_READER: u32 = 2;

const OUT_HASH: u32 = 1;
const OUT_PASSTHROUGH: u32 = 2;
const OUT_SINGLE: u32 = 3;
const OUT_RESULT: u32 = 4;

/// One message for both Atomic nodes. `kind == 0` never occurs, which lets the codec tell its own
/// payloads from an inner codec's.
#[derive(Clone, PartialEq, prost::Message)]
struct StageNodeProto {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(uint32, tag = "2")]
    stage_id: u32,
    /// Reader only: the schema the reader produces.
    #[prost(message, optional, tag = "3")]
    schema: Option<protobuf::Schema>,
    /// Writer: the hash partitioning. Reader: the output partitioning.
    #[prost(message, optional, tag = "4")]
    partitioning: Option<protobuf::Partitioning>,
    /// Writer only: one of the `OUT_*` codes.
    #[prost(uint32, tag = "5")]
    output_kind: u32,
    /// Writer only: bucket count for passthrough outputs.
    #[prost(uint32, tag = "6")]
    buckets: u32,
    /// Writer only: [`IpcCompression`] wire code.
    #[prost(uint32, tag = "7")]
    compression: u32,
}

/// `PhysicalExtensionCodec` for [`StageWriterExec`] and [`StageReaderExec`].
#[derive(Debug)]
pub struct AtomicPhysicalCodec {
    inner: Arc<dyn PhysicalExtensionCodec>,
    script_policy: ScriptPolicy,
}

impl Default for AtomicPhysicalCodec {
    fn default() -> Self {
        Self::new(Arc::new(DefaultPhysicalExtensionCodec {}))
    }
}

impl AtomicPhysicalCodec {
    /// Compose with `inner`, which handles every node and UDF this codec does not own.
    pub fn new(inner: Arc<dyn PhysicalExtensionCodec>) -> Self {
        Self {
            inner,
            script_policy: ScriptPolicy::Open,
        }
    }

    /// Decode script UDF references under `policy`. A worker uses [`ScriptPolicy::Gated`].
    pub fn with_script_policy(mut self, policy: ScriptPolicy) -> Self {
        self.script_policy = policy;
        self
    }

    /// Encode a stage plan as `datafusion-proto` bytes.
    pub fn encode_plan(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Vec<u8>> {
        let node = PhysicalPlanNode::try_from_physical_plan(plan, self)?;
        let mut bytes = Vec::with_capacity(node.encoded_len());
        node.try_encode(&mut bytes)?;
        Ok(bytes)
    }

    /// Decode bytes written by [`encode_plan`](Self::encode_plan). `context` supplies the runtime
    /// environment and function registry the plan resolves names against.
    pub fn decode_plan(
        &self,
        bytes: &[u8],
        context: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        PhysicalPlanNode::try_decode(bytes)?.try_into_physical_plan(context, self)
    }
}

fn internal(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Internal(message.into())
}

impl PhysicalExtensionCodec for AtomicPhysicalCodec {
    fn try_encode(&self, node: Arc<dyn ExecutionPlan>, buf: &mut Vec<u8>) -> Result<()> {
        if let Some(scan) = node.downcast_ref::<TableScanExec>() {
            return scan.encode_node(buf);
        }
        let converter = DefaultPhysicalProtoConverter {};
        let message = if let Some(writer) = node.downcast_ref::<StageWriterExec>() {
            let (output_kind, buckets, partitioning) = match writer.output() {
                OutputPartitioning::Hash { exprs, buckets } => {
                    let hash = Partitioning::Hash(exprs.clone(), *buckets);
                    (
                        OUT_HASH,
                        *buckets,
                        Some(serialize_partitioning(
                            &hash,
                            self.inner.as_ref(),
                            &converter,
                        )?),
                    )
                }
                OutputPartitioning::Passthrough { buckets } => (OUT_PASSTHROUGH, *buckets, None),
                OutputPartitioning::Single => (OUT_SINGLE, 1, None),
                OutputPartitioning::Result => (OUT_RESULT, 1, None),
            };
            StageNodeProto {
                kind: KIND_WRITER,
                stage_id: writer.stage_id(),
                schema: None,
                partitioning,
                output_kind,
                buckets: u32::try_from(buckets)
                    .map_err(|_| internal("bucket count exceeds u32"))?,
                compression: writer.compression().to_wire(),
            }
        } else if let Some(reader) = node.downcast_ref::<StageReaderExec>() {
            StageNodeProto {
                kind: KIND_READER,
                stage_id: reader.stage_id(),
                schema: Some(reader.schema().as_ref().try_into()?),
                partitioning: Some(serialize_partitioning(
                    node.properties().output_partitioning(),
                    self.inner.as_ref(),
                    &converter,
                )?),
                output_kind: 0,
                buckets: 0,
                compression: 0,
            }
        } else {
            return self.inner.try_encode(node, buf);
        };
        message
            .encode(buf)
            .map_err(|e| internal(format!("encode stage node: {e}")))
    }

    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        context: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let message = match StageNodeProto::decode(buf) {
            Ok(m) if m.kind == KIND_TABLE_SCAN => {
                return Ok(Arc::new(TableScanExec::decode_node(buf)?));
            }
            Ok(m) if m.kind == KIND_WRITER || m.kind == KIND_READER => m,
            _ => return self.inner.try_decode(buf, inputs, context),
        };
        let decode_ctx = PhysicalPlanDecodeContext::new(context, self);
        let converter = DefaultPhysicalProtoConverter {};
        if message.kind == KIND_WRITER {
            let input = inputs
                .first()
                .ok_or_else(|| internal("stage writer has no input"))?
                .clone();
            let buckets = usize::try_from(message.buckets)
                .ok()
                .filter(|buckets| *buckets <= MAX_OUTPUT_BUCKETS)
                .ok_or_else(|| {
                    internal(format!(
                        "stage writer declares {} buckets; at most {MAX_OUTPUT_BUCKETS}",
                        message.buckets
                    ))
                })?;
            let output = match message.output_kind {
                OUT_HASH => {
                    let parsed = parse_protobuf_partitioning(
                        message.partitioning.as_ref(),
                        &decode_ctx,
                        input.schema().as_ref(),
                        &converter,
                    )?;
                    match parsed {
                        Some(Partitioning::Hash(exprs, buckets)) => {
                            OutputPartitioning::Hash { exprs, buckets }
                        }
                        _ => return Err(internal("stage writer hash output lost its keys")),
                    }
                }
                OUT_PASSTHROUGH => OutputPartitioning::Passthrough { buckets },
                OUT_SINGLE => OutputPartitioning::Single,
                OUT_RESULT => OutputPartitioning::Result,
                other => return Err(internal(format!("unknown stage output kind {other}"))),
            };
            let compression = IpcCompression::from_wire(message.compression)?;
            Ok(Arc::new(StageWriterExec::new(
                message.stage_id,
                input,
                output,
                compression,
            )))
        } else {
            let schema: Schema = message
                .schema
                .as_ref()
                .ok_or_else(|| internal("stage reader has no schema"))?
                .try_into()?;
            let partitioning = parse_protobuf_partitioning(
                message.partitioning.as_ref(),
                &decode_ctx,
                &schema,
                &converter,
            )?
            .ok_or_else(|| internal("stage reader has no partitioning"))?;
            Ok(Arc::new(StageReaderExec::new(
                message.stage_id,
                Arc::new(schema),
                partitioning,
            )))
        }
    }

    /// A registered UDF travels as its name alone: the buffer stays empty, and decoding builds
    /// the function from this binary's registry. Names the registry does not know go to the
    /// inner codec, which may know them; if it does not either, the error is
    /// [`UdfError::Unknown`], wrapped as `DataFusionError::External`.
    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        if script_wire::is_script_reference(buf) {
            return decode_script_udf(buf, self.script_policy);
        }
        resolve_by_name(UdfKind::Scalar, name, lookup_scalar_udf(name), || {
            self.inner.try_decode_udf(name, buf)
        })
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        if let Some(script) = node.inner().downcast_ref::<ScriptScalarUdf>() {
            return script_wire::encode(script.spec(), script.limits(), buf)
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }
        if lookup_scalar_udf(node.name()).is_ok() {
            return Ok(());
        }
        self.inner.try_encode_udf(node, buf)
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        resolve_by_name(UdfKind::Aggregate, name, lookup_aggregate_udf(name), || {
            self.inner.try_decode_udaf(name, buf)
        })
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        if lookup_aggregate_udf(node.name()).is_ok() {
            return Ok(());
        }
        self.inner.try_encode_udaf(node, buf)
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        resolve_by_name(UdfKind::Window, name, lookup_window_udf(name), || {
            self.inner.try_decode_udwf(name, buf)
        })
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        if lookup_window_udf(node.name()).is_ok() {
            return Ok(());
        }
        self.inner.try_encode_udwf(node, buf)
    }
}

/// Rebuild a script UDF from its reference. The gate runs here, before any code is reachable.
fn decode_script_udf(buf: &[u8], policy: ScriptPolicy) -> Result<Arc<ScalarUDF>> {
    let external = |e| DataFusionError::External(Box::new(e));
    policy.check().map_err(external)?;
    let reference = script_wire::decode(buf).map_err(external)?;
    let limits = script_wire::lowest(&SandboxLimits::from_env(), &reference.requested);
    let udf = ScriptScalarUdf::new(reference.spec, limits).map_err(external)?;
    Ok(Arc::new(udf.into_udf()))
}

/// The registry's answer for a UDF named in a plan, with the inner codec as the fallback for
/// names the registry does not know. A name neither knows is [`UdfError::Unknown`], wrapped as
/// `DataFusionError::External`.
fn resolve_by_name<T>(
    kind: UdfKind,
    name: &str,
    registered: std::result::Result<Arc<T>, UdfError>,
    fallback: impl FnOnce() -> Result<Arc<T>>,
) -> Result<Arc<T>> {
    match registered {
        Ok(udf) => Ok(udf),
        Err(UdfError::Unknown { .. }) => fallback().map_err(|_| {
            DataFusionError::External(Box::new(UdfError::Unknown {
                kind,
                name: name.to_string(),
            }))
        }),
        Err(other) => Err(DataFusionError::External(Box::new(other))),
    }
}
