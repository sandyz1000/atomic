//! Window UDFs named in distributed plans: registered at compile time, encoded as a name,
//! rebuilt from the registry on decode.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_sql::stages::{AtomicPhysicalCodec, LocalStageRunner, StageSplitter, plan_for_stages};
use atomic_sql::udf_registry::{lookup_window_udf, registered_window_udf_names};
use atomic_sql::{AtomicSqlContext, register_window_udf};
use datafusion::arrow::array::{ArrayRef, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    PartitionEvaluator, Signature, Volatility, WindowUDF, WindowUDFImpl,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct RunningTotal {
    signature: Signature,
}

impl RunningTotal {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Float64], Volatility::Immutable),
        }
    }
}

#[derive(Debug)]
struct Cumulative;

impl PartitionEvaluator for Cumulative {
    fn evaluate_all(&mut self, values: &[ArrayRef], _num_rows: usize) -> Result<ArrayRef> {
        let x = values[0]
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64");
        let mut total = 0.0;
        let out: Float64Array = x
            .iter()
            .map(|v| {
                total += v.unwrap_or(0.0);
                Some(total)
            })
            .collect();
        Ok(Arc::new(out))
    }

    fn uses_window_frame(&self) -> bool {
        false
    }

    fn supports_bounded_execution(&self) -> bool {
        false
    }
}

impl WindowUDFImpl for RunningTotal {
    fn name(&self) -> &str {
        "running_total"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Cumulative))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(args.name(), DataType::Float64, true)))
    }
}

register_window_udf!("running_total", || WindowUDF::from(RunningTotal::new()));

fn context() -> AtomicSqlContext {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
    ]));
    let batch = |offset: i64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(datafusion::arrow::array::Int64Array::from(
                    (0..30).map(|i| i % 3).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    (0..30).map(|i| (i + offset) as f64).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch")
    };
    let ctx = AtomicSqlContext::new();
    ctx.register_partitioned_batches("t", vec![vec![batch(0)], vec![batch(100)]])
        .expect("register");
    ctx
}

const QUERY: &str = "SELECT k, x, running_total(x) OVER (PARTITION BY k ORDER BY x) AS rt \
                     FROM t ORDER BY k, x";

#[test]
fn test_registered_name() {
    assert!(registered_window_udf_names().contains(&"running_total"));
    assert_eq!(
        lookup_window_udf("running_total").expect("udwf").name(),
        "running_total"
    );
}

#[tokio::test]
async fn test_codec_roundtrip() {
    let ctx = context();
    let plan = plan_for_stages(ctx.inner(), QUERY).await.expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let codec = AtomicPhysicalCodec::default();

    for stage in &staged.stages {
        let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");
        codec
            .decode_plan(&bytes, &SessionContext::new().task_ctx())
            .expect("decode");
    }
}

#[tokio::test]
async fn test_distributed_api() {
    let ctx = context();

    let staged = ctx.sql_distributed(QUERY).await.expect("distributed");

    let direct = ctx
        .sql(QUERY)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(staged.batches, direct);
    let plan = plan_for_stages(ctx.inner(), QUERY).await.expect("plan");
    let batches = LocalStageRunner::new(ctx.inner())
        .run(&StageSplitter::split(plan).expect("split"))
        .await
        .expect("run");
    assert_eq!(batches, direct);
}
