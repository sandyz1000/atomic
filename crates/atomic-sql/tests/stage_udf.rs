//! Scalar UDFs named in distributed plans: registered at compile time, encoded as a name,
//! rebuilt from the registry on decode.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_sql::stages::{AtomicPhysicalCodec, LocalStageRunner, StageSplitter, plan_for_stages};
use atomic_sql::udf_registry::{lookup_scalar_udf, registered_udf_names};
use atomic_sql::{AtomicSqlContext, UdfError, register_scalar_udf};
use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};

fn double_it() -> ScalarUDF {
    create_udf(
        "double_it",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let array = args[0].clone().into_array(1)?;
            let values = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("double_it takes Int64".into()))?;
            let doubled: Int64Array = values.iter().map(|v| v.map(|v| v * 2)).collect();
            Ok(ColumnarValue::Array(Arc::new(doubled)))
        }),
    )
}

register_scalar_udf!("double_it", || double_it());

fn batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                (0..40).map(|i| format!("key{}", i % 4)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from((0..40).collect::<Vec<i64>>())),
        ],
    )
    .expect("batch")
}

fn context() -> AtomicSqlContext {
    let ctx = AtomicSqlContext::new();
    ctx.register_partitioned_batches("t", vec![vec![batch()], vec![batch()]])
        .expect("register");
    ctx
}

async fn direct(ctx: &AtomicSqlContext, query: &str) -> Vec<RecordBatch> {
    ctx.sql(query)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect")
}

#[test]
fn test_registered_name() {
    assert!(registered_udf_names().contains(&"double_it"));
    assert_eq!(
        lookup_scalar_udf("double_it").expect("udf").name(),
        "double_it"
    );
}

#[tokio::test]
async fn test_projection_udf() {
    let ctx = context();
    let query = "SELECT k, double_it(v) AS d FROM t ORDER BY k, d";

    let staged = ctx.sql_distributed(query).await.expect("distributed");

    assert_eq!(staged.batches, direct(&ctx, query).await);
    assert_eq!(staged.num_rows(), 80);
}

#[tokio::test]
async fn test_aggregate_udf() {
    let ctx = context();
    let query = "SELECT k, SUM(double_it(v)) AS s FROM t GROUP BY k ORDER BY k";

    let staged = ctx.sql_distributed(query).await.expect("distributed");

    assert!(staged.plan.contains("Stage 2"), "{}", staged.plan);
    assert_eq!(staged.batches, direct(&ctx, query).await);
}

#[tokio::test]
async fn test_codec_roundtrip() {
    let ctx = context();
    let plan = plan_for_stages(ctx.inner(), "SELECT double_it(v) AS d FROM t")
        .await
        .expect("plan");
    let stage = &StageSplitter::split(plan).expect("split").stages[0];
    let codec = AtomicPhysicalCodec::default();

    let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");
    // A bare session knows no `double_it`; the registry supplies it.
    let decoded = codec
        .decode_plan(&bytes, &SessionContext::new().task_ctx())
        .expect("decode");

    assert!(
        datafusion::physical_plan::displayable(decoded.as_ref())
            .indent(false)
            .to_string()
            .contains("double_it"),
    );
}

#[tokio::test]
async fn test_local_runner() {
    let ctx = context();
    let plan = plan_for_stages(ctx.inner(), "SELECT k, double_it(v) AS d FROM t")
        .await
        .expect("plan");
    let staged = StageSplitter::split(plan).expect("split");

    let batches = LocalStageRunner::new(ctx.inner())
        .run(&staged)
        .await
        .expect("run");

    let doubled: i64 = batches
        .iter()
        .map(|b| {
            b.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .iter()
                .flatten()
                .sum::<i64>()
        })
        .sum();
    assert_eq!(doubled, 2 * 2 * (0..40).sum::<i64>());
}

#[tokio::test]
async fn test_unknown_udf() {
    let driver = context();
    driver.inner().register_udf(create_udf(
        "ghost_udf",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    ));
    let plan = plan_for_stages(driver.inner(), "SELECT ghost_udf(v) FROM t")
        .await
        .expect("plan");
    let stage = &StageSplitter::split(plan).expect("split").stages[0];
    let codec = AtomicPhysicalCodec::default();
    let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");

    // The worker's task context has no `ghost_udf` and neither does its registry.
    let error = codec
        .decode_plan(&bytes, &SessionContext::new().task_ctx())
        .expect_err("unknown udf");

    match error.find_root() {
        DataFusionError::External(source) => match source.downcast_ref::<UdfError>() {
            Some(UdfError::Unknown { name, .. }) => assert_eq!(name, "ghost_udf"),
            other => panic!("expected UdfError::Unknown, got {other:?}"),
        },
        other => panic!("expected an external UdfError, got {other}"),
    }
}
