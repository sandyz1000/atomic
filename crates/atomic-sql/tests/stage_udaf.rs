//! Aggregate UDFs named in distributed plans: registered at compile time, encoded as a name,
//! rebuilt from the registry on decode. The partial state columns cross the stage boundary as
//! Arrow, and the final stage merges them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_sql::stages::{AtomicPhysicalCodec, LocalStageRunner, StageSplitter, plan_for_stages};
use atomic_sql::udf_registry::{lookup_aggregate_udf, registered_aggregate_udf_names};
use atomic_sql::{AtomicSqlContext, UdfError};
use datafusion::arrow::array::{Float64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{Volatility, create_udaf};

mod udafs;
use udafs::PopVar;

fn batch(offset: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("x", DataType::Float64, false),
        Field::new("w", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                (0..40).map(|i| format!("key{}", i % 4)).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                (0..40).map(|i| (i + offset) as f64).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                (0..40).map(|i| (1 + i % 5) as f64).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

fn context() -> AtomicSqlContext {
    let ctx = AtomicSqlContext::new();
    ctx.register_partitioned_batches("t", vec![vec![batch(0)], vec![batch(7)], vec![batch(3)]])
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

const GROUPED: &str = "SELECT k, weighted_avg(x, w) AS wa, pop_var(x) AS v, COUNT(*) AS n FROM t GROUP BY k ORDER BY k";
const GLOBAL: &str = "SELECT weighted_avg(x, w) AS wa, pop_var(x) AS v FROM t";

#[test]
fn test_registered_names() {
    let names = registered_aggregate_udf_names();
    assert!(names.contains(&"weighted_avg") && names.contains(&"pop_var"));
    assert_eq!(
        lookup_aggregate_udf("pop_var").expect("udaf").name(),
        "pop_var"
    );
}

#[tokio::test]
async fn test_split_partial_final() {
    let ctx = context();
    let plan = plan_for_stages(ctx.inner(), GROUPED).await.expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let text = staged.to_string();

    assert!(staged.stages.len() >= 2, "{text}");
    assert!(text.contains("mode=Partial"), "{text}");
    assert!(text.contains("weighted_avg"), "{text}");
}

#[tokio::test]
async fn test_codec_roundtrip() {
    let ctx = context();
    let plan = plan_for_stages(ctx.inner(), GROUPED).await.expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let codec = AtomicPhysicalCodec::default();

    for stage in &staged.stages {
        let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");
        // A bare session knows neither UDAF; the registry supplies them.
        let decoded = codec
            .decode_plan(&bytes, &SessionContext::new().task_ctx())
            .expect("decode");
        let shown = |plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>| {
            datafusion::physical_plan::displayable(plan.as_ref())
                .indent(false)
                .to_string()
        };
        assert_eq!(shown(&decoded), shown(&stage.plan));
    }
}

#[tokio::test]
async fn test_local_runner() {
    let ctx = context();
    for query in [GROUPED, GLOBAL] {
        let plan = plan_for_stages(ctx.inner(), query).await.expect("plan");
        let staged = StageSplitter::split(plan).expect("split");

        let batches = LocalStageRunner::new(ctx.inner())
            .run(&staged)
            .await
            .expect("run");

        let expected = direct(&ctx, query).await;
        assert_eq!(
            datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)
                .expect("concat"),
            datafusion::arrow::compute::concat_batches(&expected[0].schema(), &expected)
                .expect("concat"),
            "{query}"
        );
    }
}

#[tokio::test]
async fn test_distributed_api() {
    let ctx = context();
    for query in [GROUPED, GLOBAL] {
        let staged = ctx.sql_distributed(query).await.expect("distributed");
        assert_eq!(staged.batches, direct(&ctx, query).await, "{query}");
    }
}

#[tokio::test]
async fn test_unknown_udaf() {
    let driver = context();
    driver.inner().register_udaf(create_udaf(
        "ghost_agg",
        vec![DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(PopVar::default()))),
        Arc::new(vec![DataType::UInt64, DataType::Float64, DataType::Float64]),
    ));
    let plan = plan_for_stages(driver.inner(), "SELECT ghost_agg(x) FROM t")
        .await
        .expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let codec = AtomicPhysicalCodec::default();

    // The worker's task context has no `ghost_agg` and neither does its registry.
    let error = staged
        .stages
        .iter()
        .find_map(|stage| {
            let bytes = codec.encode_plan(Arc::clone(&stage.plan)).ok()?;
            codec
                .decode_plan(&bytes, &SessionContext::new().task_ctx())
                .err()
        })
        .expect("a stage fails to decode");

    match error.find_root() {
        DataFusionError::External(source) => match source.downcast_ref::<UdfError>() {
            Some(UdfError::Unknown { name, .. }) => assert_eq!(name, "ghost_agg"),
            other => panic!("expected UdfError::Unknown, got {other:?}"),
        },
        other => panic!("expected an external UdfError, got {other}"),
    }
}
