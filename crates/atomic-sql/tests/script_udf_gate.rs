//! A worker refuses plans that carry script UDFs unless code shipping is enabled. This binary
//! never enables it, so every decode here runs under a closed gate.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod worker_stage;

use std::sync::Arc;

use atomic_compute::sandbox::SandboxLimits;
use atomic_data::distributed::SqlFailureKind;
use atomic_sql::distributed::StageTaskError;
use atomic_sql::stages::{AtomicPhysicalCodec, StageSplitter, plan_for_stages};
use atomic_sql::{Language, ScriptPolicy, ScriptScalarUdf, ScriptUdfError, ScriptUdfSpec};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::Volatility;

fn session_with_udf(language: Language, source: &str) -> SessionContext {
    let ctx = worker_stage::session();
    let spec = ScriptUdfSpec {
        name: "scaled".into(),
        language,
        source: source.into(),
        arg_types: vec![DataType::Int64],
        return_type: DataType::Int64,
        volatility: Volatility::Immutable,
    };
    let udf = ScriptScalarUdf::new(spec, SandboxLimits::default()).expect("udf");
    ctx.register_udf(udf.into_udf());
    ctx
}

/// The gate reads the process environment; skip rather than fail when a developer has opened it.
fn gate_is_closed() -> bool {
    std::env::var("ATOMIC_ALLOW_CODE_SHIPPING").is_err()
}

#[tokio::test]
async fn test_gated_decode() {
    if !gate_is_closed() {
        return;
    }
    let ctx = session_with_udf(Language::JavaScript, "x => x * 2");
    let plan = plan_for_stages(&ctx, "SELECT scaled(v) FROM t")
        .await
        .expect("plan");
    let stage = &StageSplitter::split(plan).expect("split").stages[0];
    let bytes = AtomicPhysicalCodec::default()
        .encode_plan(Arc::clone(&stage.plan))
        .expect("encode");

    let error = AtomicPhysicalCodec::default()
        .with_script_policy(ScriptPolicy::Gated)
        .decode_plan(&bytes, &SessionContext::new().task_ctx())
        .expect_err("gate is closed");

    match error.find_root() {
        DataFusionError::External(source) => {
            let typed = source.downcast_ref::<ScriptUdfError>();
            assert!(
                matches!(typed, Some(ScriptUdfError::CodeShipping(_))),
                "{typed:?}"
            );
            assert!(
                source.to_string().starts_with("code_shipping_disabled"),
                "{source}"
            );
        }
        other => panic!("expected an external typed error, got {other}"),
    }
}

#[tokio::test]
async fn test_open_decode() {
    let ctx = session_with_udf(Language::JavaScript, "x => x * 2");
    let plan = plan_for_stages(&ctx, "SELECT scaled(v) FROM t")
        .await
        .expect("plan");
    let stage = &StageSplitter::split(plan).expect("split").stages[0];
    let codec = AtomicPhysicalCodec::default();
    let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");

    // In-process decoding is not gated: the sandbox limits apply, nothing else is needed.
    assert!(
        codec
            .decode_plan(&bytes, &SessionContext::new().task_ctx())
            .is_ok()
    );
}

#[tokio::test]
async fn test_worker_refuses() {
    if !gate_is_closed() {
        return;
    }
    let ctx = session_with_udf(Language::Python, "lambda x: x * 2");

    let error = worker_stage::run_worker_task(&ctx, "SELECT scaled(v) FROM t")
        .await
        .expect_err("gate is closed");

    match error {
        StageTaskError::Failure(failure) => {
            assert_eq!(failure.kind, SqlFailureKind::Unsupported);
            assert!(
                failure.message.contains("code_shipping_disabled"),
                "{}",
                failure.message
            );
        }
        other => panic!("expected a typed failure, got {other}"),
    }
}

#[tokio::test]
async fn test_plain_plan_runs() {
    let ctx = worker_stage::session();

    let batches = worker_stage::run_worker_task(&ctx, "SELECT v + 1 FROM t")
        .await
        .expect("a plan without scripts is unaffected by the gate");

    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
}
