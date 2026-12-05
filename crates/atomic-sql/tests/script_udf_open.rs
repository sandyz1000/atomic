//! Worker-side evaluation of script UDFs once code shipping is enabled.
//!
//! The gate is process-global and only ever opens, so everything that depends on its state runs
//! in one test, in order: enabled without a token, then with one.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod worker_stage;

use std::time::{Duration, Instant};

use atomic_compute::runtimes::code_policy::apply_config;
use atomic_compute::sandbox::SandboxLimits;
use atomic_data::distributed::SqlFailureKind;
use atomic_sql::distributed::StageTaskError;
use atomic_sql::{Language, ScriptScalarUdf, ScriptUdfSpec};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::Volatility;

fn register(
    ctx: &SessionContext,
    name: &str,
    language: Language,
    source: &str,
    limits: SandboxLimits,
) {
    let spec = ScriptUdfSpec {
        name: name.into(),
        language,
        source: source.into(),
        arg_types: vec![DataType::Int64],
        return_type: DataType::Int64,
        volatility: Volatility::Immutable,
    };
    ctx.register_udf(ScriptScalarUdf::new(spec, limits).expect("udf").into_udf());
}

fn values(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .iter()
                .flatten()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn test_gate_sequence() {
    if std::env::var("ATOMIC_AUTH_TOKEN").is_ok() {
        return;
    }
    let ctx = worker_stage::session();
    let quick = SandboxLimits {
        timeout: Duration::from_millis(1500),
        ..SandboxLimits::default()
    };
    register(
        &ctx,
        "js_double",
        Language::JavaScript,
        "x => x * 2",
        quick.clone(),
    );
    register(
        &ctx,
        "py_double",
        Language::Python,
        "lambda x: x * 2",
        quick.clone(),
    );
    register(
        &ctx,
        "spin",
        Language::JavaScript,
        "x => { while (true) {} }",
        quick,
    );

    // Enabled, but no token: still refused, with its own code.
    apply_config(true);
    let error = worker_stage::run_worker_task(&ctx, "SELECT js_double(v) FROM t")
        .await
        .expect_err("no token");
    match error {
        StageTaskError::Failure(failure) => {
            assert_eq!(failure.kind, SqlFailureKind::Unsupported);
            assert!(
                failure.message.contains("code_shipping_no_token"),
                "{}",
                failure.message
            );
        }
        other => panic!("expected a typed failure, got {other}"),
    }

    atomic_data::env::set_auth_token("a-cluster-token".to_string());

    for query in ["SELECT js_double(v) FROM t", "SELECT py_double(v) FROM t"] {
        let batches = worker_stage::run_worker_task(&ctx, query)
            .await
            .expect(query);
        assert_eq!(values(&batches), vec![2, 4, 6], "{query}");
    }

    // The limits the plan carries bound the worker: the loop ends at the registered timeout.
    let started = Instant::now();
    let error = worker_stage::run_worker_task(&ctx, "SELECT spin(v) FROM t")
        .await
        .expect_err("timeout");
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    match error {
        StageTaskError::Failure(failure) => {
            assert!(
                failure.message.contains("script_udf[timeout]"),
                "{}",
                failure.message
            );
        }
        other => panic!("expected a typed failure, got {other}"),
    }

    let batches = worker_stage::run_worker_task(&ctx, "SELECT js_double(v) FROM t")
        .await
        .expect("the worker keeps serving");
    assert_eq!(values(&batches), vec![2, 4, 6]);
}
