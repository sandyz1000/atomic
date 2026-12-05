//! A registered SQL UDF (scalar or aggregate) is part of the registry fingerprint: a worker built
//! without it advertises another fingerprint and the driver refuses it at registration. A script
//! UDF is data in the plan, so registering one leaves the fingerprint alone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_compute::registry::{
    REGISTRY_FINGERPRINT, TASK_REGISTRY, effective_body_hash, fingerprint_of,
};
use atomic_data::distributed::WorkerCapabilities;
use atomic_scheduler::{DistributedScheduler, SchedulerError};
use atomic_simtest::{Behavior, FakeWorker};
use atomic_sql::udf_registry::{UDAF_TASK_PREFIX, UDF_TASK_PREFIX, UDWF_TASK_PREFIX, body_hash};
use atomic_sql::{
    AtomicSqlContext, Language, ScriptUdfSpec, register_aggregate_udf, register_scalar_udf,
};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, ColumnarValue, ScalarUDF, Volatility, create_udaf, create_udf,
};

fn identity() -> ScalarUDF {
    create_udf(
        "fingerprinted_udf",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    )
}

register_scalar_udf!("fingerprinted_udf", || identity());

#[derive(Debug)]
struct Rows(i64);

impl Accumulator for Rows {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::error::Result<()> {
        self.0 += values[0].len() as i64;
        Ok(())
    }

    fn evaluate(&mut self) -> datafusion::error::Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.0)))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> datafusion::error::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.0))])
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> datafusion::error::Result<()> {
        Ok(())
    }
}

fn rows_agg() -> AggregateUDF {
    create_udaf(
        "fingerprinted_agg",
        vec![DataType::Int64],
        std::sync::Arc::new(DataType::Int64),
        Volatility::Immutable,
        std::sync::Arc::new(|_| Ok(Box::new(Rows(0)))),
        std::sync::Arc::new(vec![DataType::Int64]),
    )
}

register_aggregate_udf!("fingerprinted_agg", || rows_agg());

fn caps(fingerprint: u64) -> WorkerCapabilities {
    WorkerCapabilities::new("w".to_string(), 2, vec![]).with_registry_fingerprint(fingerprint)
}

/// The fingerprint of this binary's registry minus every UDF entry: what a worker built
/// without the UDFs would advertise.
fn fingerprint_without_udfs() -> u64 {
    fingerprint_of(
        TASK_REGISTRY
            .values()
            .filter(|entry| {
                ![UDF_TASK_PREFIX, UDAF_TASK_PREFIX, UDWF_TASK_PREFIX]
                    .iter()
                    .any(|prefix| entry.task_name.starts_with(prefix))
            })
            .map(|entry| (entry.task_name, effective_body_hash(entry))),
    )
}

#[test]
fn test_udf_in_registry() {
    let entry = TASK_REGISTRY
        .get("sql_udf::fingerprinted_udf")
        .expect("udf task entry");

    assert_eq!(
        entry.body_hash,
        body_hash("fingerprinted_udf", "|| identity()")
    );
}

#[test]
fn test_udaf_in_registry() {
    let entry = TASK_REGISTRY
        .get("sql_udaf::fingerprinted_agg")
        .expect("udaf task entry");

    assert_eq!(
        entry.body_hash,
        body_hash("fingerprinted_agg", "|| rows_agg()")
    );
}

#[test]
fn test_script_not_fingerprinted() {
    let before = *REGISTRY_FINGERPRINT;
    let ctx = AtomicSqlContext::new();

    ctx.register_script_udf(ScriptUdfSpec {
        name: "scripted".into(),
        language: Language::Python,
        source: "lambda x: x".into(),
        arg_types: vec![DataType::Int64],
        return_type: DataType::Int64,
        volatility: Volatility::Immutable,
    })
    .expect("register");

    assert_eq!(*REGISTRY_FINGERPRINT, before);
    assert!(
        TASK_REGISTRY
            .values()
            .all(|entry| !entry.task_name.contains("scripted"))
    );
}

#[test]
fn test_udf_changes_fingerprint() {
    assert_ne!(*REGISTRY_FINGERPRINT, fingerprint_without_udfs());
}

#[test]
fn test_hash_covers_body() {
    assert_ne!(
        body_hash("fingerprinted_udf", "|| identity()"),
        body_hash("fingerprinted_udf", "|| other()")
    );
}

#[test]
fn test_worker_without_udf() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let with_udf = runtime
        .block_on(FakeWorker::spawn(Behavior::succeed()))
        .expect("worker");
    let without_udf = runtime
        .block_on(FakeWorker::spawn(Behavior::succeed()))
        .expect("worker");
    let driver = DistributedScheduler::new(1).with_driver_fingerprint(*REGISTRY_FINGERPRINT);

    assert!(
        driver
            .register_worker(with_udf.addr(), caps(*REGISTRY_FINGERPRINT))
            .is_ok()
    );
    assert!(matches!(
        driver.register_worker(without_udf.addr(), caps(fingerprint_without_udfs())),
        Err(SchedulerError::WorkerRejected { .. })
    ));
}
