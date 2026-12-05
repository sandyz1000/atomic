//! A registered SQL UDF is part of the registry fingerprint: a worker built without it
//! advertises another fingerprint and the driver refuses it at registration.

use std::sync::Arc;

use atomic_compute::registry::{
    REGISTRY_FINGERPRINT, TASK_REGISTRY, effective_body_hash, fingerprint_of,
};
use atomic_data::distributed::WorkerCapabilities;
use atomic_scheduler::{DistributedScheduler, SchedulerError};
use atomic_simtest::{Behavior, FakeWorker};
use atomic_sql::register_scalar_udf;
use atomic_sql::udf_registry::{UDF_TASK_PREFIX, body_hash};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};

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

fn caps(fingerprint: u64) -> WorkerCapabilities {
    WorkerCapabilities::new("w".to_string(), 2, vec![]).with_registry_fingerprint(fingerprint)
}

/// The fingerprint of this binary's registry minus every UDF entry: what a worker built
/// without the UDFs would advertise.
fn fingerprint_without_udfs() -> u64 {
    fingerprint_of(
        TASK_REGISTRY
            .values()
            .filter(|entry| !entry.task_name.starts_with(UDF_TASK_PREFIX))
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
