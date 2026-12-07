//! Differential tests: random pipelines must give the oracle's answer in local and
//! distributed mode (invariant I1).
//!
//! The interpreter and the `#[task]` set live in `integration/scenarios/pipeline_diff.rs`,
//! which the `integration` binary also runs as the distributed driver; this file includes the
//! same source so local mode executes identical code.
//!
//! Local tests run by default with `ATOMIC_SIM_CASES` cases (256 unless set). The distributed
//! ones need the `integration` binary:
//!
//! ```text
//! cargo build --release -p atomic-engine --bin integration
//! cargo test --release -p atomic-engine --test test_pipeline_diff -- --ignored --test-threads=1
//! ```
//!
//! A failure prints the shrunk case and `ATOMIC_SIM_SEED=<n>`; rerun with that variable to
//! replay it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_compute::context::Context;
use atomic_simtest::pipeline_gen::{
    Case, DistributedEngine, Engine, EngineFailure, NarrowOp, Outcome, SimConfig, TaskOp, check,
    check_all, coverage_cases,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

// The driver entry point is only used by the integration binary.
#[allow(dead_code)]
#[path = "../integration/scenarios/pipeline_diff.rs"]
mod pipeline_diff;

/// Local mode shares process-wide shuffle state, so local tests take turns on one context.
fn local_context() -> (MutexGuard<'static, ()>, Arc<Context>) {
    static LOCK: Mutex<()> = Mutex::new(());
    static CONTEXT: OnceLock<Arc<Context>> = OnceLock::new();
    let guard = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let ctx = CONTEXT
        .get_or_init(|| Context::local().expect("local context"))
        .clone();
    (guard, ctx)
}

struct LocalEngine(Arc<Context>);

impl Engine for LocalEngine {
    fn run(&mut self, case: &Case) -> Result<Outcome, EngineFailure> {
        pipeline_diff::execute(&self.0, case)
    }
}

fn describe(cases: &[(TaskOp, NarrowOp, Case)], failures: &[String]) -> String {
    format!(
        "{} of {} task-then-narrow cases disagree with the oracle:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    )
}

fn coverage_failures<E: Engine>(engine: &mut E) -> (Vec<(TaskOp, NarrowOp, Case)>, Vec<String>) {
    let cases = coverage_cases();
    let plain: Vec<Case> = cases.iter().map(|(_, _, case)| case.clone()).collect();
    let failures = check_all(engine, &plain);
    (cases, failures)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_local_coverage() {
    let (_guard, ctx) = local_context();
    let (cases, failures) = coverage_failures(&mut LocalEngine(ctx));
    assert!(failures.is_empty(), "{}", describe(&cases, &failures));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_local_random() {
    let (_guard, ctx) = local_context();
    check(
        &mut LocalEngine(ctx),
        "local mode",
        SimConfig::from_env(256, 256),
    );
}

fn integration_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_integration"))
}

fn distributed(workers: usize) -> DistributedEngine {
    DistributedEngine::start(&integration_binary(), "pipeline_diff", workers)
        .expect("start workers")
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_distributed_coverage() {
    let mut engine = distributed(2);
    let (cases, failures) = coverage_failures(&mut engine);
    assert!(failures.is_empty(), "{}", describe(&cases, &failures));
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_distributed_one() {
    check(&mut distributed(1), "1 worker", SimConfig::from_env(96, 32));
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_distributed_two() {
    check(
        &mut distributed(2),
        "2 workers",
        SimConfig::from_env(96, 32),
    );
}

#[test]
#[ignore = "requires pre-built integration binary and free TCP ports"]
fn test_distributed_three() {
    check(
        &mut distributed(3),
        "3 workers",
        SimConfig::from_env(96, 32),
    );
}
