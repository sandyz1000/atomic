//! Dev-only simulation harness for the Atomic distributed engine.
//!
//! This crate is test infrastructure. It is `publish = false`, is never linked into a
//! shipped binary, and must only appear under `[dev-dependencies]`. It does not change
//! production code: every fault is injected from outside, over the real wire protocol.
//!
//! | Module | Purpose |
//! | --- | --- |
//! | [`fake_worker`] | Scripted in-process worker: succeed, fail, hang, bad fingerprint, die mid-response |
//! | [`chaos_proxy`] | Frame-level fault-injecting TCP proxy |
//! | [`fault_script`] | Seeded fault plans and `ATOMIC_SIM_SEED` reporting |
//! | [`oracle`] | Sequential reference evaluator for pipelines |
//! | [`pipeline_gen`] | `proptest` pipeline generator and differential runner (oracle, local, distributed) |
//! | [`shuffle_stub`] | Loopback shuffle server that records which map outputs are read |
//! | `cluster` | Real worker processes with kill, freeze and restart (unix only) |
//! | `driver` | A long-lived driver process answering one pipeline case per line (unix only) |
//! | `soak` | Long-running chaos run behind the `soak` binary (unix only) |
//! | [`task_fixture`] | Minimal task envelopes |
//! | [`wire_frame`] | Whole-frame I/O shared by the fake worker and the proxy |
//!
//! # Reproducing a failure
//!
//! Randomised tests read their seed with [`SimSeed::from_env`] and hold a
//! [`SimSeed::report_on_failure`] guard, so a failing run prints `ATOMIC_SIM_SEED=<n>`.
//! Re-run with that variable set to replay the same fault schedule.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod chaos_proxy;
#[cfg(unix)]
pub mod driver;
pub mod fake_worker;
pub mod fault_script;
pub mod oracle;
pub mod pipeline_gen;
pub mod shuffle_stub;
pub mod task_fixture;
pub mod wire_frame;

#[cfg(unix)]
pub mod cluster;
#[cfg(unix)]
pub mod soak;

pub use chaos_proxy::{AppliedFault, ChaosProxy};
#[cfg(unix)]
pub use cluster::{ClusterError, ClusterResult, LocalCluster, integration_binary};
pub use fake_worker::{Behavior, FailureKind, FakeWorker, FakeWorkerBuilder};
pub use fault_script::{EventKind, Fault, FaultScript, SeedReport, SimSeed, SimSeedError};
pub use oracle::{
    Combine, Dataset, Expand, GroupFold, IntFn, IntPredicate, JoinKind, Kind, Op, Oracle,
    OracleError, Order, Pipeline, join_value,
};
pub use shuffle_stub::StubShuffleServer;
pub use task_fixture::{noop_steps, noop_task};
pub use wire_frame::{
    FrameError, FrameResult, RawFrame, probe_capabilities, read_frame, round_trip, write_bytes,
};
