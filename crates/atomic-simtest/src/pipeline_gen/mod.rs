//! Random pipeline generation for differential tests (`proptest`).
//!
//! A generated [`Case`] is a source, a pipeline of ops and an action. The same case is
//! evaluated three ways and the answers compared:
//!
//! 1. the [`Oracle`](crate::Oracle), a sequential reference;
//! 2. local mode, through an [`Engine`] implemented where the `#[task]`s are registered;
//! 3. distributed mode, through [`DistributedEngine`] on a [`LocalCluster`](crate::LocalCluster).
//!
//! | Module | Purpose |
//! | --- | --- |
//! | `spec` | [`Case`], [`Action`], [`Outcome`] and the driver protocol, all `serde` |
//! | `strategy` | `proptest` strategies and the `_task`-then-narrow coverage list |
//! | `expected` | what the oracle expects from a case and how an outcome is compared |
//! | `runner` | the [`Engine`] trait, [`check`], and [`DistributedEngine`] |
//!
//! Local-mode tests run in the normal suite with a bounded number of cases (256 unless
//! `ATOMIC_SIM_CASES` says otherwise). Distributed-mode tests are `#[ignore]`d because they
//! need the `integration` binary and free TCP ports. A failure prints the shrunk case and
//! the `ATOMIC_SIM_SEED` that replays the run.

pub mod expected;
pub mod runner;
pub mod spec;
pub mod strategy;

pub use expected::{Check, Expected};
pub use runner::{CASES_ENV_VAR, Engine, SimConfig, check, check_all};
#[cfg(unix)]
pub use runner::{DistributedEngine, DistributedError};
pub use spec::{Action, Case, EngineFailure, Outcome, REPLY_PREFIX, Reply, Source};
pub use strategy::{NarrowOp, TaskOp, case, coverage_cases};
