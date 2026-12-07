//! Differential tests: every corpus query runs on plain DataFusion (the oracle) and through
//! split + serialize + `LocalStageRunner`; the results must agree.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod differential;

use differential::corpus::{EDGE, EDGE_FIXED, EDGE_TABLES, EXPECTED_UNSUPPORTED, Query, TPCH};
use differential::data::{register_edge_tables, register_tpch, scale_factor};
use differential::harness::{JoinMode, Setup, Verdict, check, session};

#[derive(Default)]
struct Tally {
    queries: usize,
    stages: usize,
    unsupported: Vec<String>,
    failures: Vec<String>,
}

impl Tally {
    async fn run(
        &mut self,
        setup: Setup,
        ctx: &datafusion::execution::context::SessionContext,
        label: &str,
        query: &Query,
        sql: &str,
    ) {
        self.queries += 1;
        match check(ctx, sql, query.order).await {
            Ok(Verdict::Equal { stages }) => self.stages += stages,
            Ok(Verdict::Unsupported { node }) => {
                let expected = EXPECTED_UNSUPPORTED.iter().any(|(name, _)| *name == label);
                let entry = format!("{label} [{setup}] -> {node}");
                if expected {
                    self.unsupported.push(entry);
                } else {
                    self.failures
                        .push(format!("unexpected Unsupported: {entry}"));
                }
            }
            Err(e) => self.failures.push(format!("{label} [{setup}]: {e}")),
        }
    }

    fn finish(self, what: &str) {
        println!(
            "{what}: {} queries, {} stages, {} expected-unsupported",
            self.queries,
            self.stages,
            self.unsupported.len()
        );
        for entry in &self.unsupported {
            println!("  unsupported: {entry}");
        }
        assert!(
            self.failures.is_empty(),
            "{} of {} queries failed:\n{}",
            self.failures.len(),
            self.queries,
            self.failures.join("\n\n")
        );
    }
}

async fn run_tpch(target_partitions: usize) {
    let mut tally = Tally::default();
    for join_mode in JoinMode::ALL {
        let setup = Setup {
            target_partitions,
            join_mode,
        };
        let ctx = session(setup);
        register_tpch(&ctx, scale_factor(), 4);
        for query in TPCH {
            tally.run(setup, &ctx, query.name, query, query.sql).await;
        }
    }
    tally.finish(&format!("tpch tp={target_partitions}"));
}

async fn run_edge(target_partitions: usize) {
    let mut tally = Tally::default();
    for join_mode in JoinMode::ALL {
        let setup = Setup {
            target_partitions,
            join_mode,
        };
        let ctx = session(setup);
        register_edge_tables(&ctx);
        for query in EDGE {
            for table in EDGE_TABLES {
                let sql = query.sql.replace("{t}", table);
                let label = format!("{}@{table}", query.name);
                tally.run(setup, &ctx, &label, query, &sql).await;
            }
        }
        for query in EDGE_FIXED {
            tally.run(setup, &ctx, query.name, query, query.sql).await;
        }
    }
    tally.finish(&format!("edge tp={target_partitions}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tpch_tp1() {
    run_tpch(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tpch_tp4() {
    run_tpch(4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tpch_tp16() {
    run_tpch(16).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_edge_tp1() {
    run_edge(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_edge_tp4() {
    run_edge(4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_edge_tp16() {
    run_edge(16).await;
}
