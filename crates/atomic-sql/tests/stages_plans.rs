//! Stage-plan snapshots, `Unsupported` behaviour, the wire codec, and Parquet-backed plans.
//!
//! Snapshots live in `tests/snapshots/stages/`. Set `ATOMIC_UPDATE_SNAPSHOTS=1` to rewrite them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod differential;

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use atomic_sql::stages::{
    AtomicPhysicalCodec, IpcCompression, LocalStageRunner, SplitError, StageReaderExec,
    StageSplitter, plan_for_stages,
};
use datafusion::arrow::array::{Float64Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result as DfResult;
use datafusion::execution::context::SessionContext;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, displayable,
};
use datafusion::prelude::ParquetReadOptions;
use differential::compare::Order;
use differential::corpus::{Query, TPCH};
use differential::data::{register_edge_tables, register_tpch};
use differential::harness::{JoinMode, Setup, Verdict, check, check_with, session};

fn query(name: &str) -> &'static Query {
    TPCH.iter()
        .find(|q| q.name == name)
        .unwrap_or_else(|| panic!("no corpus query {name}"))
}

/// Compare `actual` with the stored snapshot (or rewrite it when updating).
fn assert_snapshot(name: &str, actual: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/snapshots/stages")
        .join(format!("{name}.txt"));
    if std::env::var_os("ATOMIC_UPDATE_SNAPSHOTS").is_some() {
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, actual).expect("write snapshot");
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|_| {
        panic!("missing snapshot {path:?}; run with ATOMIC_UPDATE_SNAPSHOTS=1")
    });
    assert_eq!(expected, actual, "stage plan changed for {name}");
}

async fn snapshot(name: &str, join_mode: JoinMode) {
    let setup = Setup {
        target_partitions: 4,
        join_mode,
    };
    let ctx = session(setup);
    register_tpch(&ctx, 0.002, 4);
    let plan = plan_for_stages(&ctx, query(name).sql).await.expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    assert_snapshot(name, &staged.to_string());
}

#[tokio::test]
async fn test_snapshot_q1() {
    snapshot("q1_pricing_summary", JoinMode::Default).await;
}

#[tokio::test]
async fn test_snapshot_q3() {
    snapshot("q3_shipping_priority", JoinMode::HashPartitioned).await;
}

#[tokio::test]
async fn test_snapshot_q4() {
    snapshot("q4_order_priority", JoinMode::HashPartitioned).await;
}

#[tokio::test]
async fn test_snapshot_q12() {
    snapshot("q12_shipping_modes", JoinMode::SortMerge).await;
}

#[tokio::test]
async fn test_snapshot_broadcast() {
    snapshot("left_join_nation", JoinMode::Default).await;
}

#[tokio::test]
async fn test_snapshot_window() {
    snapshot("window_topn", JoinMode::Default).await;
}

#[tokio::test]
async fn test_snapshot_subquery() {
    snapshot("scalar_subquery_filter", JoinMode::Default).await;
}

#[tokio::test]
async fn test_snapshot_union() {
    snapshot("union_distinct", JoinMode::Default).await;
}

#[tokio::test]
async fn test_split_deterministic() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::Default,
    });
    register_tpch(&ctx, 0.002, 4);
    let sql = query("q5_local_supplier").sql;
    let first =
        StageSplitter::split(plan_for_stages(&ctx, sql).await.expect("plan")).expect("split");
    let second =
        StageSplitter::split(plan_for_stages(&ctx, sql).await.expect("plan")).expect("split");
    assert_eq!(first.to_string(), second.to_string());
}

/// A node the splitter has no reason to trust.
#[derive(Debug)]
struct OpaqueExec {
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for OpaqueExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OpaqueExec")
    }
}

impl ExecutionPlan for OpaqueExec {
    fn name(&self) -> &str {
        "OpaqueExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

fn expect_unsupported(result: Result<impl fmt::Debug, SplitError>, expected_node: &str) {
    match result {
        Err(SplitError::Unsupported { node, .. }) => assert_eq!(node, expected_node),
        other => panic!("expected Unsupported({expected_node}), got {other:?}"),
    }
}

#[tokio::test]
async fn test_unsupported_unknown_node() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::Default,
    });
    register_edge_tables(&ctx);
    let inner = plan_for_stages(&ctx, "SELECT id FROM t_dups WHERE k > 1")
        .await
        .expect("plan");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(OpaqueExec { input: inner });
    expect_unsupported(StageSplitter::split(plan), "OpaqueExec");
}

#[tokio::test]
async fn test_unsupported_unknown_deep() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::HashPartitioned,
    });
    register_edge_tables(&ctx);
    let plan = plan_for_stages(&ctx, "SELECT a.id FROM t_dups a JOIN t_skew b ON a.k = b.k")
        .await
        .expect("plan");
    // Hide one scan under an unknown node, deep in a plan with several stage cuts.
    let wrapped = plan
        .transform_up(|node| {
            if node.name() == "DataSourceExec" {
                let opaque: Arc<dyn ExecutionPlan> = Arc::new(OpaqueExec { input: node });
                return Ok(Transformed::yes(opaque));
            }
            Ok(Transformed::no(node))
        })
        .expect("rewrite")
        .data;
    expect_unsupported(StageSplitter::split(wrapped), "OpaqueExec");
}

#[tokio::test]
async fn test_unsupported_write() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::Default,
    });
    register_edge_tables(&ctx);
    let plan = plan_for_stages(&ctx, "INSERT INTO t_empty SELECT id, k, v, s FROM t_dups")
        .await
        .expect("plan");
    expect_unsupported(StageSplitter::split(plan), "DataSinkExec");
}

#[tokio::test]
async fn test_unsupported_no_rows() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::Default,
    });
    register_edge_tables(&ctx);
    let inner = plan_for_stages(&ctx, "SELECT id FROM t_dups")
        .await
        .expect("plan");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(OpaqueExec { input: inner });
    // Both entry points refuse; there is no path from an unsupported plan to rows.
    assert!(StageSplitter::split(Arc::clone(&plan)).is_err());
    assert!(
        StageSplitter::default()
            .with_compression(atomic_sql::stages::IpcCompression::Lz4)
            .split_plan(plan)
            .is_err()
    );
}

fn write_parquet(dir: &Path, file: &str, ids: std::ops::Range<i64>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(
                ids.clone().map(|i| i % 17).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                ids.map(|i| i as f64 / 4.0).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch");
    let out = std::fs::File::create(dir.join(file)).expect("create");
    let mut writer = ArrowWriter::try_new(out, schema, None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
}

async fn parquet_session(dir: &Path) -> SessionContext {
    write_parquet(&dir.join("a"), "p0.parquet", 0..500);
    write_parquet(&dir.join("a"), "p1.parquet", 500..1000);
    write_parquet(&dir.join("a"), "p2.parquet", 1000..1500);
    write_parquet(&dir.join("b"), "p0.parquet", 0..40);
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::HashPartitioned,
    });
    for name in ["a", "b"] {
        let path = dir.join(name);
        ctx.register_parquet(
            name,
            path.to_str().expect("utf8"),
            ParquetReadOptions::default(),
        )
        .await
        .expect("register");
    }
    ctx
}

#[tokio::test]
async fn test_parquet_differential() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("a")).expect("mkdir");
    std::fs::create_dir_all(dir.path().join("b")).expect("mkdir");
    let ctx = parquet_session(dir.path()).await;
    for sql in [
        "SELECT k, count(*), sum(v) FROM a GROUP BY k",
        "SELECT a.k, count(*), sum(a.v + b.v) FROM a JOIN b ON a.k = b.k GROUP BY a.k",
        "SELECT * FROM a ORDER BY v DESC LIMIT 25",
        "SELECT a.v FROM a JOIN b ON a.k = b.k AND a.v = b.v",
    ] {
        match check(&ctx, sql, Order::Unordered).await {
            Ok(Verdict::Equal { .. }) => {}
            Ok(Verdict::Unsupported { node }) => panic!("unsupported {node}: {sql}"),
            Err(e) => panic!("{e}"),
        }
    }
}

#[tokio::test]
async fn test_dynamic_filter_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("a")).expect("mkdir");
    std::fs::create_dir_all(dir.path().join("b")).expect("mkdir");
    let ctx = parquet_session(dir.path()).await;
    // Planned without `configure_session`, so the join carries a dynamic filter whose build
    // bounds are shared by every partition.
    let plan = ctx
        .sql("SELECT a.v FROM a JOIN b ON a.k = b.k")
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("plan");
    expect_unsupported(StageSplitter::split(plan), "HashJoinExec");
}

#[tokio::test]
async fn test_codec_roundtrip() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::HashPartitioned,
    });
    register_tpch(&ctx, 0.002, 4);
    let codec = AtomicPhysicalCodec::default();
    let mut checked = 0;
    for name in [
        "q3_shipping_priority",
        "q4_order_priority",
        "window_topn",
        "scalar_subquery_filter",
    ] {
        let plan = plan_for_stages(&ctx, query(name).sql).await.expect("plan");
        let staged = StageSplitter::split(plan).expect("split");
        for stage in &staged.stages {
            let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");
            let back = codec.decode_plan(&bytes, &ctx.task_ctx()).expect("decode");
            let shown =
                |p: &Arc<dyn ExecutionPlan>| displayable(p.as_ref()).indent(false).to_string();
            assert_eq!(
                shown(&stage.plan),
                shown(&back),
                "{name} stage {}",
                stage.id
            );
            checked += 1;
        }
    }
    assert!(checked > 10);
}

#[tokio::test]
async fn test_codec_foreign_node() {
    let ctx = session(Setup {
        target_partitions: 2,
        join_mode: JoinMode::Default,
    });
    register_edge_tables(&ctx);
    let inner = plan_for_stages(&ctx, "SELECT id FROM t_dups")
        .await
        .expect("plan");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(OpaqueExec { input: inner });
    // A node the codec does not own goes to the inner codec, which rejects it with an error.
    assert!(AtomicPhysicalCodec::default().encode_plan(plan).is_err());
}

#[tokio::test]
async fn test_reader_unbound() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let reader = StageReaderExec::new(1, schema, Partitioning::UnknownPartitioning(2));
    let ctx = SessionContext::new();
    let error = reader
        .execute(0, ctx.task_ctx())
        .err()
        .expect("unbound reader must fail");
    assert!(error.to_string().contains("no StageInput"), "{error}");
}

#[tokio::test]
async fn test_runner_missing_data() {
    // An empty table must flow through every stage kind without special casing.
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::HashPartitioned,
    });
    register_edge_tables(&ctx);
    let plan = plan_for_stages(&ctx, "SELECT a.id, count(*) FROM t_empty a JOIN t_dups b ON a.k = b.k GROUP BY a.id ORDER BY a.id")
        .await
        .expect("plan");
    let staged = StageSplitter::split(plan).expect("split");
    let rows = LocalStageRunner::new(&ctx).run(&staged).await.expect("run");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[tokio::test]
async fn test_compressed_blobs() {
    let ctx = session(Setup {
        target_partitions: 4,
        join_mode: JoinMode::HashPartitioned,
    });
    register_tpch(&ctx, 0.002, 4);
    for compression in [IpcCompression::Lz4, IpcCompression::Zstd] {
        for name in [
            "q1_pricing_summary",
            "q3_shipping_priority",
            "q13_customer_distribution",
            "window_topn",
        ] {
            let q = query(name);
            match check_with(&ctx, q.sql, q.order, compression).await {
                Ok(Verdict::Equal { .. }) => {}
                Ok(Verdict::Unsupported { node }) => panic!("unsupported {node}: {name}"),
                Err(e) => panic!("{compression:?}: {e}"),
            }
        }
    }
}
