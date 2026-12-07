//! RDD tables and cached tables through the staged plan in this process.
//!
//! Every query runs on plain DataFusion (the oracle) over the same data, and through
//! `AtomicSqlContext::sql_distributed` with a local compute context: the plan splits into
//! stages, every stage is encoded and decoded, and `TableScanExec` reads its partitions through
//! the in-process table source. The results must agree.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod differential;

use std::sync::Arc;

use atomic_compute::context::Context;
use atomic_sql::conf::AtomicSqlConfig;
use atomic_sql::distributed::Placement;
use atomic_sql::errors::AtomicSqlError;
use atomic_sql::{AtomicSqlContext, DataFrame};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::{ParquetReadOptions, SessionConfig};
use differential::compare::{Order, compare};
use differential::corpus::TPCH;
use differential::data::{register_tpch, scale_factor};

const RDD_TABLES: [&str; 2] = ["lineitem", "orders"];
const FILE_TABLES: [&str; 6] = [
    "region", "nation", "supplier", "customer", "part", "partsupp",
];

struct Fixture {
    oracle: SessionContext,
    ctx: AtomicSqlContext,
    _dir: tempfile::TempDir,
}

/// `lineitem` and `orders` as RDD tables of four partitions, the rest as Parquet files.
async fn fixture() -> Fixture {
    let oracle = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    register_tpch(&oracle, scale_factor(), 4);
    let dir = tempfile::tempdir().expect("dir");
    let sc = Context::local().expect("local context");
    let ctx = AtomicSqlContext::builder()
        .config(AtomicSqlConfig {
            default_parallelism: 4,
            batch_size: 1024,
            enable_parquet_pruning: true,
        })
        .compute(Arc::clone(&sc))
        .build()
        .expect("context");
    for table in FILE_TABLES {
        let path = dir.path().join(table);
        let path = path.to_str().expect("utf8");
        oracle
            .table(table)
            .await
            .expect("table")
            .write_parquet(path, DataFrameWriteOptions::new(), None)
            .await
            .expect("write parquet");
        ctx.register_parquet(table, path, ParquetReadOptions::default())
            .await
            .expect("register parquet");
    }
    for table in RDD_TABLES {
        let batches = oracle
            .table(table)
            .await
            .expect("table")
            .collect()
            .await
            .expect("collect");
        ctx.register_rdd(table, sc.parallelize_typed(batches, 4))
            .expect("register rdd");
    }
    Fixture {
        oracle,
        ctx,
        _dir: dir,
    }
}

/// Register the result of `sql` on the oracle as an in-memory table named `name`.
async fn oracle_table(oracle: &SessionContext, name: &str, sql: &str) {
    let df = oracle.sql(sql).await.expect("oracle query");
    let schema = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await.expect("collect");
    oracle.deregister_table(name).expect("deregister");
    oracle
        .register_table(
            name,
            Arc::new(MemTable::try_new(schema, vec![batches]).expect("memtable")),
        )
        .expect("register");
}

async fn check(
    fixture: &Fixture,
    sql: &str,
    order: Order,
) -> atomic_sql::distributed::DistributedQuery {
    let expected = fixture
        .oracle
        .sql(sql)
        .await
        .expect("oracle")
        .collect()
        .await
        .expect("oracle rows");
    let actual = fixture.ctx.sql_distributed(sql).await.expect("distributed");
    if let Err(diff) = compare(&expected, &actual.batches, order) {
        panic!("{sql}\n{diff}");
    }
    actual
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

#[tokio::test]
async fn test_rdd_corpus() {
    let fixture = fixture().await;
    let wanted = [
        "scan_filter_project",
        "q1_pricing_summary",
        "q3_shipping_priority",
        "q4_order_priority",
        "q6_forecast_revenue",
        "q10_returned_items",
        "q12_shipping_modes",
    ];
    for query in TPCH.iter().filter(|q| wanted.contains(&q.name)) {
        let result = check(&fixture, query.sql, query.order).await;
        assert_eq!(result.placement, Placement::Driver, "{}", query.name);
        assert!(
            result.plan.contains("TableScanExec"),
            "{}: {}",
            query.name,
            result.plan
        );
        assert!(!result.plan.contains("RddScanExec"), "{}", query.name);
    }
}

#[tokio::test]
async fn test_rdd_file_join() {
    let fixture = fixture().await;
    let result = check(
        &fixture,
        "SELECT c_mktsegment, count(*) AS n, sum(o_totalprice) AS total \
         FROM orders JOIN customer ON o_custkey = c_custkey GROUP BY c_mktsegment",
        Order::Unordered,
    )
    .await;
    assert!(result.plan.contains("TableScanExec"), "{}", result.plan);
    assert!(result.plan.contains("DataSourceExec"), "{}", result.plan);
}

#[tokio::test]
async fn test_rdd_union() {
    let fixture = fixture().await;
    check(
        &fixture,
        "SELECT o_orderkey AS k FROM orders WHERE o_orderkey % 2 = 0 \
         UNION ALL SELECT l_orderkey AS k FROM lineitem WHERE l_quantity > 40",
        Order::Unordered,
    )
    .await;
}

#[tokio::test]
async fn test_rdd_driver_path() {
    let fixture = fixture().await;
    let sql = "SELECT count(*) AS n FROM lineitem WHERE l_quantity > 25";
    let expected = fixture
        .oracle
        .sql(sql)
        .await
        .expect("oracle")
        .collect()
        .await
        .expect("rows");
    let actual = fixture
        .ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("rows");
    compare(&expected, &actual, Order::Total).expect("driver path unchanged");
}

#[tokio::test]
async fn test_cached_table() {
    let fixture = fixture().await;
    let sql = "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue \
               FROM lineitem GROUP BY l_orderkey";
    oracle_table(&fixture.oracle, "revenue", sql).await;
    let cached = fixture
        .ctx
        .register_cached_table("revenue", sql)
        .await
        .expect("cached table");
    assert_eq!(cached.placement, Placement::Driver);
    assert!(cached.partitions >= 1);

    let result = check(
        &fixture,
        "SELECT o_orderpriority, count(*) AS n, sum(revenue) AS r \
         FROM revenue JOIN orders ON l_orderkey = o_orderkey GROUP BY o_orderpriority",
        Order::Unordered,
    )
    .await;
    assert!(result.plan.contains("stage_output"), "{}", result.plan);
    assert!(result.plan.contains("rdd_cache"), "{}", result.plan);
}

#[tokio::test]
async fn test_cached_file_join() {
    let fixture = fixture().await;
    let sql = "SELECT o_custkey, count(*) AS orders FROM orders GROUP BY o_custkey";
    oracle_table(&fixture.oracle, "per_customer", sql).await;
    fixture
        .ctx
        .register_cached_table("per_customer", sql)
        .await
        .expect("cached table");
    check(
        &fixture,
        "SELECT c_mktsegment, sum(orders) AS orders FROM per_customer \
         JOIN customer ON o_custkey = c_custkey GROUP BY c_mktsegment ORDER BY c_mktsegment",
        Order::Total,
    )
    .await;
}

#[tokio::test]
async fn test_cached_dataframe() {
    let fixture = fixture().await;
    let sql = "SELECT l_shipmode, count(*) AS n FROM lineitem GROUP BY l_shipmode";
    oracle_table(&fixture.oracle, "modes", sql).await;
    let df: DataFrame = fixture.ctx.sql(sql).await.expect("dataframe");
    fixture
        .ctx
        .register_cached_dataframe("modes", df)
        .await
        .expect("cached dataframe");
    check(
        &fixture,
        "SELECT l_shipmode, n FROM modes WHERE n > 0 ORDER BY l_shipmode",
        Order::Total,
    )
    .await;
}

#[tokio::test]
async fn test_cached_driver_path() {
    let fixture = fixture().await;
    let sql = "SELECT n_regionkey, count(*) AS n FROM nation GROUP BY n_regionkey";
    oracle_table(&fixture.oracle, "regions", sql).await;
    fixture
        .ctx
        .register_cached_table("regions", sql)
        .await
        .expect("cached table");
    let actual = fixture
        .ctx
        .sql("SELECT * FROM regions")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("rows");
    let expected = fixture
        .oracle
        .sql("SELECT * FROM regions")
        .await
        .expect("oracle")
        .collect()
        .await
        .expect("rows");
    compare(&expected, &actual, Order::Unordered)
        .expect("a local cached table reads on the driver");
}

#[tokio::test]
async fn test_drop_cached() {
    let fixture = fixture().await;
    fixture
        .ctx
        .register_cached_table("tmp", "SELECT n_name FROM nation")
        .await
        .expect("cached table");
    let first = fixture
        .ctx
        .sql_distributed("SELECT count(*) AS n FROM tmp")
        .await
        .expect("query");
    assert_eq!(rows(&first.batches), 1);

    fixture.ctx.drop_cached_table("tmp").await.expect("drop");
    let error = fixture
        .ctx
        .sql_distributed("SELECT count(*) FROM tmp")
        .await
        .expect_err("dropped");
    assert!(error.to_string().contains("tmp"), "{error}");
    let again = fixture
        .ctx
        .drop_cached_table("tmp")
        .await
        .expect_err("gone");
    assert!(matches!(again, AtomicSqlError::TableNotFound(_)), "{again}");
}

#[tokio::test]
async fn test_drop_rdd_table() {
    let fixture = fixture().await;
    let error = fixture
        .ctx
        .drop_cached_table("lineitem")
        .await
        .expect_err("an RDD table is not a cached table");
    assert!(matches!(error, AtomicSqlError::TableNotFound(_)), "{error}");
}

#[tokio::test]
async fn test_replace_table() {
    let fixture = fixture().await;
    for query in [
        "SELECT n_name AS a FROM nation",
        "SELECT n_name AS a FROM nation WHERE n_regionkey = 1",
    ] {
        oracle_table(&fixture.oracle, "snapshot", query).await;
        fixture
            .ctx
            .register_cached_table("snapshot", query)
            .await
            .expect("cached table");
        check(&fixture, "SELECT count(*) AS n FROM snapshot", Order::Total).await;
    }
}

#[tokio::test]
async fn test_cached_read_only() {
    let fixture = fixture().await;
    let error = fixture
        .ctx
        .register_cached_table("bad", "DROP TABLE nation")
        .await
        .expect_err("a cached table is built from a query");
    assert!(matches!(error, AtomicSqlError::NotAllowed(_)), "{error}");
}

#[tokio::test]
async fn test_table_locations() {
    let fixture = fixture().await;
    let locations = fixture.ctx.table_locations("lineitem").expect("locations");
    assert!(locations.is_empty(), "no workers, nothing stored on one");
    let error = fixture
        .ctx
        .table_locations("nation")
        .expect_err("a file table");
    assert!(matches!(error, AtomicSqlError::TableNotFound(_)), "{error}");
}
