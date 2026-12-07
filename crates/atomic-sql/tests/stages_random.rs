//! Generated differential tests: random schemas, data and queries run through plain DataFusion
//! and through split + serialize + `LocalStageRunner`.
//!
//! `ATOMIC_SIM_CASES` sets the case count (default 128).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod differential;

use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use differential::compare::Order;
use differential::data::register;
use differential::harness::{JoinMode, Setup, Verdict, check, session};
use proptest::prelude::*;
use tokio::runtime::{Builder, Runtime};

fn sim_cases() -> u32 {
    std::env::var("ATOMIC_SIM_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(128)
}

fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

#[derive(Debug, Clone)]
struct Row {
    k: Option<i64>,
    v: Option<i32>,
    s: Option<u8>,
    g: i32,
    b: Option<bool>,
    d: i32,
}

#[derive(Debug, Clone)]
struct TableSpec {
    rows: Vec<Row>,
    partitions: usize,
    /// Bit 0: `g` (Int32), bit 1: `b` (Boolean), bit 2: `d` (Date32).
    extra_columns: u8,
}

fn row() -> impl Strategy<Value = Row> {
    (
        prop::option::weighted(0.85, 0i64..6),
        prop::option::weighted(0.85, -400i32..400),
        prop::option::weighted(0.85, 0u8..4),
        0i32..3,
        prop::option::of(any::<bool>()),
        0i32..400,
    )
        .prop_map(|(k, v, s, g, b, d)| Row { k, v, s, g, b, d })
}

fn table() -> impl Strategy<Value = TableSpec> {
    (prop::collection::vec(row(), 0..40), 1usize..7, 0u8..8).prop_map(
        |(rows, partitions, extra_columns)| TableSpec {
            rows,
            partitions,
            extra_columns,
        },
    )
}

fn register_spec(
    ctx: &datafusion::execution::context::SessionContext,
    name: &str,
    spec: &TableSpec,
) {
    let rows = &spec.rows;
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from((0..rows.len() as i64).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.k).collect::<Vec<_>>(),
        )),
        // Multiples of 1/8 sum exactly in any order, so float noise cannot hide a real difference.
        Arc::new(Float64Array::from(
            rows.iter()
                .map(|r| r.v.map(|v| f64::from(v) / 8.0))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.s.map(|s| ["w", "x", "y", "z"][usize::from(s)]))
                .collect::<Vec<_>>(),
        )),
    ];
    if spec.extra_columns & 1 != 0 {
        fields.push(Field::new("g", DataType::Int32, false));
        columns.push(Arc::new(Int32Array::from(
            rows.iter().map(|r| r.g).collect::<Vec<_>>(),
        )));
    }
    if spec.extra_columns & 2 != 0 {
        fields.push(Field::new("b", DataType::Boolean, true));
        columns.push(Arc::new(BooleanArray::from(
            rows.iter().map(|r| r.b).collect::<Vec<_>>(),
        )));
    }
    if spec.extra_columns & 4 != 0 {
        fields.push(Field::new("d", DataType::Date32, false));
        columns.push(Arc::new(Date32Array::from(
            rows.iter().map(|r| r.d).collect::<Vec<_>>(),
        )));
    }
    register(
        ctx,
        name,
        Arc::new(Schema::new(fields)),
        columns,
        spec.partitions,
    );
}

#[derive(Debug, Clone)]
struct Case {
    a: TableSpec,
    b: TableSpec,
    setup: (usize, usize),
    shape: u8,
    p: [i64; 3],
}

fn case() -> impl Strategy<Value = Case> {
    (
        table(),
        table(),
        (prop::sample::select(vec![1usize, 2, 4, 8, 16]), 0usize..4),
        0u8..16,
        [0i64..8, 0i64..8, 0i64..8],
    )
        .prop_map(|(a, b, setup, shape, p)| Case {
            a,
            b,
            setup,
            shape,
            p,
        })
}

fn predicate(p: i64) -> String {
    match p % 6 {
        0 => format!("k > {}", p % 4),
        1 => format!("v < {}", p),
        2 => "s IS NULL".to_string(),
        3 => format!("k IN ({}, {})", p % 3, p % 5),
        4 => "k % 2 = 0 AND v IS NOT NULL".to_string(),
        _ => "s LIKE 'x%' OR k IS NULL".to_string(),
    }
}

const JOINS: [&str; 4] = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"];

/// SQL and result ordering for the case's `shape`.
fn render(case: &Case) -> (String, Order) {
    let [p0, p1, p2] = case.p;
    let join = JOINS[(p0 % 4) as usize];
    let extra = if p1 % 2 == 0 { " AND a.v > b.v" } else { "" };
    let filter = predicate(p1);
    let negate = if p2 % 2 == 0 { "NOT " } else { "" };
    let (sql, order) = match case.shape {
        0 => (format!("SELECT * FROM a WHERE {filter}"), Order::Unordered),
        1 => (
            format!(
                "SELECT k, count(*), sum(v), min(v), max(v), avg(v), count(DISTINCT s) FROM a WHERE {filter} GROUP BY k HAVING count(*) > {}",
                p2 % 3
            ),
            Order::Unordered,
        ),
        2 => (
            format!("SELECT count(*), sum(v), min(s), max(k) FROM a WHERE {filter}"),
            Order::Total,
        ),
        3 => (
            format!("SELECT a.id, b.id FROM a {join} b ON a.k = b.k{extra}"),
            Order::Unordered,
        ),
        4 => (
            format!("SELECT a.id FROM a WHERE {negate}EXISTS (SELECT 1 FROM b WHERE b.k = a.k{})", if p1 % 2 == 0 { " AND b.v > a.v" } else { "" }),
            Order::Unordered,
        ),
        5 => (
            format!("SELECT a.id FROM a WHERE a.k {negate}IN (SELECT k FROM b)"),
            Order::Unordered,
        ),
        6 => (
            format!(
                "SELECT id, k, v FROM a ORDER BY k {} NULLS {}, id LIMIT {}",
                if p0 % 2 == 0 { "DESC" } else { "ASC" },
                if p1 % 2 == 0 { "FIRST" } else { "LAST" },
                p2 + 1
            ),
            Order::Total,
        ),
        7 => (
            "SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) AS rn, sum(v) OVER (PARTITION BY k) AS sv FROM a".to_string(),
            Order::Unordered,
        ),
        8 => (
            format!("SELECT k FROM a UNION{} SELECT k FROM b", if p0 % 2 == 0 { " ALL" } else { "" }),
            Order::Unordered,
        ),
        9 => ("SELECT DISTINCT k, s FROM a".to_string(), Order::Unordered),
        10 => (
            "SELECT a.k, count(*), sum(b.v) FROM a JOIN b ON a.k = b.k GROUP BY a.k ORDER BY a.k".to_string(),
            Order::Total,
        ),
        11 => (
            "SELECT id FROM a WHERE v > (SELECT avg(v) FROM b)".to_string(),
            Order::Unordered,
        ),
        12 => (
            format!("SELECT a.id, b.id FROM a {join} b ON a.v < b.v"),
            Order::Unordered,
        ),
        13 => (
            format!(
                "SELECT a.k, count(*) FROM a LEFT JOIN b ON a.k = b.k GROUP BY a.k HAVING count(*) > {}",
                p2 % 3
            ),
            Order::Unordered,
        ),
        14 => (
            format!("SELECT s, sum(v) OVER (ORDER BY id ROWS BETWEEN {} PRECEDING AND CURRENT ROW) AS m FROM a", p0 % 3),
            Order::Unordered,
        ),
        _ => (
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k ORDER BY a.id, b.id LIMIT 7".to_string(),
            Order::Total,
        ),
    };
    (sql, order)
}

fn run_case(case: &Case) -> Result<(), TestCaseError> {
    let setup = Setup {
        target_partitions: case.setup.0,
        join_mode: JoinMode::ALL[case.setup.1],
    };
    let ctx = session(setup);
    register_spec(&ctx, "a", &case.a);
    register_spec(&ctx, "b", &case.b);
    let (sql, order) = render(case);
    match runtime().block_on(check(&ctx, &sql, order)) {
        Ok(Verdict::Equal { .. }) => Ok(()),
        Ok(Verdict::Unsupported { node }) => Err(TestCaseError::fail(format!(
            "unexpected Unsupported at {node} [{setup}]: {sql}"
        ))),
        Err(e) => Err(TestCaseError::fail(format!("[{setup}] {e}"))),
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: sim_cases(),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn test_random_queries(case in case()) {
        run_case(&case)?;
    }
}
