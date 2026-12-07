//! Deterministic in-memory data: a TPC-H-shaped schema and a set of awkward small tables.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;

/// SplitMix64: a small deterministic generator, so every run sees the same data.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `lo..hi`.
    pub fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next_u64() % (hi - lo) as u64) as i64
    }

    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.next_u64() as usize % items.len()]
    }

    pub fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }
}

/// Split `columns` into `partitions` roughly equal MemTable partitions and register it.
pub fn register(
    ctx: &SessionContext,
    name: &str,
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
    partitions: usize,
) {
    let rows = columns.first().map_or(0, |c| c.len());
    let per = rows.div_ceil(partitions.max(1)).max(1);
    let mut parts = Vec::with_capacity(partitions);
    for p in 0..partitions {
        let start = (p * per).min(rows);
        let len = per.min(rows - start);
        if len == 0 {
            parts.push(vec![]);
            continue;
        }
        let sliced: Vec<ArrayRef> = columns.iter().map(|c| c.slice(start, len)).collect();
        parts.push(vec![
            RecordBatch::try_new(Arc::clone(&schema), sliced).expect("batch"),
        ]);
    }
    let table = MemTable::try_new(schema, parts).expect("memtable");
    ctx.register_table(name, Arc::new(table)).expect("register");
}

/// Every TPC-H column is declared nullable. DataFusion's sort-merge full join with a pushed-down
/// filter emits NULLs into non-nullable fields and fails its own schema check.
fn field(name: &str, ty: DataType, _nullable: bool) -> Field {
    Field::new(name, ty, true)
}

fn utf8(values: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn ints(values: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn floats(values: Vec<f64>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
}

fn dates(values: Vec<i32>) -> ArrayRef {
    Arc::new(Date32Array::from(values))
}

fn text(values: Vec<String>) -> ArrayRef {
    utf8(values.into_iter().map(Some).collect())
}

/// Days since the epoch for 1992-01-01, the start of the TPC-H date range.
const DATE_START: i32 = 8035;
const DATE_SPAN: i64 = 2406;

const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];
const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
const SHIPMODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];
const INSTRUCT: [&str; 4] = [
    "DELIVER IN PERSON",
    "COLLECT COD",
    "NONE",
    "TAKE BACK RETURN",
];
const BRANDS: [&str; 5] = ["Brand#11", "Brand#12", "Brand#23", "Brand#34", "Brand#45"];
const TYPES: [&str; 6] = [
    "STANDARD ANODIZED TIN",
    "SMALL PLATED COPPER",
    "MEDIUM BRUSHED BRASS",
    "PROMO BURNISHED NICKEL",
    "PROMO POLISHED STEEL",
    "ECONOMY ANODIZED STEEL",
];
const CONTAINERS: [&str; 4] = ["SM CASE", "SM BOX", "MED BAG", "LG PACK"];
const WORDS: [&str; 8] = [
    "green", "blue", "special", "requests", "pending", "final", "regular", "deposits",
];
const NATIONS: [(&str, i64); 25] = [
    ("ALGERIA", 0),
    ("ARGENTINA", 1),
    ("BRAZIL", 1),
    ("CANADA", 1),
    ("EGYPT", 4),
    ("ETHIOPIA", 0),
    ("FRANCE", 3),
    ("GERMANY", 3),
    ("INDIA", 2),
    ("INDONESIA", 2),
    ("IRAN", 4),
    ("IRAQ", 4),
    ("JAPAN", 2),
    ("JORDAN", 4),
    ("KENYA", 0),
    ("MOROCCO", 0),
    ("MOZAMBIQUE", 0),
    ("PERU", 1),
    ("CHINA", 2),
    ("ROMANIA", 3),
    ("SAUDI ARABIA", 4),
    ("VIETNAM", 2),
    ("RUSSIA", 3),
    ("UNITED KINGDOM", 3),
    ("UNITED STATES", 1),
];

fn comment(rng: &mut Rng, null_rate: f64) -> Option<String> {
    if rng.chance(null_rate) {
        return None;
    }
    Some(format!(
        "{} {} {}",
        rng.pick(&WORDS),
        rng.pick(&WORDS),
        rng.pick(&WORDS)
    ))
}

/// Scale factor from `ATOMIC_SQL_SF` (default `0.002`: about 300 customers, 3000 orders).
pub fn scale_factor() -> f64 {
    std::env::var("ATOMIC_SQL_SF")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.002)
}

/// Register the TPC-H tables at `sf`, each spread over `partitions` MemTable partitions.
pub fn register_tpch(ctx: &SessionContext, sf: f64, partitions: usize) {
    let mut rng = Rng::new(42);
    let scaled = |base: f64| ((base * sf) as i64).max(5);
    let suppliers = scaled(10_000.0);
    let customers = scaled(150_000.0);
    let parts = scaled(200_000.0);
    let orders = scaled(1_500_000.0);

    register(
        ctx,
        "region",
        Arc::new(Schema::new(vec![
            field("r_regionkey", DataType::Int64, false),
            field("r_name", DataType::Utf8, false),
            field("r_comment", DataType::Utf8, true),
        ])),
        vec![
            ints((0..5).collect()),
            text(
                ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
                    .map(String::from)
                    .to_vec(),
            ),
            utf8((0..5).map(|_| comment(&mut rng, 0.2)).collect()),
        ],
        1,
    );
    register(
        ctx,
        "nation",
        Arc::new(Schema::new(vec![
            field("n_nationkey", DataType::Int64, false),
            field("n_name", DataType::Utf8, false),
            field("n_regionkey", DataType::Int64, false),
            field("n_comment", DataType::Utf8, true),
        ])),
        vec![
            ints((0..25).collect()),
            text(NATIONS.iter().map(|(n, _)| n.to_string()).collect()),
            ints(NATIONS.iter().map(|(_, r)| *r).collect()),
            utf8((0..25).map(|_| comment(&mut rng, 0.2)).collect()),
        ],
        1,
    );
    register(
        ctx,
        "supplier",
        Arc::new(Schema::new(vec![
            field("s_suppkey", DataType::Int64, false),
            field("s_name", DataType::Utf8, false),
            field("s_nationkey", DataType::Int64, false),
            field("s_acctbal", DataType::Float64, false),
            field("s_comment", DataType::Utf8, true),
        ])),
        vec![
            ints((1..=suppliers).collect()),
            text(
                (1..=suppliers)
                    .map(|k| format!("Supplier#{k:05}"))
                    .collect(),
            ),
            ints((0..suppliers).map(|_| rng.range(0, 25)).collect()),
            floats(
                (0..suppliers)
                    .map(|_| rng.range(-999, 9999) as f64 / 1.0)
                    .collect(),
            ),
            utf8((0..suppliers).map(|_| comment(&mut rng, 0.1)).collect()),
        ],
        partitions,
    );
    register(
        ctx,
        "customer",
        Arc::new(Schema::new(vec![
            field("c_custkey", DataType::Int64, false),
            field("c_name", DataType::Utf8, false),
            field("c_nationkey", DataType::Int64, false),
            field("c_mktsegment", DataType::Utf8, false),
            field("c_acctbal", DataType::Decimal128(15, 2), false),
            field("c_phone", DataType::Utf8, false),
            field("c_comment", DataType::Utf8, true),
        ])),
        vec![
            ints((1..=customers).collect()),
            text(
                (1..=customers)
                    .map(|k| format!("Customer#{k:06}"))
                    .collect(),
            ),
            ints((0..customers).map(|_| rng.range(0, 25)).collect()),
            text(
                (0..customers)
                    .map(|_| rng.pick(&SEGMENTS).to_string())
                    .collect(),
            ),
            Arc::new(
                Decimal128Array::from(
                    (0..customers)
                        .map(|_| rng.range(-99_999, 999_999) as i128)
                        .collect::<Vec<_>>(),
                )
                .with_precision_and_scale(15, 2)
                .expect("decimal"),
            ),
            text(
                (0..customers)
                    .map(|_| {
                        format!(
                            "{}-{:03}-{:04}",
                            rng.range(10, 35),
                            rng.range(100, 999),
                            rng.range(1000, 9999)
                        )
                    })
                    .collect(),
            ),
            utf8((0..customers).map(|_| comment(&mut rng, 0.15)).collect()),
        ],
        partitions,
    );
    register(
        ctx,
        "part",
        Arc::new(Schema::new(vec![
            field("p_partkey", DataType::Int64, false),
            field("p_name", DataType::Utf8, false),
            field("p_brand", DataType::Utf8, false),
            field("p_type", DataType::Utf8, false),
            field("p_size", DataType::Int32, false),
            field("p_container", DataType::Utf8, false),
            field("p_retailprice", DataType::Float64, false),
        ])),
        vec![
            ints((1..=parts).collect()),
            text(
                (0..parts)
                    .map(|_| format!("{} {} part", rng.pick(&WORDS), rng.pick(&WORDS)))
                    .collect(),
            ),
            text((0..parts).map(|_| rng.pick(&BRANDS).to_string()).collect()),
            text((0..parts).map(|_| rng.pick(&TYPES).to_string()).collect()),
            Arc::new(Int32Array::from(
                (0..parts)
                    .map(|_| rng.range(1, 51) as i32)
                    .collect::<Vec<_>>(),
            )),
            text(
                (0..parts)
                    .map(|_| rng.pick(&CONTAINERS).to_string())
                    .collect(),
            ),
            floats(
                (0..parts)
                    .map(|_| 900.0 + rng.range(0, 1100) as f64 / 10.0)
                    .collect(),
            ),
        ],
        partitions,
    );

    let mut ps_part = Vec::new();
    let mut ps_supp = Vec::new();
    for p in 1..=parts {
        for i in 0..4 {
            ps_part.push(p);
            ps_supp.push((p + i * (suppliers / 4 + 1)) % suppliers + 1);
        }
    }
    let ps_rows = ps_part.len();
    register(
        ctx,
        "partsupp",
        Arc::new(Schema::new(vec![
            field("ps_partkey", DataType::Int64, false),
            field("ps_suppkey", DataType::Int64, false),
            field("ps_availqty", DataType::Int32, false),
            field("ps_supplycost", DataType::Float64, false),
        ])),
        vec![
            ints(ps_part),
            ints(ps_supp),
            Arc::new(Int32Array::from(
                (0..ps_rows)
                    .map(|_| rng.range(1, 9999) as i32)
                    .collect::<Vec<_>>(),
            )),
            floats(
                (0..ps_rows)
                    .map(|_| rng.range(100, 100_000) as f64 / 100.0)
                    .collect(),
            ),
        ],
        partitions,
    );

    let order_dates: Vec<i32> = (0..orders)
        .map(|_| DATE_START + rng.range(0, DATE_SPAN) as i32)
        .collect();
    register(
        ctx,
        "orders",
        Arc::new(Schema::new(vec![
            field("o_orderkey", DataType::Int64, false),
            field("o_custkey", DataType::Int64, false),
            field("o_orderstatus", DataType::Utf8, false),
            field("o_totalprice", DataType::Float64, false),
            field("o_orderdate", DataType::Date32, false),
            field("o_orderpriority", DataType::Utf8, false),
            field("o_shippriority", DataType::Int32, false),
            field("o_comment", DataType::Utf8, true),
        ])),
        vec![
            ints((1..=orders).collect()),
            // Every third customer never orders, which the anti-join and outer-join queries need.
            ints(
                (0..orders)
                    .map(|_| (rng.range(0, customers) / 3) * 3 % customers + 1)
                    .collect(),
            ),
            text(
                (0..orders)
                    .map(|_| rng.pick(&["F", "O", "P"]).to_string())
                    .collect(),
            ),
            floats(
                (0..orders)
                    .map(|_| rng.range(1000, 500_000) as f64 / 10.0)
                    .collect(),
            ),
            dates(order_dates.clone()),
            text(
                (0..orders)
                    .map(|_| rng.pick(&PRIORITIES).to_string())
                    .collect(),
            ),
            Arc::new(Int32Array::from(vec![0; orders as usize])),
            utf8((0..orders).map(|_| comment(&mut rng, 0.2)).collect()),
        ],
        partitions,
    );

    let mut cols: [Vec<i64>; 3] = Default::default();
    let mut linenumber = Vec::new();
    let mut quantity = Vec::new();
    let mut price = Vec::new();
    let mut discount = Vec::new();
    let mut tax = Vec::new();
    let mut flag = Vec::new();
    let mut status = Vec::new();
    let mut ship = Vec::new();
    let mut commit = Vec::new();
    let mut receipt = Vec::new();
    let mut mode = Vec::new();
    let mut instruct = Vec::new();
    for (o, odate) in (1..=orders).zip(&order_dates) {
        for line in 1..=rng.range(1, 8) {
            cols[0].push(o);
            cols[1].push(rng.range(1, parts + 1));
            cols[2].push(rng.range(1, suppliers + 1));
            linenumber.push(line as i32);
            quantity.push(rng.range(1, 51) as f64);
            price.push(rng.range(90_000, 10_000_000) as f64 / 100.0);
            discount.push(rng.range(0, 11) as f64 / 100.0);
            tax.push(rng.range(0, 9) as f64 / 100.0);
            let s = odate + rng.range(1, 122) as i32;
            ship.push(s);
            commit.push(odate + rng.range(30, 91) as i32);
            receipt.push(s + rng.range(1, 31) as i32);
            flag.push(rng.pick(&["A", "N", "R"]).to_string());
            status.push(rng.pick(&["F", "O"]).to_string());
            mode.push(rng.pick(&SHIPMODES).to_string());
            instruct.push(rng.pick(&INSTRUCT).to_string());
        }
    }
    let [l_order, l_part, l_supp] = cols;
    register(
        ctx,
        "lineitem",
        Arc::new(Schema::new(vec![
            field("l_orderkey", DataType::Int64, false),
            field("l_partkey", DataType::Int64, false),
            field("l_suppkey", DataType::Int64, false),
            field("l_linenumber", DataType::Int32, false),
            field("l_quantity", DataType::Float64, false),
            field("l_extendedprice", DataType::Float64, false),
            field("l_discount", DataType::Float64, false),
            field("l_tax", DataType::Float64, false),
            field("l_returnflag", DataType::Utf8, false),
            field("l_linestatus", DataType::Utf8, false),
            field("l_shipdate", DataType::Date32, false),
            field("l_commitdate", DataType::Date32, false),
            field("l_receiptdate", DataType::Date32, false),
            field("l_shipmode", DataType::Utf8, false),
            field("l_shipinstruct", DataType::Utf8, false),
        ])),
        vec![
            ints(l_order),
            ints(l_part),
            ints(l_supp),
            Arc::new(Int32Array::from(linenumber)),
            floats(quantity),
            floats(price),
            floats(discount),
            floats(tax),
            text(flag),
            text(status),
            dates(ship),
            dates(commit),
            dates(receipt),
            text(mode),
            text(instruct),
        ],
        partitions,
    );
}

type EdgeRow = (i64, Option<i64>, Option<f64>, Option<&'static str>);

/// Register the awkward tables: empty, single-row, all-NULL, duplicate keys, skewed keys, and a
/// three-row table spread over sixteen partitions. All share the shape `(id, k, v, s)`.
pub fn register_edge_tables(ctx: &SessionContext) {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        field("id", DataType::Int64, false),
        field("k", DataType::Int64, true),
        field("v", DataType::Float64, true),
        field("s", DataType::Utf8, true),
    ]));
    let build = |rows: Vec<EdgeRow>| -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.0).collect()),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            utf8(rows.iter().map(|r| r.3.map(String::from)).collect()),
        ]
    };

    register(ctx, "t_empty", Arc::clone(&schema), build(vec![]), 4);
    register(
        ctx,
        "t_single",
        Arc::clone(&schema),
        build(vec![(1, Some(7), Some(2.5), Some("one"))]),
        4,
    );
    register(
        ctx,
        "t_allnull",
        Arc::clone(&schema),
        build((1..=9).map(|i| (i, None, None, None)).collect()),
        3,
    );
    register(
        ctx,
        "t_dups",
        Arc::clone(&schema),
        build(
            (1..=60)
                .map(|i| {
                    (
                        i,
                        Some(i % 4),
                        Some((i % 7) as f64 * 1.5),
                        Some(["a", "b", "c"][(i % 3) as usize]),
                    )
                })
                .collect(),
        ),
        4,
    );
    let mut rng = Rng::new(7);
    register(
        ctx,
        "t_skew",
        Arc::clone(&schema),
        build(
            (1..=200)
                .map(|i| {
                    let k = if rng.chance(0.9) { 0 } else { rng.range(1, 20) };
                    let v = rng.chance(0.9).then(|| rng.range(0, 1000) as f64 / 8.0);
                    (i, Some(k), v, Some(["x", "y"][(i % 2) as usize]))
                })
                .collect(),
        ),
        4,
    );
    register(
        ctx,
        "t_tiny",
        Arc::clone(&schema),
        build(vec![
            (1, Some(1), Some(1.0), Some("p")),
            (2, Some(2), None, Some("q")),
            (3, None, Some(3.0), None),
        ]),
        16,
    );
    register(
        ctx,
        "t_flags",
        Arc::new(Schema::new(vec![
            field("id", DataType::Int64, false),
            field("b", DataType::Boolean, true),
        ])),
        vec![
            ints(vec![1, 2, 3, 4]),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
        ],
        2,
    );
}
