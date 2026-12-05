//! Cost of the stable stage hash against the DataFusion hashing it replaced, on 1M rows.
//!
//! Run with `cargo test --release -p atomic-sql --test stable_hash_bench -- --ignored --nocapture`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_sql::stages::stable_hash_arrays;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::hash_utils::{RandomState, create_hashes};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::repartition::BatchPartitioner;

const ROWS: usize = 1_000_000;
const BUCKETS: usize = 16;
const BATCH: usize = 8192;

fn best_of<T>(mut run: impl FnMut() -> T) -> Duration {
    (0..7)
        .map(|_| {
            let start = Instant::now();
            std::hint::black_box(run());
            start.elapsed()
        })
        .min()
        .expect("runs")
}

fn report(label: &str, old: Duration, new: Duration) {
    let per_row = |d: Duration| d.as_secs_f64() * 1e9 / ROWS as f64;
    println!(
        "{label:<28} old {:>7.2} ns/row   stable {:>7.2} ns/row   ratio {:.2}",
        per_row(old),
        per_row(new),
        new.as_secs_f64() / old.as_secs_f64()
    );
}

fn columns() -> (ArrayRef, ArrayRef) {
    let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..ROWS as i64).map(|i| i.wrapping_mul(2_654_435_761)),
    ));
    let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..ROWS).map(|i| format!("customer-{:08}", i % 250_000)),
    ));
    (ints, strings)
}

fn batches(columns: &[ArrayRef]) -> Vec<RecordBatch> {
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), false))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    (0..ROWS)
        .step_by(BATCH)
        .map(|at| {
            let len = BATCH.min(ROWS - at);
            let sliced = columns.iter().map(|c| c.slice(at, len)).collect();
            RecordBatch::try_new(Arc::clone(&schema), sliced).expect("batch")
        })
        .collect()
}

fn old_hash(columns: &[ArrayRef]) -> usize {
    let state = RandomState::with_seed(0);
    let mut sink = 0usize;
    for at in (0..ROWS).step_by(BATCH) {
        let len = BATCH.min(ROWS - at);
        let sliced: Vec<ArrayRef> = columns.iter().map(|c| c.slice(at, len)).collect();
        let mut hashes = vec![0u64; len];
        create_hashes(&sliced, &state, &mut hashes).expect("hash");
        sink += hashes
            .iter()
            .map(|h| (*h as usize) % BUCKETS)
            .sum::<usize>();
    }
    sink
}

fn new_hash(columns: &[ArrayRef]) -> usize {
    let mut sink = 0usize;
    for at in (0..ROWS).step_by(BATCH) {
        let len = BATCH.min(ROWS - at);
        let sliced: Vec<ArrayRef> = columns.iter().map(|c| c.slice(at, len)).collect();
        let hashes = stable_hash_arrays(&sliced, len).expect("hash");
        sink += hashes
            .iter()
            .map(|h| ((u128::from(*h) * BUCKETS as u128) >> 64) as usize)
            .sum::<usize>();
    }
    sink
}

fn old_route(batches: &[RecordBatch], key_columns: usize) -> usize {
    let exprs: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>> = (0..key_columns)
        .map(|i| Arc::new(Column::new(&format!("c{i}"), i)) as _)
        .collect();
    let mut partitioner =
        BatchPartitioner::new_hash_partitioner(exprs, BUCKETS, Time::new()).expect("partitioner");
    let mut rows = 0;
    for batch in batches {
        partitioner
            .partition(batch.clone(), |_, part| {
                rows += part.num_rows();
                Ok(())
            })
            .expect("partition");
    }
    rows
}

#[test]
#[ignore = "timing run; use --release"]
fn bench_hashing() {
    let (ints, strings) = columns();
    for (label, cols) in [
        ("hash int64", vec![Arc::clone(&ints)]),
        ("hash utf8", vec![Arc::clone(&strings)]),
        ("hash int64 + utf8", vec![ints, strings]),
    ] {
        report(
            label,
            best_of(|| old_hash(&cols)),
            best_of(|| new_hash(&cols)),
        );
    }
}

/// The writer's routing step: hash the key columns, then gather each bucket's rows.
fn new_route(batches: &[RecordBatch], key_columns: usize) -> usize {
    let mut rows = 0;
    for batch in batches {
        let keys: Vec<ArrayRef> = (0..key_columns)
            .map(|i| Arc::clone(batch.column(i)))
            .collect();
        let hashes = stable_hash_arrays(&keys, batch.num_rows()).expect("hash");
        let mut indices: Vec<Vec<u32>> = vec![Vec::new(); BUCKETS];
        for (row, hash) in hashes.into_iter().enumerate() {
            indices[((u128::from(hash) * BUCKETS as u128) >> 64) as usize].push(row as u32);
        }
        for rows_of_bucket in indices.into_iter().filter(|r| !r.is_empty()) {
            let part = take_record_batch(batch, &UInt32Array::from(rows_of_bucket)).expect("take");
            rows += part.num_rows();
        }
    }
    rows
}

#[test]
#[ignore = "timing run; use --release"]
fn bench_routing() {
    let (ints, strings) = columns();
    for (label, cols) in [
        ("route int64", vec![Arc::clone(&ints)]),
        ("route int64 + utf8", vec![ints, strings]),
    ] {
        let data = batches(&cols);
        let old = best_of(|| old_route(&data, cols.len()));
        let new = best_of(|| new_route(&data, cols.len()));
        report(label, old, new);
    }
}

/// Prints DataFusion's per-row hashes of fixed values under a fixed seed. Run on two targets and
/// compare: the output differs when DataFusion's hash depends on the CPU features of the build.
#[test]
#[ignore = "diagnostic output"]
fn dump_datafusion_hashes() {
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 42, -7]));
    let strings: ArrayRef = Arc::new(StringArray::from(vec![
        "a",
        "hello",
        "world",
        "customer-00000042",
        "",
    ]));
    for (label, column) in [("int64", ints), ("utf8", strings)] {
        let mut hashes = vec![0u64; column.len()];
        create_hashes(&[column], &RandomState::with_seed(0), &mut hashes).expect("hash");
        println!("DATAFUSION_HASHES {label} {hashes:x?}");
    }
}
