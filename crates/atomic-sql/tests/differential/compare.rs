//! Result comparison for the differential tests.

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

/// Relative tolerance for floating-point cells.
pub const FLOAT_TOLERANCE: f64 = 1e-9;

#[derive(Debug, Clone)]
pub enum Cell {
    Null,
    Float(f64),
    Text(String),
}

pub type Row = Vec<Cell>;

/// How the two result sets are matched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    /// The query has a total `ORDER BY`: rows must match position by position.
    Total,
    /// Row order is unspecified: rows are compared as sorted multisets.
    Unordered,
}

pub fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    let mut out = Vec::new();
    for batch in batches {
        let formatters: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()))
            .collect::<Result<_, _>>()
            .expect("array formatter");
        for r in 0..batch.num_rows() {
            let row = batch
                .columns()
                .iter()
                .zip(&formatters)
                .map(|(col, fmt)| cell(col, fmt, r))
                .collect();
            out.push(row);
        }
    }
    out
}

fn cell(col: &ArrayRef, fmt: &ArrayFormatter, row: usize) -> Cell {
    if col.is_null(row) {
        return Cell::Null;
    }
    match col.data_type() {
        DataType::Float64 => Cell::Float(col.as_primitive::<Float64Type>().value(row)),
        DataType::Float32 => Cell::Float(f64::from(col.as_primitive::<Float32Type>().value(row))),
        _ => Cell::Text(fmt.value(row).to_string()),
    }
}

/// A sort key that is stable under last-digit float noise.
fn key(row: &Row) -> Vec<String> {
    row.iter()
        .map(|c| match c {
            Cell::Null => "\u{0}".to_string(),
            Cell::Float(f) if f.is_nan() => "nan".to_string(),
            Cell::Float(f) => format!("{f:.6e}"),
            Cell::Text(s) => s.clone(),
        })
        .collect()
}

fn cells_match(a: &Cell, b: &Cell) -> bool {
    match (a, b) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Text(x), Cell::Text(y)) => x == y,
        (Cell::Float(x), Cell::Float(y)) => {
            (x.is_nan() && y.is_nan())
                || x == y
                || (x - y).abs() <= FLOAT_TOLERANCE * x.abs().max(y.abs()).max(1.0)
        }
        _ => false,
    }
}

/// `Ok` when the two result sets agree under `order`, otherwise a description of the first
/// difference.
pub fn compare(
    expected: &[RecordBatch],
    actual: &[RecordBatch],
    order: Order,
) -> Result<(), String> {
    let mut expected = rows(expected);
    let mut actual = rows(actual);
    if order == Order::Unordered {
        expected.sort_by_key(key);
        actual.sort_by_key(key);
    }
    if expected.len() != actual.len() {
        return Err(format!(
            "row count differs: oracle {} vs staged {}",
            expected.len(),
            actual.len()
        ));
    }
    for (i, (e, a)) in expected.iter().zip(&actual).enumerate() {
        let same = e.len() == a.len() && e.iter().zip(a).all(|(x, y)| cells_match(x, y));
        if !same {
            return Err(format!(
                "row {i} differs:\n  oracle: {e:?}\n  staged: {a:?}"
            ));
        }
    }
    Ok(())
}
