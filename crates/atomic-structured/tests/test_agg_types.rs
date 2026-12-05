//! Column-type handling in windowed aggregation: exact integer sums, NULL min/max,
//! timestamp event times and unsupported grouping types.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_streaming::context::StreamingContext;
use atomic_structured::sink::MemorySink;
use atomic_structured::source::QueueSource;
use atomic_structured::{Agg, OutputMode, StreamingDataFrame, StructuredError, Trigger};

use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;

fn ssc() -> Arc<StreamingContext> {
    StreamingContext::new(Context::local().unwrap(), Duration::from_millis(50))
}

fn run(
    schema: SchemaRef,
    batches: Vec<Vec<RecordBatch>>,
    group: &[&str],
    aggs: Vec<Agg>,
) -> Result<Arc<MemorySink>, StructuredError> {
    let sink = Arc::new(MemorySink::new());
    StreamingDataFrame::read_stream(Arc::new(QueueSource::from_batches(schema, batches)))
        .window("ts", Duration::from_millis(1000))
        .group_by(group)
        .aggregate(aggs)
        .write_stream()
        .output_mode(OutputMode::Update)
        .trigger(Trigger::AvailableNow)
        .format(sink.clone())
        .start(&ssc())
        .map(|_| sink)
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("user", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, true),
    ]))
}

fn int_batch(amount: Vec<Option<i64>>) -> RecordBatch {
    let n = amount.len();
    RecordBatch::try_new(
        int_schema(),
        vec![
            Arc::new(Int64Array::from(vec![100; n])),
            Arc::new(StringArray::from(vec!["a"; n])),
            Arc::new(Int64Array::from(amount)),
        ],
    )
    .unwrap()
}

fn last_f64(sink: &MemorySink, col: usize) -> Option<f64> {
    let b = sink.batches().into_iter().next_back().expect("no emission");
    let arr = b
        .column(col)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    arr.is_valid(0).then(|| arr.value(0))
}

#[test]
fn test_sum_exact_above_2_53() {
    // 2^53 + 1 is the first integer an f64 cannot hold; adding 1 twice more to an f64
    // accumulator would stay at 2^53.
    let big = (1i64 << 53) + 1;
    let sink = run(
        int_schema(),
        vec![
            vec![int_batch(vec![Some(big)])],
            vec![int_batch(vec![Some(1)])],
            vec![int_batch(vec![Some(1)])],
        ],
        &["user"],
        vec![Agg::sum("amount", "total")],
    )
    .unwrap();
    assert_eq!(last_f64(&sink, 2), Some((big + 2) as f64));
}

#[test]
fn test_minmax_all_null() {
    let sink = run(
        int_schema(),
        vec![vec![int_batch(vec![None, None])]],
        &["user"],
        vec![Agg::min("amount", "lo"), Agg::max("amount", "hi")],
    )
    .unwrap();
    assert_eq!(last_f64(&sink, 2), None, "MIN over only NULLs must be NULL");
    assert_eq!(last_f64(&sink, 3), None, "MAX over only NULLs must be NULL");
}

#[test]
fn test_minmax_skips_null() {
    let sink = run(
        int_schema(),
        vec![vec![int_batch(vec![None, Some(7), Some(3)])]],
        &["user"],
        vec![Agg::min("amount", "lo"), Agg::max("amount", "hi")],
    )
    .unwrap();
    assert_eq!(last_f64(&sink, 2), Some(3.0));
    assert_eq!(last_f64(&sink, 3), Some(7.0));
}

#[test]
fn test_timestamp_event_time() {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("user", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![100, 200, 1500])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "a", "a"])),
        ],
    )
    .unwrap();
    let sink = run(
        schema,
        vec![vec![batch]],
        &["user"],
        vec![Agg::count("cnt")],
    )
    .unwrap();

    let b = sink.batches().into_iter().next_back().expect("no emission");
    let ws = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let cnt = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let mut cells: Vec<(i64, i64)> = (0..b.num_rows())
        .map(|i| (ws.value(i), cnt.value(i)))
        .collect();
    cells.sort();
    assert_eq!(cells, vec![(0, 2), (1000, 1)]);
}

#[test]
fn test_unsupported_group_type() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![100])),
            Arc::new(Float64Array::from(vec![1.5])),
        ],
    )
    .unwrap();
    let err = run(
        schema,
        vec![vec![batch]],
        &["score"],
        vec![Agg::count("cnt")],
    )
    .err()
    .expect("grouping on a float column must be rejected");
    assert!(matches!(err, StructuredError::Unsupported(_)), "got {err}");
}
