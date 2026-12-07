//! `Trigger::Once` and `Trigger::AvailableNow` run the batch on the caller's thread, so a
//! query started from inside an async runtime must not panic with "cannot start a runtime
//! from within a runtime".
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_streaming::context::StreamingContext;
use atomic_structured::sink::MemorySink;
use atomic_structured::source::QueueSource;
use atomic_structured::{Agg, OutputMode, StreamingDataFrame, Trigger};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("user", DataType::Utf8, false),
    ]))
}

fn source() -> Arc<QueueSource> {
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![100, 200])),
            Arc::new(StringArray::from(vec!["a", "a"])),
        ],
    )
    .unwrap();
    Arc::new(QueueSource::from_batches(schema(), vec![vec![batch]]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stateless_in_runtime() {
    let sink = Arc::new(MemorySink::new());
    let ssc = StreamingContext::new(Context::local().unwrap(), Duration::from_millis(50));
    StreamingDataFrame::read_stream(source())
        .sql("SELECT user FROM input")
        .trigger(Trigger::Once)
        .format(sink.clone())
        .start(&ssc)
        .unwrap();
    assert_eq!(sink.row_count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_windowed_in_runtime() {
    let sink = Arc::new(MemorySink::new());
    let ssc = StreamingContext::new(Context::local().unwrap(), Duration::from_millis(50));
    StreamingDataFrame::read_stream(source())
        .window("ts", Duration::from_millis(1000))
        .group_by(&["user"])
        .aggregate(vec![Agg::count("cnt")])
        .write_stream()
        .output_mode(OutputMode::Update)
        .trigger(Trigger::Once)
        .format(sink.clone())
        .start(&ssc)
        .unwrap();
    assert_eq!(sink.row_count(), 1);
}
