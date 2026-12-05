//! 4c — Complete output mode and crash-recovery without double-emission.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_streaming::context::StreamingContext;
use atomic_structured::sink::{FileSink, MemorySink};
use atomic_structured::source::QueueSource;
use atomic_structured::{Agg, OutputMode, StreamingDataFrame, Trigger};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("user", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn batch(ts: &[i64], users: &[&str], amount: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ts.to_vec())),
            Arc::new(StringArray::from(users.to_vec())),
            Arc::new(Int64Array::from(amount.to_vec())),
        ],
    )
    .unwrap()
}

fn streaming_ctx() -> Arc<StreamingContext> {
    StreamingContext::new(Context::local().unwrap(), Duration::from_millis(50))
}

fn aggs() -> Vec<Agg> {
    vec![Agg::count("cnt"), Agg::sum("amount", "total")]
}

#[test]
fn complete_emits_all() {
    // Complete mode re-emits the entire result table each batch; the final
    // emission must contain every (window, user) cell with its cumulative value.
    let source = Arc::new(QueueSource::from_batches(
        schema(),
        vec![
            vec![batch(&[100], &["a"], &[10])],
            vec![batch(&[200, 1500], &["a", "b"], &[20, 5])],
        ],
    ));
    let sink = Arc::new(MemorySink::new());
    let ssc = streaming_ctx();

    let q = StreamingDataFrame::read_stream(source)
        .window("ts", Duration::from_millis(1000))
        .group_by(&["user"])
        .aggregate(aggs())
        .write_stream()
        .output_mode(OutputMode::Complete)
        .trigger(Trigger::ProcessingTime(Duration::from_millis(50)))
        .format(sink.clone())
        .start(&ssc)
        .unwrap();
    std::thread::sleep(Duration::from_millis(350));
    q.stop();

    // Last emitted batch is the full table: window-0/a cnt=2, window-1000/b cnt=1.
    let last = sink.batches().into_iter().next_back().expect("no emission");
    let ws = last
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let user = last
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let cnt = last
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let mut cells: Vec<(i64, String, i64)> = (0..last.num_rows())
        .map(|i| (ws.value(i), user.value(i).to_string(), cnt.value(i)))
        .collect();
    cells.sort();
    assert_eq!(
        cells,
        vec![(0, "a".to_string(), 2), (1000, "b".to_string(), 1)]
    );
}

#[test]
fn no_double_emit() {
    // The checkpoint records the source position with the state. A restart over the same
    // one-batch stream must not re-read the batch: the restored state is re-emitted
    // unchanged (cnt=2), never merged a second time (cnt=4).
    let state_dir = tempfile::tempdir().unwrap();

    let run = |sink: Arc<MemorySink>| {
        let source = Arc::new(QueueSource::from_batches(
            schema(),
            vec![vec![batch(&[100, 200], &["a", "a"], &[1, 1])]],
        ));
        let ssc = streaming_ctx();
        StreamingDataFrame::read_stream(source)
            .window("ts", Duration::from_millis(1000))
            .group_by(&["user"])
            .aggregate(aggs())
            .write_stream()
            .output_mode(OutputMode::Complete)
            .trigger(Trigger::Once)
            .checkpoint(state_dir.path())
            .format(sink)
            .start(&ssc)
            .unwrap();
    };

    run(Arc::new(MemorySink::new())); // first run
    let restarted = Arc::new(MemorySink::new());
    run(restarted.clone()); // restart: restores state and source position

    let last = restarted
        .batches()
        .into_iter()
        .next_back()
        .expect("no emission");
    let cnt = last
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(cnt.value(0), 2, "batch was applied twice after restart");
}

#[test]
fn rerun_keeps_parts() {
    // Without a checkpoint each run is a new query id, so a rerun writes its own part
    // files instead of overwriting the previous run's batch 0.
    let out_dir = tempfile::tempdir().unwrap();
    let run = || {
        let source = Arc::new(QueueSource::from_batches(
            schema(),
            vec![vec![batch(&[100, 200], &["a", "a"], &[1, 1])]],
        ));
        let ssc = streaming_ctx();
        StreamingDataFrame::read_stream(source)
            .window("ts", Duration::from_millis(1000))
            .group_by(&["user"])
            .aggregate(aggs())
            .write_stream()
            .output_mode(OutputMode::Complete)
            .trigger(Trigger::Once)
            .format(Arc::new(FileSink::new(out_dir.path())))
            .start(&ssc)
            .unwrap();
    };
    run();
    run();
    let parts = std::fs::read_dir(out_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("part-"))
        .count();
    assert_eq!(parts, 2, "second run overwrote the first run's output");
}
