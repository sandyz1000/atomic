//! Crash-injection harness for the batch commit protocol.
//!
//! A scripted, replayable source feeds a windowed query. For every named crash point the
//! query is crashed mid-stream, restarted from the same checkpoint directory against the
//! same sink, and its committed output is compared with an uninterrupted run: no batch
//! lost, none duplicated, and no state applied twice (the output is cumulative, so a
//! double-applied batch changes every later row).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_streaming::context::StreamingContext;
use atomic_structured::sink::{FileSink, MemorySink, Sink};
use atomic_structured::source::QueueSource;
use atomic_structured::{
    Agg, CrashInjector, CrashPoint, OutputMode, StreamingDataFrame, StructuredError,
    StructuredResult, Trigger,
};

use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

const POINTS: [CrashPoint; 4] = [
    CrashPoint::BeforeSink,
    CrashPoint::AfterSink,
    CrashPoint::TruncatedCheckpoint,
    CrashPoint::AfterCommit,
];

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

/// The scripted input: four micro-batches over two windows and two users.
fn script() -> Vec<Vec<RecordBatch>> {
    vec![
        vec![batch(&[100, 200], &["a", "b"], &[1, 10])],
        vec![batch(&[300, 1100], &["a", "a"], &[2, 20])],
        vec![batch(&[400, 1200], &["b", "b"], &[3, 30])],
        vec![batch(&[500, 1300], &["a", "b"], &[4, 40])],
    ]
}

fn streaming_ctx() -> Arc<StreamingContext> {
    StreamingContext::new(Context::local().unwrap(), Duration::from_millis(50))
}

/// Run the windowed query over a fresh copy of the script, optionally crashing it.
fn run(
    checkpoint: &Path,
    sink: Arc<dyn Sink>,
    shards: Option<u32>,
    crash: Option<Arc<CrashInjector>>,
) -> StructuredResult<()> {
    let source = Arc::new(QueueSource::from_batches(schema(), script()));
    let ssc = streaming_ctx();
    let builder = StreamingDataFrame::read_stream(source)
        .window("ts", Duration::from_millis(1000))
        .group_by(&["user"])
        .aggregate(vec![Agg::count("cnt"), Agg::sum("amount", "total")]);
    let builder = match shards {
        Some(n) => builder.distributed(n),
        None => builder,
    };
    let mut writer = builder
        .write_stream()
        .output_mode(OutputMode::Update)
        .trigger(Trigger::AvailableNow)
        .checkpoint(checkpoint)
        .format(sink);
    if let Some(c) = crash {
        writer = writer.inject_crash(c);
    }
    writer.start(&ssc).map(|_| ())
}

/// `(window_start, user, cnt, total)` rows in emission order.
fn rows(sink: &MemorySink) -> Vec<(i64, String, i64, f64)> {
    let mut out = Vec::new();
    for b in sink.batches() {
        let ws = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let user = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let cnt = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        let total = b.column(3).as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..b.num_rows() {
            let row = (
                ws.value(i),
                user.value(i).to_string(),
                cnt.value(i),
                total.value(i),
            );
            out.push(row);
        }
    }
    out
}

/// Sort the rows inside each emission, since cell order within a batch is unspecified.
fn canonical(sink: &MemorySink) -> Vec<Vec<(i64, String, i64, f64)>> {
    sink.batches()
        .iter()
        .map(|b| {
            let one = MemorySink::new();
            one.add_batch(0, std::slice::from_ref(b)).unwrap();
            let mut r = rows(&one);
            r.sort_by(|x, y| x.partial_cmp(y).unwrap());
            r
        })
        .collect()
}

fn uninterrupted(shards: Option<u32>) -> Vec<Vec<(i64, String, i64, f64)>> {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(MemorySink::new());
    run(dir.path(), sink.clone(), shards, None).unwrap();
    canonical(&sink)
}

fn crash_matrix(shards: Option<u32>) {
    let expected = uninterrupted(shards);
    assert_eq!(expected.len(), 4, "script should emit once per batch");

    for point in POINTS {
        for batch_idx in [0usize, 2] {
            let dir = tempfile::tempdir().unwrap();
            let sink = Arc::new(MemorySink::new());

            let crash = Arc::new(CrashInjector::at_nth(point, batch_idx));
            let err = run(dir.path(), sink.clone(), shards, Some(crash)).unwrap_err();
            assert!(
                matches!(err, StructuredError::InjectedCrash(p) if p == point),
                "{point:?}@{batch_idx}: expected the injected crash, got {err}"
            );

            // Restart: new source, same checkpoint dir, same sink.
            run(dir.path(), sink.clone(), shards, None).unwrap();
            assert_eq!(
                canonical(&sink),
                expected,
                "{point:?}@{batch_idx}: committed output differs from an uninterrupted run"
            );
        }
    }
}

#[test]
fn test_memory_matrix() {
    crash_matrix(None);
}

#[test]
fn test_sharded_matrix() {
    crash_matrix(Some(2));
}

/// Part files keyed by batch id, as sorted `(window, user, cnt, total)` rows. Rows are
/// sorted because cell order within a part is unspecified.
fn parts(dir: &Path) -> BTreeMap<String, Vec<(i64, String, i64, f64)>> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(id) = name
            .strip_suffix(".parquet")
            .and_then(|n| n.rsplit('-').next())
        else {
            panic!("unexpected file {name} left in the output dir");
        };
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(entry.path()).unwrap())
                .unwrap()
                .build()
                .unwrap();
        let sink = MemorySink::new();
        for (i, b) in reader.enumerate() {
            sink.add_batch(i as u64, &[b.unwrap()]).unwrap();
        }
        let mut r = rows(&sink);
        r.sort_by(|x, y| x.partial_cmp(y).unwrap());
        out.insert(id.to_string(), r);
    }
    out
}

#[test]
fn test_file_matrix() {
    let base_ckpt = tempfile::tempdir().unwrap();
    let base_out = tempfile::tempdir().unwrap();
    run(
        base_ckpt.path(),
        Arc::new(FileSink::new(base_out.path())),
        None,
        None,
    )
    .unwrap();
    let expected = parts(base_out.path());
    assert_eq!(expected.len(), 4);

    for point in POINTS {
        let ckpt = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let crash = Arc::new(CrashInjector::at_nth(point, 2));
        run(
            ckpt.path(),
            Arc::new(FileSink::new(out.path())),
            None,
            Some(crash),
        )
        .unwrap_err();
        run(ckpt.path(), Arc::new(FileSink::new(out.path())), None, None).unwrap();
        assert_eq!(
            parts(out.path()),
            expected,
            "{point:?}: part files differ from an uninterrupted run"
        );
    }
}

#[test]
fn test_corrupt_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    run(dir.path(), Arc::new(MemorySink::new()), None, None).unwrap();

    let path = dir.path().join("commit.bin");
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() / 2]).unwrap();

    let err = run(dir.path(), Arc::new(MemorySink::new()), None, None).unwrap_err();
    assert!(matches!(err, StructuredError::Checkpoint(_)), "got {err}");
}

#[test]
fn test_unsupported_engines() {
    // Engines without a durable state format must refuse a checkpoint dir at start-up
    // instead of silently dropping their state on restart.
    let dir = tempfile::tempdir().unwrap();
    let ssc = streaming_ctx();
    let source = || Arc::new(QueueSource::from_batches(schema(), script()));

    let session = StreamingDataFrame::read_stream(source())
        .session_window("ts", Duration::from_millis(500))
        .group_by(&["user"])
        .aggregate(vec![Agg::count("cnt")])
        .write_stream()
        .output_mode(OutputMode::Update)
        .trigger(Trigger::Once)
        .checkpoint(dir.path())
        .format(Arc::new(MemorySink::new()))
        .start(&ssc);
    assert!(matches!(
        session,
        Err(StructuredError::CheckpointUnsupported(_))
    ));

    let dedup = StreamingDataFrame::read_stream(source())
        .with_watermark("ts", Duration::from_millis(100))
        .drop_duplicates_within_watermark(&["user"])
        .trigger(Trigger::Once)
        .checkpoint(dir.path())
        .format(Arc::new(MemorySink::new()))
        .start(&ssc);
    assert!(matches!(
        dedup,
        Err(StructuredError::CheckpointUnsupported(_))
    ));
}

#[test]
fn test_stateless_offsets() {
    // A stateless query checkpoints only source offsets: after a crash the replay emits
    // each row exactly once.
    let run_once = |dir: &Path, sink: Arc<MemorySink>, crash: Option<Arc<CrashInjector>>| {
        let source = Arc::new(QueueSource::from_batches(schema(), script()));
        let ssc = streaming_ctx();
        let mut w = StreamingDataFrame::read_stream(source)
            .sql("SELECT user, amount FROM input")
            .trigger(Trigger::AvailableNow)
            .checkpoint(dir)
            .format(sink);
        if let Some(c) = crash {
            w = w.inject_crash(c);
        }
        w.start(&ssc).map(|_| ())
    };

    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(MemorySink::new());
    run_once(
        dir.path(),
        sink.clone(),
        Some(Arc::new(CrashInjector::at_nth(CrashPoint::AfterSink, 1))),
    )
    .unwrap_err();
    run_once(dir.path(), sink.clone(), None).unwrap();
    assert_eq!(sink.row_count(), 8);
}
