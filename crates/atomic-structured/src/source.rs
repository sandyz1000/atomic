//! Streaming sources — produce the new rows for each micro-batch.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use datafusion::arrow::array::{Int64Array, TimestampMillisecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use parking_lot::Mutex;

use crate::errors::{StructuredError, StructuredResult};

/// A source of micro-batch input. Each tick the engine calls [`next_batch`] to
/// get the rows that arrived since the previous tick.
///
/// [`next_batch`]: StreamSource::next_batch
pub trait StreamSource: Send + Sync {
    /// Arrow schema of the rows this source produces (the `input` table schema).
    fn schema(&self) -> SchemaRef;

    /// Rows for the batch at `time_ms` — may be empty when no data arrived.
    fn next_batch(&self, time_ms: u64) -> Vec<RecordBatch>;

    /// Start any background work (e.g. a socket/Kafka consumer). Default no-op.
    fn start(&self) {}

    /// Stop background work and release resources. Default no-op.
    fn stop(&self) {}

    /// Called after the sink has successfully written the batch for `epoch`.
    /// Sources that track an external read position (e.g. `KafkaDirectSource`
    /// offsets) advance their committed position here — this gives at-least-once
    /// delivery (re-read on failure before this call, never silently skipped).
    /// Default no-op.
    fn post_batch_commit(&self, _epoch: u64) {}

    /// Opaque read position after every batch produced so far, written into the query
    /// checkpoint so a restart resumes exactly after the last committed batch. `None` (the
    /// default) means the source tracks its own position (e.g. Kafka consumer-group
    /// offsets) or cannot replay; such a source is re-read from wherever it starts.
    fn checkpoint_offsets(&self) -> Option<Vec<u8>> {
        None
    }

    /// Reposition the source at a value previously returned by
    /// [`checkpoint_offsets`](StreamSource::checkpoint_offsets). Also used to rewind
    /// after a failed batch so the same rows are produced again.
    fn restore_offsets(&self, _offsets: &[u8]) -> StructuredResult<()> {
        Ok(())
    }

    crate::cfg_kafka! {
        /// Consumed offsets for the last batch, suitable for committing inside a Kafka
        /// producer transaction (exactly-once). Returns `None` for all non-Kafka sources
        /// and for Kafka sources before any batch has been consumed.
        ///
        /// When the engine detects both a transactional [`Sink`] and a source that returns
        /// `Some` here, it routes the batch through `add_batch_with_offsets` instead of
        /// `add_batch + post_batch_commit`, ensuring source offsets and output records are
        /// committed atomically.
        fn pending_offsets(&self) -> Option<crate::kafka::OffsetCommit> {
            None
        }
    } // cfg_kafka!
}

/// Wraps a source and records how many input rows its latest batch held. The `AvailableNow`
/// drain uses it to tell an exhausted source from a batch that merely produced no output,
/// such as an Append query whose watermark has not finalized a window yet.
pub(crate) struct DrainProbe {
    inner: Arc<dyn StreamSource>,
    last_rows: AtomicUsize,
}

impl DrainProbe {
    pub(crate) fn new(inner: Arc<dyn StreamSource>) -> Self {
        DrainProbe {
            inner,
            last_rows: AtomicUsize::new(usize::MAX),
        }
    }

    /// Rows in the most recent `next_batch`; `usize::MAX` before the first call.
    pub(crate) fn last_rows(&self) -> usize {
        self.last_rows.load(Ordering::Relaxed)
    }
}

impl StreamSource for DrainProbe {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn next_batch(&self, time_ms: u64) -> Vec<RecordBatch> {
        let batches = self.inner.next_batch(time_ms);
        let rows = batches.iter().map(|b| b.num_rows()).sum();
        self.last_rows.store(rows, Ordering::Relaxed);
        batches
    }

    fn start(&self) {
        self.inner.start();
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn post_batch_commit(&self, epoch: u64) {
        self.inner.post_batch_commit(epoch);
    }

    fn checkpoint_offsets(&self) -> Option<Vec<u8>> {
        self.inner.checkpoint_offsets()
    }

    fn restore_offsets(&self, offsets: &[u8]) -> StructuredResult<()> {
        self.inner.restore_offsets(offsets)
    }

    crate::cfg_kafka! {
        fn pending_offsets(&self) -> Option<crate::kafka::OffsetCommit> {
            self.inner.pending_offsets()
        }
    } // cfg_kafka!
}

/// A deterministic in-memory queue of pre-built batches. The primary test source:
/// each `next_batch` yields one entry, so one queue entry == one micro-batch. Entries
/// are retained so the read position can be checkpointed and replayed.
pub struct QueueSource {
    schema: SchemaRef,
    queue: Mutex<QueueState>,
}

struct QueueState {
    batches: Vec<Vec<RecordBatch>>,
    cursor: usize,
}

impl QueueSource {
    /// Empty queue with the given schema; feed it with [`push`](Self::push).
    pub fn new(schema: SchemaRef) -> Self {
        QueueSource::from_batches(schema, Vec::new())
    }

    /// Pre-load all micro-batches up front (one outer entry per batch).
    pub fn from_batches(schema: SchemaRef, batches: Vec<Vec<RecordBatch>>) -> Self {
        QueueSource {
            schema,
            queue: Mutex::new(QueueState { batches, cursor: 0 }),
        }
    }

    /// Enqueue one micro-batch's worth of rows.
    pub fn push(&self, batch: Vec<RecordBatch>) {
        self.queue.lock().batches.push(batch);
    }

    /// Number of batches still queued.
    pub fn remaining(&self) -> usize {
        let q = self.queue.lock();
        q.batches.len() - q.cursor
    }
}

impl StreamSource for QueueSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&self, _time_ms: u64) -> Vec<RecordBatch> {
        let mut q = self.queue.lock();
        let Some(batch) = q.batches.get(q.cursor).cloned() else {
            return Vec::new();
        };
        q.cursor += 1;
        batch
    }

    fn checkpoint_offsets(&self) -> Option<Vec<u8>> {
        Some((self.queue.lock().cursor as u64).to_le_bytes().to_vec())
    }

    fn restore_offsets(&self, offsets: &[u8]) -> StructuredResult<()> {
        let raw: [u8; 8] = offsets
            .try_into()
            .map_err(|_| StructuredError::Source("queue offset must be 8 bytes".into()))?;
        let cursor = u64::from_le_bytes(raw) as usize;
        let mut q = self.queue.lock();
        if cursor > q.batches.len() {
            return Err(StructuredError::Source(format!(
                "checkpointed queue offset {cursor} is past the {} batches available",
                q.batches.len()
            )));
        }
        q.cursor = cursor;
        Ok(())
    }
}

/// A synthetic source emitting a fixed number of rows per batch, each with a monotonically
/// increasing `value` (i64) and the batch's `timestamp` (ms). A constant-rate source —
/// useful for load testing and demos.
pub struct RateSource {
    rows_per_batch: usize,
    next_value: AtomicI64,
    schema: SchemaRef,
}

impl RateSource {
    /// Emit `rows_per_batch` rows on every tick.
    pub fn new(rows_per_batch: usize) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("value", DataType::Int64, false),
        ]));
        RateSource {
            rows_per_batch,
            next_value: AtomicI64::new(0),
            schema,
        }
    }
}

impl StreamSource for RateSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&self, time_ms: u64) -> Vec<RecordBatch> {
        if self.rows_per_batch == 0 {
            return vec![];
        }
        let start = self
            .next_value
            .fetch_add(self.rows_per_batch as i64, Ordering::Relaxed);
        let values: Vec<i64> = (start..start + self.rows_per_batch as i64).collect();
        let ts = TimestampMillisecondArray::from(vec![time_ms as i64; self.rows_per_batch]);
        let val = Int64Array::from(values);
        match RecordBatch::try_new(self.schema.clone(), vec![Arc::new(ts), Arc::new(val)]) {
            Ok(b) => vec![b],
            Err(_) => vec![],
        }
    }

    fn checkpoint_offsets(&self) -> Option<Vec<u8>> {
        Some(
            self.next_value
                .load(Ordering::Relaxed)
                .to_le_bytes()
                .to_vec(),
        )
    }

    fn restore_offsets(&self, offsets: &[u8]) -> StructuredResult<()> {
        let raw: [u8; 8] = offsets
            .try_into()
            .map_err(|_| StructuredError::Source("rate offset must be 8 bytes".into()))?;
        self.next_value
            .store(i64::from_le_bytes(raw), Ordering::Relaxed);
        Ok(())
    }
}

/// Watches a directory for new CSV files and emits each newly-seen file's rows as a micro-batch.
/// Files already read are remembered by name, so a file is processed
/// once; already-present files at start-up are read on the first tick.
pub struct FileStreamSource {
    dir: PathBuf,
    schema: SchemaRef,
    has_header: bool,
    seen: Mutex<HashSet<String>>,
}

impl FileStreamSource {
    /// Read CSV files under `dir` with the given `schema`. `has_header` skips the first line of
    /// each file.
    pub fn csv(dir: impl Into<PathBuf>, schema: SchemaRef, has_header: bool) -> Self {
        FileStreamSource {
            dir: dir.into(),
            schema,
            has_header,
            seen: Mutex::new(HashSet::new()),
        }
    }

    /// Read one CSV file into batches, or an empty vec on any read error (the file is skipped and
    /// not retried, matching the "process each file once" contract).
    fn read_file(&self, path: &std::path::Path) -> Vec<RecordBatch> {
        let Ok(file) = std::fs::File::open(path) else {
            return vec![];
        };
        let reader = datafusion::arrow::csv::ReaderBuilder::new(self.schema.clone())
            .with_header(self.has_header)
            .build(file);
        match reader {
            Ok(r) => r.filter_map(Result::ok).collect(),
            Err(_) => vec![],
        }
    }
}

impl StreamSource for FileStreamSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&self, _time_ms: u64) -> Vec<RecordBatch> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return vec![];
        };
        // Collect new file names deterministically (sorted) so batch order is stable.
        let mut new_files: Vec<PathBuf> = Vec::new();
        {
            let seen = self.seen.lock();
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if !name.is_empty() && !seen.contains(name) {
                    new_files.push(path);
                }
            }
        }
        new_files.sort();

        let mut out = Vec::new();
        let mut seen = self.seen.lock();
        for path in new_files {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                seen.insert(name.to_string());
            }
            out.extend(self.read_file(&path));
        }
        out
    }

    fn checkpoint_offsets(&self) -> Option<Vec<u8>> {
        let mut names: Vec<String> = self.seen.lock().iter().cloned().collect();
        names.sort();
        Some(names.join("\n").into_bytes())
    }

    fn restore_offsets(&self, offsets: &[u8]) -> StructuredResult<()> {
        let text = std::str::from_utf8(offsets)
            .map_err(|e| StructuredError::Source(format!("file offsets: {e}")))?;
        *self.seen.lock() = text
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();
        Ok(())
    }
}
