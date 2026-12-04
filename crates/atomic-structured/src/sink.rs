//! Streaming sinks — where each batch's results are emitted.

use std::collections::BTreeMap;
use std::path::PathBuf;

use datafusion::arrow::record_batch::RecordBatch;
use parking_lot::Mutex;

use crate::errors::{StructuredError, StructuredResult};

/// Destination for the per-batch query results.
///
/// # Delivery guarantee
///
/// The engine calls `add_batch` before it checkpoints the batch, so after a crash the same
/// batch id is written again. A sink that replaces whatever it stored for that id
/// ([`MemorySink`], [`FileSink`]) is idempotent: the result holds each batch exactly once.
/// A sink that only appends (Kafka) delivers at-least-once.
pub trait Sink: Send + Sync {
    /// Emit the result `batches` for micro-batch `batch_id`. Batch ids are sequential per
    /// query and continue across restarts from a checkpoint. Writing an id that was
    /// already written must replace the earlier write. Empty input is a no-op for most
    /// sinks.
    fn add_batch(&self, batch_id: u64, batches: &[RecordBatch]) -> StructuredResult<()>;

    /// Called once when a query starts, with an id that is stable across restarts of a
    /// checkpointed query and unique per run otherwise. Sinks that need to namespace
    /// their output by query use it; the default ignores it.
    fn bind_query(&self, _query_id: &str) {}

    crate::cfg_kafka! {
    /// Exactly-once variant: produce `batches` **and** commit `offsets` inside a single
    /// Kafka producer transaction. The default delegates to `add_batch` (ignoring the
    /// offsets), so all non-Kafka sinks work unchanged. [`crate::kafka::KafkaSink`]
    /// overrides this when `transactional` is set.
    ///
    /// When this succeeds the caller must NOT call `post_batch_commit` on the source —
    /// the source offsets are already committed by the transaction.
    fn add_batch_with_offsets(
        &self,
        epoch: u64,
        batches: &[RecordBatch],
        _offsets: &crate::kafka::OffsetCommit,
    ) -> StructuredResult<()> {
        self.add_batch(epoch, batches)
    }
    } // cfg_kafka!
}

/// Collects all emitted batches in memory — the primary test sink. Pass an
/// `Arc<MemorySink>` to the query and keep a handle to read results.
///
/// Output is stored per batch id, so re-writing a batch after a restart replaces it
/// instead of duplicating it.
#[derive(Default)]
pub struct MemorySink {
    batches: Mutex<BTreeMap<u64, Vec<RecordBatch>>>,
}

impl MemorySink {
    pub fn new() -> Self {
        MemorySink::default()
    }

    /// All batches emitted so far, ordered by batch id.
    pub fn batches(&self) -> Vec<RecordBatch> {
        self.batches.lock().values().flatten().cloned().collect()
    }

    /// Total number of rows emitted so far.
    pub fn row_count(&self) -> usize {
        self.batches
            .lock()
            .values()
            .flatten()
            .map(RecordBatch::num_rows)
            .sum()
    }
}

impl Sink for MemorySink {
    fn add_batch(&self, batch_id: u64, batches: &[RecordBatch]) -> StructuredResult<()> {
        let non_empty: Vec<RecordBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .cloned()
            .collect();
        let mut buf = self.batches.lock();
        if non_empty.is_empty() {
            buf.remove(&batch_id);
        } else {
            buf.insert(batch_id, non_empty);
        }
        Ok(())
    }
}

/// Prints each non-empty batch to stdout in a human-readable tabular format.
pub struct ConsoleSink {
    name: String,
}

impl ConsoleSink {
    pub fn new(name: impl Into<String>) -> Self {
        ConsoleSink { name: name.into() }
    }
}

impl Sink for ConsoleSink {
    fn add_batch(&self, epoch: u64, batches: &[RecordBatch]) -> StructuredResult<()> {
        let non_empty: Vec<RecordBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .cloned()
            .collect();
        if non_empty.is_empty() {
            return Ok(());
        }
        println!("------ {} batch {epoch} ------", self.name);
        let table = datafusion::arrow::util::pretty::pretty_format_batches(&non_empty)
            .map_err(|e| StructuredError::Sink(e.to_string()))?;
        println!("{table}");
        Ok(())
    }
}

/// Writes each non-empty batch to `{dir}/part-{query_id}-{batch_id:08}.parquet`.
///
/// The name is a pure function of the query and batch id, so re-writing a batch after a
/// restart replaces its file. The file is written under a temporary name and renamed, so
/// readers never see a partial part. A rerun without a checkpoint is a new query id and
/// does not overwrite the earlier run's parts; a restart from a checkpoint keeps the id.
pub struct FileSink {
    dir: PathBuf,
    query_id: Mutex<String>,
}

impl FileSink {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        FileSink {
            dir: dir.into(),
            query_id: Mutex::new(String::from("q")),
        }
    }

    /// Path of the part file for `batch_id` under the bound query id.
    pub fn part_path(&self, batch_id: u64) -> PathBuf {
        let query_id = self.query_id.lock().clone();
        self.dir
            .join(format!("part-{query_id}-{batch_id:08}.parquet"))
    }
}

impl Sink for FileSink {
    fn bind_query(&self, query_id: &str) {
        *self.query_id.lock() = query_id.to_string();
    }

    fn add_batch(&self, batch_id: u64, batches: &[RecordBatch]) -> StructuredResult<()> {
        use datafusion::parquet::arrow::ArrowWriter;

        let sink_err = |e: &dyn std::fmt::Display| StructuredError::Sink(e.to_string());
        let path = self.part_path(batch_id);
        let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();
        let Some(first) = non_empty.first() else {
            // Replaying a batch that is now empty must not leave the earlier output behind.
            return match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(sink_err(&e)),
                _ => Ok(()),
            };
        };

        std::fs::create_dir_all(&self.dir).map_err(|e| sink_err(&e))?;
        let tmp = path.with_extension("parquet.tmp");
        let file = std::fs::File::create(&tmp).map_err(|e| sink_err(&e))?;
        let mut writer =
            ArrowWriter::try_new(file, first.schema(), None).map_err(|e| sink_err(&e))?;
        for b in &non_empty {
            writer.write(b).map_err(|e| sink_err(&e))?;
        }
        writer.close().map_err(|e| sink_err(&e))?;
        std::fs::rename(&tmp, &path).map_err(|e| sink_err(&e))?;
        Ok(())
    }
}
