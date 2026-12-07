//! Execution glue: the `BatchEngine` abstraction (stateless or windowed), the
//! `QueryRunner` that drives an engine + sink through the batch commit protocol, and the
//! user-facing `StreamingQuery` handle.
//!
//! Commit protocol, per micro-batch with id `n`:
//!
//! 1. `engine.process` reads the source and stages state changes (nothing durable).
//! 2. The sink writes the output under batch id `n`.
//! 3. `engine.commit` atomically checkpoints batch id, source offsets and state.
//! 4. `engine.post_commit` acknowledges the batch to the source.
//!
//! A batch whose checkpoint was not written is replayed from the restored offsets with the
//! same id, so a sink that overwrites by batch id ([`MemorySink`](crate::sink::MemorySink),
//! [`FileSink`](crate::sink::FileSink)) ends up with each batch exactly once. Sinks that
//! cannot overwrite (Kafka) are at-least-once.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use atomic_sql::context::AtomicSqlContext;
use atomic_streaming::context::StreamingContext;
use atomic_streaming::dstream::{OutputOperation, StreamingJob};
use atomic_streaming::errors::StreamingError;
use datafusion::arrow::record_batch::RecordBatch;

use crate::async_bridge::{QueryRuntime, block_on_query};
use crate::batch_commit::BatchCommit;
use crate::crash_point::{CrashInjector, CrashPoint};
use crate::errors::{StructuredError, StructuredResult};
use crate::sink::Sink;
use crate::source::{DrainProbe, StreamSource};

// Output-op ids for structured queries live in their own high range.
static NEXT_OUTPUT_OP_ID: AtomicUsize = AtomicUsize::new(0xA000_0000);

fn next_output_op_id() -> usize {
    NEXT_OUTPUT_OP_ID.fetch_add(1, Ordering::Relaxed)
}

/// Computes the rows to emit for one micro-batch, in steps driven by the
/// [`QueryRunner`]: `process` stages the batch's state changes without making them
/// durable; the runner writes the output to the sink under `batch_id`; `commit` then
/// atomically records the batch id, source offsets and state. A failure anywhere before
/// `commit` calls `abort`, which discards the staged work and rewinds the source.
pub(crate) trait BatchEngine: Send + Sync {
    /// Read the batch at `time_ms` from the source, stage state changes and return the
    /// rows to emit. Must not make anything durable.
    fn process(&self, time_ms: u64, batch_id: u64) -> StructuredResult<Vec<RecordBatch>>;

    /// Promote the staged batch and durably checkpoint it. Called after the sink accepted
    /// the output for `batch_id`.
    fn commit(&self, _batch_id: u64) -> StructuredResult<()> {
        Ok(())
    }

    /// Discard the staged batch and rewind the source to the last committed position.
    fn abort(&self) {}

    /// Id of the last committed batch restored at start-up, or `None` on a fresh start.
    fn committed_batch_id(&self) -> Option<u64> {
        None
    }

    /// Whether this engine persists its state when a checkpoint directory is configured.
    /// Engines that do not are rejected at `start()` rather than silently losing state on
    /// restart.
    fn supports_checkpoint(&self) -> bool {
        false
    }

    /// Short engine name used in error messages.
    fn kind(&self) -> &'static str;

    /// Called after the batch is committed. Forwards to the source so it can advance any
    /// tracked read position (e.g. Kafka offsets) only once delivery is confirmed.
    fn post_commit(&self, _time_ms: u64) {}

    crate::cfg_kafka! {
    /// Consumed offsets for the last batch from a Kafka source, ready to be
    /// committed inside a producer transaction. Returns `None` for non-Kafka sources
    /// and before the first batch. Delegates to the underlying `StreamSource`.
    fn pending_offsets(&self) -> Option<crate::kafka::OffsetCommit> {
        None
    }
    } // cfg_kafka!
}

/// Stateless engine (4a): register the batch as `input`, run the SQL, emit the
/// result rows directly. With a checkpoint directory it records source offsets only.
pub(crate) struct StatelessEngine {
    sql_ctx: AtomicSqlContext,
    runtime: QueryRuntime,
    source: Arc<dyn StreamSource>,
    query: String,
    commit: BatchCommit,
}

impl StatelessEngine {
    pub(crate) fn new(
        sql_ctx: AtomicSqlContext,
        runtime: QueryRuntime,
        source: Arc<dyn StreamSource>,
        query: String,
        store: Option<crate::checkpoint::CheckpointStore>,
    ) -> StructuredResult<Self> {
        let (commit, _) = BatchCommit::open(store, source.clone())?;
        Ok(StatelessEngine {
            sql_ctx,
            runtime,
            source,
            query,
            commit,
        })
    }
}

impl BatchEngine for StatelessEngine {
    fn kind(&self) -> &'static str {
        "stateless"
    }

    fn supports_checkpoint(&self) -> bool {
        true
    }

    fn committed_batch_id(&self) -> Option<u64> {
        self.commit.committed_batch_id()
    }

    fn commit(&self, batch_id: u64) -> StructuredResult<()> {
        self.commit.commit(batch_id, || Ok(Vec::new()))
    }

    fn abort(&self) {
        self.commit.abort();
    }

    fn post_commit(&self, time_ms: u64) {
        self.source.post_batch_commit(time_ms);
    }

    crate::cfg_kafka! {
    fn pending_offsets(&self) -> Option<crate::kafka::OffsetCommit> {
        self.source.pending_offsets()
    }
    } // cfg_kafka!

    fn process(&self, time_ms: u64, _batch_id: u64) -> StructuredResult<Vec<RecordBatch>> {
        let batches = self.source.next_batch(time_ms);
        self.commit.stage_offsets();
        if batches.iter().map(|b| b.num_rows()).sum::<usize>() == 0 {
            return Ok(vec![]);
        }
        let _ = self.sql_ctx.deregister_table("input");
        self.sql_ctx
            .register_batches("input", batches)
            .map_err(|e| StructuredError::Sql(e.to_string()))?;

        let query = self.query.clone();
        block_on_query(&self.runtime, async {
            let df = self
                .sql_ctx
                .sql(&query)
                .await
                .map_err(|e| StructuredError::Sql(e.to_string()))?;
            df.collect()
                .await
                .map_err(|e| StructuredError::Sql(e.to_string()))
        })
    }
}

/// Progress counters shared between the runner and the [`StreamingQuery`] handle.
#[derive(Default)]
struct Progress {
    batches: AtomicU64,
    /// `time_ms + 1` of the last committed batch; 0 means none yet.
    last_batch_ms_plus_one: AtomicU64,
}

/// Pairs an engine with a sink — the unit run once per micro-batch.
pub(crate) struct QueryRunner {
    engine: Arc<dyn BatchEngine>,
    sink: Arc<dyn Sink>,
    crash: Option<Arc<CrashInjector>>,
    /// Id the next batch will carry; continues after the last committed batch on restart.
    next_batch_id: AtomicU64,
    progress: Progress,
}

impl QueryRunner {
    pub(crate) fn new(
        engine: Arc<dyn BatchEngine>,
        sink: Arc<dyn Sink>,
        query_id: &str,
        crash: Option<Arc<CrashInjector>>,
    ) -> Arc<Self> {
        sink.bind_query(query_id);
        let next = engine.committed_batch_id().map_or(0, |id| id + 1);
        Arc::new(QueryRunner {
            engine,
            sink,
            crash,
            next_batch_id: AtomicU64::new(next),
            progress: Progress::default(),
        })
    }

    fn crash_at(&self, point: CrashPoint) -> StructuredResult<()> {
        match &self.crash {
            Some(c) => c.hit(point),
            None => Ok(()),
        }
    }

    /// Process one micro-batch. Returns `true` when the batch produced output rows, which the
    /// `AvailableNow` drain loop uses to detect an exhausted source. On any failure the
    /// staged work is discarded and the same batch id is retried by the next call.
    pub(crate) fn run_batch(&self, time_ms: u64) -> StructuredResult<bool> {
        let batch_id = self.next_batch_id.load(Ordering::Acquire);
        match self.try_batch(time_ms, batch_id) {
            Ok(had_output) => {
                self.next_batch_id.store(batch_id + 1, Ordering::Release);
                self.progress.batches.fetch_add(1, Ordering::Relaxed);
                self.progress
                    .last_batch_ms_plus_one
                    .store(time_ms + 1, Ordering::Relaxed);
                Ok(had_output)
            }
            Err(e) => {
                self.engine.abort();
                Err(e)
            }
        }
    }

    fn try_batch(&self, time_ms: u64, batch_id: u64) -> StructuredResult<bool> {
        let out = self.engine.process(time_ms, batch_id)?;
        let had_output = out.iter().map(|b| b.num_rows()).sum::<usize>() > 0;
        self.crash_at(CrashPoint::BeforeSink)?;

        // Exactly-once Kafka path: when the source exposes pending Kafka offsets, commit them
        // inside the sink's producer transaction instead of acknowledging afterwards. Source
        // offset advancement and output visibility are then atomic.
        let kafka_acked = self.commit_kafka_offsets(batch_id, &out)?;
        if !kafka_acked {
            self.sink.add_batch(batch_id, &out)?;
        }
        self.crash_at(CrashPoint::AfterSink)?;

        self.engine.commit(batch_id)?;
        self.crash_at(CrashPoint::AfterCommit)?;

        if !kafka_acked {
            self.engine.post_commit(time_ms);
        }
        Ok(had_output)
    }

    crate::cfg_kafka! {
        /// Returns `true` if handled via a Kafka exactly-once transaction (caller must
        /// not also call `post_commit`); `false` when there were no pending offsets.
        fn commit_kafka_offsets(&self, batch_id: u64, out: &[RecordBatch]) -> StructuredResult<bool> {
            let Some(offsets) = self.engine.pending_offsets() else {
                return Ok(false);
            };
            self.sink.add_batch_with_offsets(batch_id, out, &offsets)?;
            Ok(true)
        }
    }
    crate::cfg_not_kafka! {
        fn commit_kafka_offsets(&self, _batch_id: u64, _out: &[RecordBatch]) -> StructuredResult<bool> {
            Ok(false)
        }
    }

    /// Number of micro-batches committed by this runner.
    fn batches_committed(&self) -> usize {
        self.progress.batches.load(Ordering::Relaxed) as usize
    }

    /// Timestamp (ms) of the last committed batch.
    fn last_batch_ms(&self) -> Option<u64> {
        match self.progress.last_batch_ms_plus_one.load(Ordering::Relaxed) {
            0 => None,
            v => Some(v - 1),
        }
    }
}

/// `OutputOperation` that runs the query once per batch via its `QueryRunner`.
pub(crate) struct QueryOutputOp {
    runner: Arc<QueryRunner>,
    output_op_id: usize,
}

impl QueryOutputOp {
    pub(crate) fn new(runner: Arc<QueryRunner>) -> Self {
        QueryOutputOp {
            runner,
            output_op_id: next_output_op_id(),
        }
    }
}

impl OutputOperation for QueryOutputOp {
    fn generate_job(&self, time_ms: u64) -> Option<StreamingJob> {
        let runner = self.runner.clone();
        Some(StreamingJob::new(time_ms, self.output_op_id, move || {
            runner
                .run_batch(time_ms)
                .map(|_| ())
                .map_err(|e| StreamingError::Internal(e.to_string()))
        }))
    }
}

/// A running structured streaming query — control handle.
pub struct StreamingQuery {
    ssc: Option<Arc<StreamingContext>>,
    source: Arc<dyn StreamSource>,
    runner: Arc<QueryRunner>,
    /// Optional user-assigned query name.
    name: Option<String>,
}

impl StreamingQuery {
    pub(crate) fn running(
        ssc: Arc<StreamingContext>,
        source: Arc<dyn StreamSource>,
        runner: Arc<QueryRunner>,
    ) -> Self {
        StreamingQuery {
            ssc: Some(ssc),
            source,
            runner,
            name: None,
        }
    }

    pub(crate) fn completed(source: Arc<dyn StreamSource>, runner: Arc<QueryRunner>) -> Self {
        StreamingQuery {
            ssc: None,
            source,
            runner,
            name: None,
        }
    }

    /// Attach an optional query name (from `StreamWriter::query_name`).
    pub(crate) fn with_name(mut self, name: Option<String>) -> Self {
        self.name = name;
        self
    }

    /// The user-assigned query name, if any.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Block until the query is stopped. Returns immediately for a `Once` query.
    pub fn await_termination(&self) -> StructuredResult<()> {
        if let Some(ssc) = &self.ssc {
            ssc.await_termination()
                .map_err(|e| StructuredError::Source(e.to_string()))?;
        }
        Ok(())
    }

    /// Stop the query and release the source.
    pub fn stop(&self) {
        self.source.stop();
        if let Some(ssc) = &self.ssc {
            ssc.stop(false, false);
        }
    }

    /// Run one batch synchronously (used by `Trigger::Once`).
    pub(crate) fn run_once(&self) -> StructuredResult<()> {
        self.runner.run_batch(0)?;
        Ok(())
    }

    /// Drain the source: process batches until one yields no output (used by
    /// `Trigger::AvailableNow`). Bounded by `max_batches` so a misbehaving source can't loop
    /// forever.
    pub(crate) fn run_available_now(
        &self,
        probe: &DrainProbe,
        max_batches: u64,
    ) -> StructuredResult<()> {
        for time_ms in 0..max_batches {
            self.runner.run_batch(time_ms)?;
            // A batch that consumed input but emitted nothing (an Append window the watermark
            // has not finalized) does not end the drain; only an empty pull does.
            if probe.last_rows() == 0 {
                break;
            }
        }
        Ok(())
    }

    /// The number of micro-batches committed so far.
    pub fn epoch(&self) -> usize {
        self.runner.batches_committed()
    }

    /// A snapshot of the most recent progress, for every trigger kind.
    pub fn last_progress(&self) -> QueryProgress {
        QueryProgress {
            epoch: self.runner.batches_committed(),
            last_batch_ms: self.runner.last_batch_ms(),
        }
    }
}

/// A snapshot of streaming query progress.
#[derive(Debug, Clone, Copy)]
pub struct QueryProgress {
    /// The current micro-batch number.
    pub epoch: usize,
    /// Timestamp (ms) of the last completed batch, or `None` before the first batch.
    pub last_batch_ms: Option<u64>,
}
