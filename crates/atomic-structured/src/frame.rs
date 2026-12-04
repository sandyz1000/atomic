//! The `StreamingDataFrame` builder — public entry point for both the stateless
//! (`.sql`) and windowed (`.window().group_by().aggregate()`) query paths.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use atomic_sql::context::AtomicSqlContext;
use atomic_streaming::context::StreamingContext;
use atomic_streaming::dstream::OutputOperation;

use std::sync::atomic::{AtomicU64, Ordering};

use crate::async_bridge::QueryRuntime;
use crate::checkpoint::CheckpointStore;
use crate::crash_point::CrashInjector;
use crate::distributed_state::DistributedStateEngine;
use crate::errors::{StructuredError, StructuredResult};
use crate::query::{BatchEngine, QueryOutputOp, QueryRunner, StatelessEngine, StreamingQuery};
use crate::session_window::{SessionEngine, SessionSpec};
use crate::session_window_distributed::DistributedSessionEngine;
use crate::sink::Sink;
use crate::source::{DrainProbe, StreamSource};
use crate::state::{Agg, ensure_mergeable};
use crate::stream_join::{JoinType, StreamJoinEngine, StreamJoinSpec};
use crate::stream_join_distributed::DistributedJoinEngine;
use crate::windowed::{WindowedEngine, WindowedSpec};
use crate::{OutputMode, Trigger};

/// Stable (FNV-1a) query id from the checkpoint dir, so shard `state_id`s and
/// their checkpoint files line up across restarts.
fn stable_query_id(checkpoint_dir: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in checkpoint_dir.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// The query id: stable across restarts when checkpointing (shard state ids, sink part
/// names and the batch numbering all hang off it), unique per run otherwise so an
/// un-checkpointed rerun never overwrites an earlier run's output or reuses its shard
/// state.
fn query_id_for(checkpoint_dir: Option<&str>) -> u64 {
    static NEXT_QUERY_ID: AtomicU64 = AtomicU64::new(1);
    match checkpoint_dir {
        Some(dir) => stable_query_id(dir),
        None => {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64);
            nanos.rotate_left(17) ^ NEXT_QUERY_ID.fetch_add(1, Ordering::Relaxed)
        }
    }
}

/// A continuous query under construction.
pub struct StreamingDataFrame {
    source: Arc<dyn StreamSource>,
    watermark: Option<(String, u64)>,
}

impl StreamingDataFrame {
    /// Begin a query reading from `source`.
    pub fn read_stream(source: Arc<dyn StreamSource>) -> Self {
        StreamingDataFrame {
            source,
            watermark: None,
        }
    }

    /// Declare an event-time watermark: rows older than `max(col) - delay` are late.
    /// `col` must be an epoch-millisecond (`Int64`) column.
    pub fn with_watermark(mut self, col: &str, delay: Duration) -> Self {
        self.watermark = Some((col.to_string(), delay.as_millis() as u64));
        self
    }

    /// Stateless path: a per-batch SQL transform over the `input` table.
    pub fn sql(self, query: impl Into<String>) -> StreamWriter {
        StreamWriter::new(self.source, Plan::Stateless(query.into()), self.watermark)
    }

    /// Arbitrary per-group stateful processing over the stream. Rows are grouped by `key_cols`;
    /// for each group `update(key, rows, state)` runs with a mutable [`GroupState<S>`] and returns
    /// output rows, which are assembled into `output_schema`. `timeout` controls processing-time
    /// eviction of idle groups. Mirrors `mapGroupsWithState` / `flatMapGroupsWithState`.
    ///
    /// Rows are `Vec<GroupVal>` (one scalar per column), so the update function is plain Rust with
    /// no Arrow row API. Output columns must be `Int64` or `Utf8`.
    pub fn map_groups_with_state<S, F>(
        self,
        key_cols: &[&str],
        output_schema: datafusion::arrow::datatypes::SchemaRef,
        timeout: crate::map_groups_state::GroupStateTimeout,
        update: F,
    ) -> StreamWriter
    where
        S: Send + 'static,
        F: Fn(
                &[crate::state::GroupVal],
                Vec<crate::map_groups_engine::Row>,
                &mut crate::map_groups_state::GroupState<S>,
            ) -> Vec<crate::map_groups_engine::Row>
            + Send
            + Sync
            + 'static,
    {
        let engine: Arc<dyn BatchEngine> =
            Arc::new(crate::map_groups_engine::MapGroupsStateEngine::<S>::new(
                self.source.clone(),
                key_cols.iter().map(|c| c.to_string()).collect(),
                output_schema,
                timeout,
                Box::new(update),
            ));
        StreamWriter::new(self.source, Plan::MapGroupsState(engine), self.watermark)
    }

    /// Drop duplicate rows keyed by `key_cols`, keeping the first occurrence, with per-key state
    /// evicted once the event-time watermark passes it. Requires [`with_watermark`] to have been
    /// called; the watermark's column supplies the event time. Mirrors
    /// `dropDuplicatesWithinWatermark`.
    pub fn drop_duplicates_within_watermark(self, key_cols: &[&str]) -> StreamWriter {
        let time_col = self
            .watermark
            .as_ref()
            .map(|(c, _)| c.clone())
            .unwrap_or_default();
        StreamWriter::new(
            self.source,
            Plan::Dedup {
                key_cols: key_cols.iter().map(|c| c.to_string()).collect(),
                time_col,
            },
            self.watermark,
        )
    }

    /// Session window on `time_col` with inactivity `gap`.  Events within `gap` of each
    /// other coalesce into one session; a wider gap starts a new session.
    pub fn session_window(self, time_col: &str, gap: Duration) -> SessionBuilder {
        SessionBuilder {
            source: self.source,
            watermark: self.watermark,
            time_col: time_col.to_string(),
            gap_ms: gap.as_millis() as u64,
            group_cols: Vec::new(),
            aggs: Vec::new(),
            distributed_shards: None,
        }
    }

    /// Stream-stream equi-join on `left_key` = `right_key`, bounded by `time_bound`.
    /// Returns a `StreamWriter` directly (output mode is always Append for joins).
    pub fn join_stream(
        self,
        right: Arc<dyn StreamSource>,
        left_key: &str,
        right_key: &str,
        join_type: JoinType,
        time_bound: Duration,
    ) -> StreamWriter {
        StreamWriter::new(
            self.source,
            Plan::Join {
                right,
                left_key: left_key.to_string(),
                right_key: right_key.to_string(),
                join_type,
                time_bound_ms: time_bound.as_millis() as u64,
                watermark: self.watermark.clone(),
                distributed_shards: None,
            },
            self.watermark,
        )
    }

    /// Windowed path: tumbling event-time window of `size` on the epoch-ms `time_col`.
    /// Chain `.slide(step)` on the returned builder for a sliding window.
    pub fn window(self, time_col: &str, size: Duration) -> WindowedBuilder {
        WindowedBuilder {
            source: self.source,
            watermark: self.watermark,
            time_col: time_col.to_string(),
            window_size_ms: size.as_millis() as u64,
            slide_ms: None,
            group_cols: Vec::new(),
            aggs: Vec::new(),
            distributed_shards: None,
        }
    }
}

/// Builds a windowed aggregation query.
pub struct WindowedBuilder {
    source: Arc<dyn StreamSource>,
    watermark: Option<(String, u64)>,
    time_col: String,
    window_size_ms: u64,
    slide_ms: Option<u64>,
    group_cols: Vec<String>,
    aggs: Vec<Agg>,
    distributed_shards: Option<u32>,
}

impl WindowedBuilder {
    /// Sliding step for overlapping windows.  Must be < `size`; omitting this
    /// gives a tumbling window (slide == size).
    pub fn slide(mut self, step: Duration) -> Self {
        self.slide_ms = Some(step.as_millis() as u64);
        self
    }

    /// Grouping key columns (in addition to the window).
    pub fn group_by(mut self, cols: &[&str]) -> Self {
        self.group_cols = cols.iter().map(|s| s.to_string()).collect();
        self
    }

    /// The aggregates to compute per (window, group) cell.
    pub fn aggregate(mut self, aggs: Vec<Agg>) -> Self {
        self.aggs = aggs;
        self
    }

    /// Distribute the keyed window state across `num_shards` shards instead of
    /// keeping it in one driver-local store. Each batch's partials are routed by a
    /// stable key hash to a `MergeState` task; the shard's state persists on the
    /// owning worker (in local mode, the in-process shared store). Use this when the
    /// window/group key space is large enough that driver-local state is a concern.
    pub fn distributed(mut self, num_shards: u32) -> Self {
        self.distributed_shards = Some(num_shards.max(1));
        self
    }

    /// Finish building and move to the output/sink stage.
    pub fn write_stream(self) -> StreamWriter {
        StreamWriter::new(
            self.source,
            Plan::Windowed {
                time_col: self.time_col,
                window_size_ms: self.window_size_ms,
                slide_ms: self.slide_ms,
                group_cols: self.group_cols,
                aggs: self.aggs,
                distributed_shards: self.distributed_shards,
            },
            self.watermark,
        )
    }
}

/// Builds a session window aggregation query.
pub struct SessionBuilder {
    source: Arc<dyn StreamSource>,
    watermark: Option<(String, u64)>,
    time_col: String,
    gap_ms: u64,
    group_cols: Vec<String>,
    aggs: Vec<Agg>,
    distributed_shards: Option<u32>,
}

impl SessionBuilder {
    pub fn group_by(mut self, cols: &[&str]) -> Self {
        self.group_cols = cols.iter().map(|s| s.to_string()).collect();
        self
    }

    pub fn aggregate(mut self, aggs: Vec<Agg>) -> Self {
        self.aggs = aggs;
        self
    }

    /// Shard the per-group session state across `num_shards` shards (see
    /// [`WindowedBuilder::distributed`]). Each batch's events route by a stable
    /// group-key hash to a `MergeState` task instead of one driver-local store.
    pub fn distributed(mut self, num_shards: u32) -> Self {
        self.distributed_shards = Some(num_shards.max(1));
        self
    }

    pub fn write_stream(self) -> StreamWriter {
        StreamWriter::new(
            self.source,
            Plan::Session {
                time_col: self.time_col,
                gap_ms: self.gap_ms,
                group_cols: self.group_cols,
                aggs: self.aggs,
                distributed_shards: self.distributed_shards,
            },
            self.watermark,
        )
    }
}

enum Plan {
    Stateless(String),
    Dedup {
        key_cols: Vec<String>,
        time_col: String,
    },
    /// A pre-built, type-erased `MapGroupsStateEngine` (generic over the user state `S`, so it
    /// cannot live in this non-generic enum except behind `dyn`).
    MapGroupsState(Arc<dyn BatchEngine>),
    Windowed {
        time_col: String,
        window_size_ms: u64,
        slide_ms: Option<u64>,
        group_cols: Vec<String>,
        aggs: Vec<Agg>,
        distributed_shards: Option<u32>,
    },
    Join {
        right: Arc<dyn StreamSource>,
        left_key: String,
        right_key: String,
        join_type: JoinType,
        time_bound_ms: u64,
        /// Watermark hint — same value passed to StreamWriter; used to set up WatermarkTracker.
        watermark: Option<(String, u64)>,
        distributed_shards: Option<u32>,
    },
    Session {
        time_col: String,
        gap_ms: u64,
        group_cols: Vec<String>,
        aggs: Vec<Agg>,
        distributed_shards: Option<u32>,
    },
}

/// Configures output mode / trigger / sink / checkpoint and starts the query.
pub struct StreamWriter {
    source: Arc<dyn StreamSource>,
    plan: Plan,
    watermark: Option<(String, u64)>,
    mode: OutputMode,
    trigger: Trigger,
    sink: Option<Arc<dyn Sink>>,
    checkpoint_dir: Option<PathBuf>,
    query_name: Option<String>,
    crash: Option<Arc<CrashInjector>>,
}

impl StreamWriter {
    fn new(source: Arc<dyn StreamSource>, plan: Plan, watermark: Option<(String, u64)>) -> Self {
        StreamWriter {
            source,
            plan,
            watermark,
            mode: OutputMode::default(),
            trigger: Trigger::default(),
            sink: None,
            checkpoint_dir: None,
            query_name: None,
            crash: None,
        }
    }

    pub fn output_mode(mut self, mode: OutputMode) -> Self {
        self.mode = mode;
        self
    }

    /// Name this query. The name is exposed via [`StreamingQuery::name`] and, in the future,
    /// used to label metrics. Mirrors `DataStreamWriter.queryName`.
    pub fn query_name(mut self, name: impl Into<String>) -> Self {
        self.query_name = Some(name.into());
        self
    }

    pub fn trigger(mut self, trigger: Trigger) -> Self {
        self.trigger = trigger;
        self
    }

    pub fn format(mut self, sink: Arc<dyn Sink>) -> Self {
        self.sink = Some(sink);
        self
    }

    /// Shard a stream-stream join's buffer state across `num_shards` (see
    /// [`WindowedBuilder::distributed`]). Joins have no intermediate builder, so this
    /// is set on the writer; it applies only to the `join_stream` path.
    pub fn distributed(mut self, num_shards: u32) -> Self {
        if let Plan::Join {
            distributed_shards, ..
        } = &mut self.plan
        {
            *distributed_shards = Some(num_shards.max(1));
        }
        self
    }

    /// Directory where the query checkpoints (and restores from) its batch id, source
    /// offsets, state and watermark, as one atomic record per batch.
    ///
    /// Supported by the stateless, windowed and distributed windowed paths. For the
    /// session-window, join, deduplication and map-groups-with-state paths `start` fails
    /// with [`StructuredError::CheckpointUnsupported`] instead of silently losing state
    /// on restart.
    pub fn checkpoint(mut self, dir: impl Into<PathBuf>) -> Self {
        self.checkpoint_dir = Some(dir.into());
        self
    }

    /// Arm a crash point in the batch commit protocol. Test support: the query fails
    /// with [`StructuredError::InjectedCrash`] when execution reaches the point.
    #[doc(hidden)]
    pub fn inject_crash(mut self, crash: Arc<CrashInjector>) -> Self {
        self.crash = Some(crash);
        self
    }

    /// Start the query against `ssc`.
    pub fn start(mut self, ssc: &Arc<StreamingContext>) -> StructuredResult<StreamingQuery> {
        // `AvailableNow` drains until the source stops yielding input rows, so the source is
        // wrapped before any engine takes a clone of it. (A join probes its left input.)
        let drain_probe = matches!(self.trigger, Trigger::AvailableNow)
            .then(|| Arc::new(DrainProbe::new(self.source.clone())));
        if let Some(probe) = &drain_probe {
            self.source = probe.clone();
        }
        let sink = self
            .sink
            .ok_or_else(|| StructuredError::Sink("no sink: call .format(..)".into()))?;

        let runtime = QueryRuntime::new()?;
        let sql_ctx = AtomicSqlContext::with_compute(ssc.sc.clone());
        let crash = self.crash.clone();
        let store = || {
            self.checkpoint_dir
                .as_ref()
                .map(|dir| CheckpointStore::new(dir.clone(), crash.clone()))
        };

        let engine: Arc<dyn BatchEngine> = match self.plan {
            Plan::Stateless(query) => {
                // Stateless queries are Append-only; aggregation needs the windowed path.
                if self.mode != OutputMode::Append {
                    return Err(StructuredError::Unsupported(format!(
                        "output mode {:?} requires the windowed aggregation path",
                        self.mode
                    )));
                }
                Arc::new(StatelessEngine::new(
                    sql_ctx,
                    runtime,
                    self.source.clone(),
                    query,
                    store(),
                )?)
            }
            Plan::Dedup { key_cols, time_col } => {
                if time_col.is_empty() {
                    return Err(StructuredError::Unsupported(
                        "drop_duplicates_within_watermark requires with_watermark(..)".into(),
                    ));
                }
                let delay = self.watermark.as_ref().map(|(_, d)| *d).unwrap_or(0);
                Arc::new(crate::dedup::DedupEngine::new(
                    self.source.clone(),
                    key_cols,
                    time_col,
                    delay,
                ))
            }
            // The engine was built by the typed `map_groups_with_state` builder; use it directly.
            Plan::MapGroupsState(engine) => engine,
            Plan::Windowed {
                time_col,
                window_size_ms,
                slide_ms,
                group_cols,
                aggs,
                distributed_shards,
            } => {
                ensure_mergeable(&aggs)?;
                let spec = WindowedSpec {
                    time_col,
                    window_size_ms,
                    slide_ms,
                    watermark_delay_ms: self.watermark.as_ref().map(|(_, d)| *d),
                    group_cols,
                    aggs,
                    mode: self.mode,
                };
                match distributed_shards {
                    Some(n) => {
                        // The cells live in the sharded worker stores (checkpointed per
                        // shard by the merge tasks). The inner engine's own checkpoint
                        // carries what the driver owns: batch id, source offsets and the
                        // watermark.
                        let windowed = WindowedEngine::new(
                            sql_ctx,
                            runtime,
                            self.source.clone(),
                            spec,
                            store(),
                        )?;
                        let ckpt = self
                            .checkpoint_dir
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned());
                        let query_id = query_id_for(ckpt.as_deref());
                        Arc::new(DistributedStateEngine::new(
                            windowed,
                            ssc.sc.clone(),
                            n,
                            query_id,
                            ckpt,
                        ))
                    }
                    None => Arc::new(WindowedEngine::new(
                        sql_ctx,
                        runtime,
                        self.source.clone(),
                        spec,
                        store(),
                    )?),
                }
            }
            Plan::Join {
                right,
                left_key,
                right_key,
                join_type,
                time_bound_ms,
                watermark,
                distributed_shards,
            } => {
                let left_schema = self.source.schema();
                let right_schema = right.schema();
                let left_time_col = watermark
                    .as_ref()
                    .map(|(c, _)| c.clone())
                    .unwrap_or_default();
                let right_time_col = left_time_col.clone();
                let watermark_delay_ms = watermark.as_ref().map(|(_, d)| *d).unwrap_or(0);
                let spec = StreamJoinSpec {
                    left_key_col: left_key,
                    right_key_col: right_key,
                    join_type,
                    time_bound_ms,
                    left_time_col,
                    right_time_col,
                    left_schema,
                    right_schema,
                    watermark_delay_ms,
                };
                right.start();
                match distributed_shards {
                    Some(n) => {
                        let ckpt = self
                            .checkpoint_dir
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned());
                        let query_id = query_id_for(ckpt.as_deref());
                        let inner = StreamJoinEngine::new(self.source.clone(), right, spec)?;
                        Arc::new(DistributedJoinEngine::new(
                            inner,
                            ssc.sc.clone(),
                            n,
                            query_id,
                            ckpt,
                        ))
                    }
                    None => Arc::new(StreamJoinEngine::new(self.source.clone(), right, spec)?),
                }
            }
            Plan::Session {
                time_col,
                gap_ms,
                group_cols,
                aggs,
                distributed_shards,
            } => {
                ensure_mergeable(&aggs)?;
                let spec = SessionSpec {
                    time_col,
                    gap_ms,
                    watermark_delay_ms: self.watermark.as_ref().map(|(_, d)| *d),
                    group_cols,
                    aggs,
                    mode: self.mode,
                };
                match distributed_shards {
                    Some(n) => {
                        let ckpt = self
                            .checkpoint_dir
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned());
                        let query_id = query_id_for(ckpt.as_deref());
                        let inner = SessionEngine::new(self.source.clone(), spec)?;
                        Arc::new(DistributedSessionEngine::new(
                            inner,
                            ssc.sc.clone(),
                            n,
                            query_id,
                            ckpt,
                        ))
                    }
                    None => Arc::new(SessionEngine::new(self.source.clone(), spec)?),
                }
            }
        };

        if self.checkpoint_dir.is_some() && !engine.supports_checkpoint() {
            return Err(StructuredError::CheckpointUnsupported(
                engine.kind().to_string(),
            ));
        }
        let ckpt_str = self
            .checkpoint_dir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        let query_id = format!("{:016x}", query_id_for(ckpt_str.as_deref()));
        let runner = QueryRunner::new(engine, sink, &query_id, self.crash.clone());
        self.source.start();
        let name = self.query_name;

        let query = match self.trigger {
            Trigger::Once => {
                let q = StreamingQuery::completed(self.source.clone(), runner);
                q.run_once()?;
                self.source.stop();
                q
            }
            Trigger::AvailableNow => {
                // Drain all currently-available batches, then stop. 1M-batch safety cap.
                let q = StreamingQuery::completed(self.source.clone(), runner);
                let probe = drain_probe
                    .as_deref()
                    .ok_or_else(|| StructuredError::Source("missing drain probe".into()))?;
                q.run_available_now(probe, 1_000_000)?;
                self.source.stop();
                q
            }
            Trigger::ProcessingTime(_) => {
                let op = Arc::new(QueryOutputOp::new(runner.clone()));
                ssc.graph
                    .lock()
                    .add_output_stream(op as Arc<dyn OutputOperation>);
                ssc.start()
                    .map_err(|e| StructuredError::Source(e.to_string()))?;
                StreamingQuery::running(ssc.clone(), self.source.clone(), runner)
            }
        };
        Ok(query.with_name(name))
    }
}
