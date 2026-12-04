//! Windowed stateful aggregation engine (4b).
//!
//! Tumbling event-time windows on an epoch-millisecond column, computed each batch
//! as a partial aggregate via DataFusion SQL, merged into a keyed [`StateStore`],
//! and emitted per [`OutputMode`] under a [`WatermarkTracker`].
//!
//! A batch's state changes are *staged* by `process` and only become the live state, and
//! the durable checkpoint (state, watermark, batch id and source offsets in one atomic
//! file), when the runner calls `commit` after the sink accepted the output.
//!
//! State growth: `Append` and `Update` evict a window once the watermark passes its end.
//! `Complete` must re-emit every window each batch, so its state is bounded only by the
//! number of distinct windows and groups the stream produces.

use std::sync::Arc;

use atomic_sql::context::AtomicSqlContext;
use datafusion::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeStringArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::compute::take as arrow_take;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use parking_lot::Mutex;

use atomic_data::distributed::{WireEncode, decode_payload};

use crate::OutputMode;
use crate::async_bridge::{QueryRuntime, block_on_query};
use crate::batch_commit::BatchCommit;
use crate::checkpoint::CheckpointStore;
use crate::errors::{StructuredError, StructuredResult};
use crate::query::BatchEngine;
use crate::source::StreamSource;
use crate::state::{Agg, AggKind, AggState, GroupVal, StateKey, StateStore};
use crate::watermark::WatermarkTracker;

/// A windowed-aggregation query specification (built by the frame builder).
#[derive(Clone)]
pub(crate) struct WindowedSpec {
    pub time_col: String,
    pub window_size_ms: u64,
    /// `None` = tumbling (slide == size). `Some(s)` where `s < window_size_ms` = sliding.
    pub slide_ms: Option<u64>,
    pub watermark_delay_ms: Option<u64>,
    pub group_cols: Vec<String>,
    pub aggs: Vec<Agg>,
    pub mode: OutputMode,
}

/// Persisted engine state: the state store plus the watermark.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Snapshot {
    store: Vec<u8>,
    watermark_ms: Option<u64>,
}

/// State changes of the batch in flight, applied on `commit` and dropped on `abort`.
struct Staged {
    store: StateStore,
    watermark_ms: Option<u64>,
}

pub(crate) struct WindowedEngine {
    sql_ctx: AtomicSqlContext,
    runtime: QueryRuntime,
    source: Arc<dyn StreamSource>,
    spec: WindowedSpec,
    state: Mutex<StateStore>,
    watermark: Mutex<WatermarkTracker>,
    staged: Mutex<Option<Staged>>,
    commit: BatchCommit,
}

impl WindowedEngine {
    pub(crate) fn new(
        sql_ctx: AtomicSqlContext,
        runtime: QueryRuntime,
        source: Arc<dyn StreamSource>,
        spec: WindowedSpec,
        store: Option<CheckpointStore>,
    ) -> StructuredResult<Self> {
        let mut watermark = WatermarkTracker::new(spec.watermark_delay_ms.unwrap_or(0));
        let (commit, restored) = BatchCommit::open(store, source.clone())?;
        let mut state = StateStore::new();
        if let Some(bytes) = restored.filter(|b| !b.is_empty()) {
            let snap: Snapshot =
                decode_payload(&bytes).map_err(|e| StructuredError::Checkpoint(e.to_string()))?;
            state = StateStore::decode(&snap.store)?;
            watermark.restore(snap.watermark_ms);
        }
        Ok(WindowedEngine {
            sql_ctx,
            runtime,
            source,
            spec,
            state: Mutex::new(state),
            watermark: Mutex::new(watermark),
            staged: Mutex::new(None),
            commit,
        })
    }

    /// Record the batch's post-merge state and watermark so `commit` can promote them.
    pub(crate) fn stage(&self, store: StateStore, watermark_ms: Option<u64>) {
        *self.staged.lock() = Some(Staged {
            store,
            watermark_ms,
        });
    }

    fn encode_snapshot(store: &StateStore, watermark_ms: Option<u64>) -> StructuredResult<Vec<u8>> {
        Snapshot {
            store: store.encode()?,
            watermark_ms,
        }
        .encode_wire()
        .map_err(|e| StructuredError::Checkpoint(e.to_string()))
    }

    pub(crate) fn commit_staged(&self, batch_id: u64) -> StructuredResult<()> {
        let staged = self.staged.lock().take();
        self.commit.commit(batch_id, || match &staged {
            Some(s) => Self::encode_snapshot(&s.store, s.watermark_ms),
            None => Self::encode_snapshot(&self.state.lock(), self.watermark.lock().current()),
        })?;
        if let Some(s) = staged {
            *self.state.lock() = s.store;
            self.watermark.lock().restore(s.watermark_ms);
        }
        Ok(())
    }

    pub(crate) fn abort_staged(&self) {
        *self.staged.lock() = None;
        self.commit.abort();
    }

    pub(crate) fn committed_id(&self) -> Option<u64> {
        self.commit.committed_batch_id()
    }

    /// The per-batch partial-aggregate SQL built from the spec.
    ///
    /// For tumbling windows: computes `window_start` in SQL via integer division.
    /// For sliding windows: the `window_start` column was pre-expanded by
    /// `expand_for_sliding` and is referenced directly.
    fn partial_sql(&self) -> String {
        let s = &self.spec;
        let is_sliding = s.slide_ms.is_some_and(|sl| sl < s.window_size_ms);
        let win = if is_sliding {
            "window_start".to_string()
        } else {
            format!(
                "({} / {}) * {}",
                s.time_col, s.window_size_ms, s.window_size_ms
            )
        };
        let mut sel = vec![format!("{win} AS window_start")];
        sel.extend(s.group_cols.iter().cloned());
        for (i, agg) in s.aggs.iter().enumerate() {
            sel.extend(agg.select_exprs(i));
        }
        let mut grp = vec![win];
        grp.extend(s.group_cols.iter().cloned());
        format!(
            "SELECT {} FROM input GROUP BY {}",
            sel.join(", "),
            grp.join(", ")
        )
    }

    /// For sliding windows: expand each row into one row per covering window,
    /// prepending a `window_start` column.  Tumbling callers skip this step.
    fn expand_for_sliding(&self, batches: Vec<RecordBatch>) -> StructuredResult<Vec<RecordBatch>> {
        let size = self.spec.window_size_ms as i64;
        let slide = self.spec.slide_ms.unwrap_or(self.spec.window_size_ms) as i64;

        let mut expanded: Vec<RecordBatch> = Vec::new();
        for batch in &batches {
            let schema = batch.schema();
            let time_idx = schema.index_of(&self.spec.time_col).map_err(|e| {
                StructuredError::Sql(format!(
                    "time column '{}' not found: {e}",
                    self.spec.time_col
                ))
            })?;
            let time_arr = batch.column(time_idx);

            // Build (row_index, window_start) pairs.
            let mut row_windows: Vec<(u64, i64)> = Vec::new();
            for row in 0..batch.num_rows() {
                if let Some(t) = read_i64(time_arr.as_ref(), row) {
                    for ws in covering_windows(t, size, slide) {
                        row_windows.push((row as u64, ws));
                    }
                }
            }
            if row_windows.is_empty() {
                continue;
            }

            let ws_col: Arc<dyn Array> = Arc::new(Int64Array::from(
                row_windows.iter().map(|(_, ws)| *ws).collect::<Vec<_>>(),
            ));
            let indices =
                UInt64Array::from(row_windows.iter().map(|(ri, _)| *ri).collect::<Vec<_>>());

            let mut cols: Vec<Arc<dyn Array>> = Vec::with_capacity(1 + batch.num_columns());
            cols.push(ws_col);
            for col_arr in batch.columns() {
                let taken = arrow_take(col_arr.as_ref(), &indices, None)
                    .map_err(|e| StructuredError::Sql(format!("sliding expand: {e}")))?;
                cols.push(taken);
            }

            let mut fields = vec![Field::new("window_start", DataType::Int64, false)];
            fields.extend(schema.fields().iter().map(|f| f.as_ref().clone()));
            let new_schema = Arc::new(Schema::new(fields));
            expanded.push(
                RecordBatch::try_new(new_schema, cols)
                    .map_err(|e| StructuredError::Sql(format!("sliding batch: {e}")))?,
            );
        }
        Ok(expanded)
    }
}

fn prim<A: Array + 'static, T>(
    arr: &dyn Array,
    row: usize,
    value: impl Fn(&A, usize) -> T,
) -> Option<T> {
    arr.as_any().downcast_ref::<A>().map(|a| value(a, row))
}

/// The stored integer of an integer or timestamp column, in the column's own unit.
fn read_native_i64(arr: &dyn Array, row: usize) -> Option<i64> {
    match arr.data_type() {
        DataType::Int8 => prim(arr, row, |a: &Int8Array, r| i64::from(a.value(r))),
        DataType::Int16 => prim(arr, row, |a: &Int16Array, r| i64::from(a.value(r))),
        DataType::Int32 => prim(arr, row, |a: &Int32Array, r| i64::from(a.value(r))),
        DataType::Int64 => prim(arr, row, |a: &Int64Array, r| a.value(r)),
        DataType::UInt8 => prim(arr, row, |a: &UInt8Array, r| i64::from(a.value(r))),
        DataType::UInt16 => prim(arr, row, |a: &UInt16Array, r| i64::from(a.value(r))),
        DataType::UInt32 => prim(arr, row, |a: &UInt32Array, r| i64::from(a.value(r))),
        DataType::UInt64 => prim(arr, row, |a: &UInt64Array, r| {
            i64::try_from(a.value(r)).ok()
        })
        .flatten(),
        DataType::Timestamp(TimeUnit::Second, _) => {
            prim(arr, row, |a: &TimestampSecondArray, r| a.value(r))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            prim(arr, row, |a: &TimestampMillisecondArray, r| a.value(r))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            prim(arr, row, |a: &TimestampMicrosecondArray, r| a.value(r))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            prim(arr, row, |a: &TimestampNanosecondArray, r| a.value(r))
        }
        _ => None,
    }
}

/// An integer value or an event time in epoch milliseconds. Timestamp columns of any unit
/// are converted to milliseconds; `None` for NULLs and non-integer columns.
pub(crate) fn read_i64(arr: &dyn Array, row: usize) -> Option<i64> {
    if arr.is_null(row) {
        return None;
    }
    let raw = read_native_i64(arr, row)?;
    Some(match arr.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => raw.saturating_mul(1000),
        DataType::Timestamp(TimeUnit::Microsecond, _) => raw.div_euclid(1_000),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => raw.div_euclid(1_000_000),
        _ => raw,
    })
}

/// An integer column value widened to `i128` so sums of `i64`/`u64` inputs cannot overflow.
fn read_int(arr: &dyn Array, row: usize) -> Option<i128> {
    if arr.is_null(row) {
        return None;
    }
    if let DataType::UInt64 = arr.data_type() {
        return prim(arr, row, |a: &UInt64Array, r| i128::from(a.value(r)));
    }
    read_native_i64(arr, row).map(i128::from)
}

pub(crate) fn read_f64(arr: &dyn Array, row: usize) -> Option<f64> {
    if arr.is_null(row) {
        return None;
    }
    match arr.data_type() {
        DataType::Float64 => prim(arr, row, |a: &Float64Array, r| a.value(r)),
        DataType::Float32 => prim(arr, row, |a: &Float32Array, r| f64::from(a.value(r))),
        _ => read_int(arr, row).map(|v| v as f64),
    }
}

/// One row's contribution to a SUM: exact `i128` for integer columns, `f64` for floats.
pub(crate) fn sum_partial(arr: &dyn Array, row: usize) -> AggState {
    match arr.data_type() {
        DataType::Float32 | DataType::Float64 => AggState::Sum(read_f64(arr, row).unwrap_or(0.0)),
        _ => AggState::SumInt(read_int(arr, row).unwrap_or(0)),
    }
}

/// A grouping-key value. Strings and integer or timestamp columns are supported; any other
/// column type is an error, since collapsing it to NULL would merge unrelated groups.
pub(crate) fn read_group(arr: &dyn Array, row: usize) -> StructuredResult<GroupVal> {
    if arr.is_null(row) {
        return Ok(GroupVal::Null);
    }
    let unsupported = || {
        StructuredError::Unsupported(format!(
            "grouping on a column of type {:?} (supported: strings, integers, timestamps)",
            arr.data_type()
        ))
    };
    match arr.data_type() {
        DataType::Utf8 => prim(arr, row, |a: &StringArray, r| {
            GroupVal::Str(a.value(r).to_string())
        }),
        DataType::LargeUtf8 => prim(arr, row, |a: &LargeStringArray, r| {
            GroupVal::Str(a.value(r).to_string())
        }),
        _ => read_native_i64(arr, row).map(GroupVal::Int),
    }
    .ok_or_else(unsupported)
}

/// All window starts (multiples of `slide`) that cover event time `t_ms` in a window of `size_ms`.
///
/// A window with start `ws` covers `t` iff `ws <= t < ws + size`.
/// Equivalently: `t - size < ws <= t`, ws is a multiple of slide.
fn covering_windows(t_ms: i64, size_ms: i64, slide_ms: i64) -> Vec<i64> {
    // k_min = floor((t - W) / S) + 1, k_max = floor(t / S)
    let k_min = (t_ms - size_ms).div_euclid(slide_ms) + 1;
    let k_max = t_ms.div_euclid(slide_ms);
    (k_min..=k_max)
        .filter(|&k| k >= 0)
        .map(|k| k * slide_ms)
        .collect()
}

/// Maximum value of the epoch-ms `col` across `batches`, if any.
fn batch_max_ms(batches: &[RecordBatch], col: &str) -> Option<u64> {
    let mut max: Option<u64> = None;
    for b in batches {
        let Ok(idx) = b.schema().index_of(col) else {
            continue;
        };
        let arr = b.column(idx);
        for row in 0..b.num_rows() {
            if let Some(v) = read_i64(arr.as_ref(), row).filter(|v| *v >= 0) {
                let v = v as u64;
                max = Some(max.map_or(v, |m| m.max(v)));
            }
        }
    }
    max
}

/// Rewrite `col` as `Int64` epoch milliseconds in every batch so the window SQL, the
/// sliding expansion and the watermark all see one representation, whatever integer or
/// timestamp type the source uses.
fn normalize_time_column(
    batches: Vec<RecordBatch>,
    col: &str,
) -> StructuredResult<Vec<RecordBatch>> {
    batches
        .into_iter()
        .map(|batch| {
            let schema = batch.schema();
            let Ok(idx) = schema.index_of(col) else {
                return Ok(batch);
            };
            let arr = batch.column(idx);
            if *arr.data_type() == DataType::Int64 {
                return Ok(batch);
            }
            let ms: Int64Array = (0..batch.num_rows())
                .map(|row| read_i64(arr.as_ref(), row))
                .collect();
            let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
            cols[idx] = Arc::new(ms);
            let mut fields: Vec<Field> =
                schema.fields().iter().map(|f| f.as_ref().clone()).collect();
            fields[idx] = Field::new(col, DataType::Int64, true);
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                .map_err(|e| StructuredError::Sql(format!("time column normalize: {e}")))
        })
        .collect()
}

impl WindowedEngine {
    /// Read one partial-result row into `(StateKey, Vec<AggState>)`.
    fn read_partial_row(
        &self,
        batch: &RecordBatch,
        row: usize,
    ) -> StructuredResult<(StateKey, Vec<AggState>)> {
        let window_start_ms = read_i64(batch.column(0).as_ref(), row)
            .ok_or_else(|| StructuredError::Sql("null window_start".into()))?
            as u64;

        let ngroups = self.spec.group_cols.len();
        let mut group = Vec::with_capacity(ngroups);
        for g in 0..ngroups {
            group.push(read_group(batch.column(1 + g).as_ref(), row)?);
        }

        // Aggregate columns begin right after window_start + group columns.
        let mut col = 1 + ngroups;
        let mut states = Vec::with_capacity(self.spec.aggs.len());
        for agg in &self.spec.aggs {
            let arr = batch.column(col);
            let st = match agg.kind {
                AggKind::Count => AggState::Count(read_i64(arr.as_ref(), row).unwrap_or(0)),
                AggKind::Sum => sum_partial(arr.as_ref(), row),
                AggKind::Min => AggState::Min(read_f64(arr.as_ref(), row)),
                AggKind::Max => AggState::Max(read_f64(arr.as_ref(), row)),
                AggKind::Avg => AggState::Avg {
                    sum: read_f64(arr.as_ref(), row).unwrap_or(0.0),
                    count: read_i64(batch.column(col + 1).as_ref(), row).unwrap_or(0),
                },
            };
            col += agg.partial_width();
            states.push(st);
        }
        Ok((
            StateKey {
                window_start_ms,
                group,
            },
            states,
        ))
    }

    /// Build the emission `RecordBatch` from a set of `(key, state)` cells.
    pub(crate) fn emit_batch(
        &self,
        cells: &[(StateKey, Vec<AggState>)],
    ) -> StructuredResult<Vec<RecordBatch>> {
        if cells.is_empty() {
            return Ok(vec![]);
        }
        let s = &self.spec;
        let ngroups = s.group_cols.len();

        // Schema: window_start (Int64) + group cols + agg cols.
        let mut fields = vec![Field::new("window_start", DataType::Int64, false)];
        for (gi, name) in s.group_cols.iter().enumerate() {
            // Group col type inferred from the first cell's value.
            let dt = match cells[0].0.group.get(gi) {
                Some(GroupVal::Str(_)) => DataType::Utf8,
                _ => DataType::Int64,
            };
            fields.push(Field::new(name, dt, true));
        }
        for agg in &s.aggs {
            if agg.kind == AggKind::Count {
                fields.push(Field::new(&agg.output_col, DataType::Int64, false));
            } else {
                // Min, Max and Avg are NULL for a group that saw only NULL inputs.
                fields.push(Field::new(&agg.output_col, DataType::Float64, true));
            }
        }
        let schema = Arc::new(Schema::new(fields));

        // Columns.
        let mut columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());
        columns.push(Arc::new(Int64Array::from(
            cells
                .iter()
                .map(|(k, _)| k.window_start_ms as i64)
                .collect::<Vec<_>>(),
        )));
        for gi in 0..ngroups {
            let is_str = matches!(cells[0].0.group.get(gi), Some(GroupVal::Str(_)));
            if is_str {
                let vals: Vec<Option<String>> = cells
                    .iter()
                    .map(|(k, _)| match k.group.get(gi) {
                        Some(GroupVal::Str(v)) => Some(v.clone()),
                        _ => None,
                    })
                    .collect();
                columns.push(Arc::new(StringArray::from(vals)));
            } else {
                let vals: Vec<Option<i64>> = cells
                    .iter()
                    .map(|(k, _)| match k.group.get(gi) {
                        Some(GroupVal::Int(v)) => Some(*v),
                        _ => None,
                    })
                    .collect();
                columns.push(Arc::new(Int64Array::from(vals)));
            }
        }
        for (ai, agg) in s.aggs.iter().enumerate() {
            if agg.kind == AggKind::Count {
                let vals: Vec<i64> = cells
                    .iter()
                    .map(|(_, st)| match &st[ai] {
                        AggState::Count(c) => *c,
                        other => other.output_value() as i64,
                    })
                    .collect();
                columns.push(Arc::new(Int64Array::from(vals)));
            } else {
                let vals: Vec<Option<f64>> =
                    cells.iter().map(|(_, st)| st[ai].output_opt()).collect();
                columns.push(Arc::new(Float64Array::from(vals)));
            }
        }

        let batch = RecordBatch::try_new(schema, columns)
            .map_err(|e| StructuredError::Sql(e.to_string()))?;
        Ok(vec![batch])
    }

    /// The windowed spec (window size, mode, aggs) — read by `DistributedStateEngine`
    /// to build merge params and the output schema.
    pub(crate) fn spec(&self) -> &WindowedSpec {
        &self.spec
    }

    /// Driver-side per-batch work shared by the local and distributed engines: read
    /// the source batch, compute per-window partials via SQL, drop windows already
    /// finalized (late), and compute the post-batch watermark. Nothing is mutated except
    /// the source position; the caller stages the new watermark (and, for the local
    /// engine, the merged state store) and applies them on commit.
    pub(crate) fn compute_partials(&self, time_ms: u64) -> StructuredResult<BatchPartials> {
        let batches = self.source.next_batch(time_ms);
        self.commit.stage_offsets();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let wm_before = self.watermark.lock().current();
        if total_rows == 0 {
            return Ok(BatchPartials {
                cells: vec![],
                wm_after: wm_before,
                had_data: false,
            });
        }

        let batches = normalize_time_column(batches, &self.spec.time_col)?;
        let batch_max = batch_max_ms(&batches, &self.spec.time_col);
        let is_sliding = self
            .spec
            .slide_ms
            .is_some_and(|sl| sl < self.spec.window_size_ms);
        let sql_batches = if is_sliding {
            self.expand_for_sliding(batches)?
        } else {
            batches
        };

        let _ = self.sql_ctx.deregister_table("input");
        self.sql_ctx
            .register_batches("input", sql_batches)
            .map_err(|e| StructuredError::Sql(e.to_string()))?;
        let sql = self.partial_sql();
        let partials = block_on_query(&self.runtime, async {
            let df = self
                .sql_ctx
                .sql(&sql)
                .await
                .map_err(|e| StructuredError::Sql(e.to_string()))?;
            df.collect()
                .await
                .map_err(|e| StructuredError::Sql(e.to_string()))
        })?;

        // Drop windows already finalized before this batch (late data).
        let size = self.spec.window_size_ms;
        let mut cells: Vec<(StateKey, Vec<AggState>)> = Vec::new();
        for b in &partials {
            for row in 0..b.num_rows() {
                let (key, partial) = self.read_partial_row(b, row)?;
                let window_end = key.window_start_ms + size;
                if matches!(wm_before, Some(w) if window_end <= w) {
                    continue;
                }
                cells.push((key, partial));
            }
        }

        let mut tracker = self.watermark.lock().clone();
        if let Some(m) = batch_max {
            tracker.observe_max(m);
        }
        Ok(BatchPartials {
            cells,
            wm_after: tracker.current(),
            had_data: true,
        })
    }
}

/// Result of [`WindowedEngine::compute_partials`]: this batch's late-filtered
/// partials plus the post-batch watermark.
pub(crate) struct BatchPartials {
    /// `(window-key, per-aggregate partial)` cells to merge into the state store.
    pub cells: Vec<(StateKey, Vec<AggState>)>,
    /// Watermark after observing this batch's max event time.
    pub wm_after: Option<u64>,
    /// Whether the source produced any rows this batch.
    pub had_data: bool,
}

impl BatchEngine for WindowedEngine {
    fn kind(&self) -> &'static str {
        "windowed aggregation"
    }

    fn supports_checkpoint(&self) -> bool {
        true
    }

    fn committed_batch_id(&self) -> Option<u64> {
        self.committed_id()
    }

    fn commit(&self, batch_id: u64) -> StructuredResult<()> {
        self.commit_staged(batch_id)
    }

    fn abort(&self) {
        self.abort_staged();
    }

    fn post_commit(&self, time_ms: u64) {
        self.source.post_batch_commit(time_ms);
    }

    fn process(&self, time_ms: u64, _batch_id: u64) -> StructuredResult<Vec<RecordBatch>> {
        let size = self.spec.window_size_ms;
        let bp = self.compute_partials(time_ms)?;

        if !bp.had_data {
            // No new data: only Complete mode re-emits the whole store.
            if self.spec.mode == OutputMode::Complete {
                let cells: Vec<(StateKey, Vec<AggState>)> = self
                    .state
                    .lock()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                return self.emit_batch(&cells);
            }
            return Ok(vec![]);
        }

        // Merge this batch's partials into a copy of the store; the live store only
        // changes on commit.
        let mut next = self.state.lock().clone();
        let mut touched: Vec<StateKey> = Vec::with_capacity(bp.cells.len());
        for (key, partial) in &bp.cells {
            next.merge(key.clone(), partial.clone());
            touched.push(key.clone());
        }

        let emitted = match self.spec.mode {
            OutputMode::Update => {
                let rows = touched
                    .iter()
                    .filter_map(|k| next.get(k).map(|v| (k.clone(), v.clone())))
                    .collect::<Vec<_>>();
                // Windows the watermark has passed are final: later rows for them are
                // dropped as late, so their state is no longer needed once emitted.
                if self.spec.watermark_delay_ms.is_some()
                    && let Some(w) = bp.wm_after
                {
                    next.evict_final(w, size);
                }
                rows
            }
            OutputMode::Append => match bp.wm_after {
                Some(w) => next.evict_final(w, size),
                None => vec![],
            },
            OutputMode::Complete => next.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        };

        let out = self.emit_batch(&emitted)?;
        self.stage(next, bp.wm_after);
        Ok(out)
    }
}
