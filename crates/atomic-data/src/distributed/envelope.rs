use rkyv::with::{Identity, Map};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::partitioner::PartitionerSchema;

use super::{Pair, WIRE_SCHEMA_VERSION, WireUsize, WireVersion};

/// Which execution runtime handles a [`Step`] on the worker.
///
/// `Native` (the default) looks up `task_name` in the compile-time `TASK_REGISTRY`.
/// `Python` and `JavaScript` dispatch the serialized partition-level function to
/// the respective runtime; the worker calls `fn(partition)` without inspecting
/// `action`.
///
/// Runtime variants are feature-gated so pure-Rust deployments compile without
/// pulling in Python or V8 symbols:
/// - feature `python`     → enables [`TaskRuntime::Python`]
/// - feature `js`         → enables [`TaskRuntime::JavaScript`]
///
/// Discriminants are pinned explicitly. Driver and worker binaries routinely compile
/// this crate with *different* feature sets (e.g. `atomic-py` enables only `python`,
/// `atomic-js` enables only `js`, while `atomic-worker` enables both) — without
/// pinned values, the implicit "position among compiled-in variants" discriminant for
/// `JavaScript` would shift between those builds (1 vs 2), corrupting the wire protocol
/// silently. Pinning makes the discriminant a property of the variant, not the build.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
    Default,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskRuntime {
    /// Compile-time `TASK_REGISTRY` lookup via `task_name` (default for `#[task]` functions).
    #[default]
    Native = 0,
    /// Pickled partition-level Python callable executed in the subprocess worker pool.
    #[cfg(feature = "python")]
    Python = 1,
    /// Partition-level JavaScript function evaluated in the embedded V8 (deno_core) runtime.
    #[cfg(feature = "js")]
    JavaScript = 2,
}

/// One step in a multi-op pipeline sent to a worker.
///
/// A [`TaskEnvelope`] carries a sequence of these; the worker threads partition
/// data through them in order, feeding each step's output as the next step's input.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct Step {
    /// Registered task_name, e.g. `"task_double::double"`. Looked up in the worker's
    /// compile-time dispatch table. Empty string for Python/JS task steps.
    pub task_name: String,
    /// What this step does: a registered task function applied with a combinator shape
    /// ([`StepKind::Task`]), or a built-in engine step ([`StepKind::Engine`]). Authoritative
    /// for Native runtime; informational (for observability) for Python and JavaScript.
    pub kind: StepKind,
    /// Which runtime executes this op. Defaults to [`TaskRuntime::Native`].
    pub runtime: TaskRuntime,
    /// rkyv-encoded config: fold zero value for Fold/Aggregate; serde_json-encoded
    /// [`PythonTaskPayload`] / [`JsTaskPayload`] for Python/JS steps; empty for Map/Filter.
    pub payload: Vec<u8>,
}

/// The combinator shape the worker applies over the partition using the named task function.
///
/// The driver sets this from which `_task` RDD operation triggered the submission; the
/// worker dispatch handler reads it to decide how to iterate. The `#[task]` / `task_fn!`
/// macros derive the supported shapes from the function signature.
#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskAction {
    /// Apply task function element-wise: `output = task_fn(element)` for each element.
    Map,
    /// Keep elements where task function returns true.
    Filter,
    /// Apply task function element-wise, each call returns an iterator of output elements.
    FlatMap,
    /// Fold partition to a single value. `payload` carries the rkyv-encoded zero/identity value.
    Fold,
    /// Reduce partition to a single value using task function as the combiner.
    Reduce,
    /// Aggregate partition. `payload` carries the rkyv-encoded zero/identity value.
    Aggregate,
    /// Collect a partition's output. For a `#[task]`/`task_fn!` function this runs the same
    /// element-wise mapping as [`TaskAction::Map`] (the function is applied, not skipped);
    /// the engine's whole-partition builtins (top-k, take-ordered) use it to return their
    /// per-partition result.
    Collect,
    /// Apply the task function to the whole partition at once: `Vec<T> -> Vec<U>`.
    /// The task is a `UnaryTask<Vec<T>, Vec<U>>`; `data` is the rkyv-encoded partition.
    MapPartitions,
    /// Apply a side-effecting task (`UnaryTask<T, ()>`) to each element on the worker.
    /// Terminal: produces no output (returns an empty result).
    Foreach,
}

/// A built-in engine step that runs fixed worker logic rather than a registered task
/// function. Unlike [`TaskAction`], these carry no `task_name` — the variant selects the behavior.
///
/// `KafkaConsume` is `#[cfg(feature = "kafka")]`-gated and declared **last**, intentionally.
/// Variants with struct fields can't carry explicit discriminants in Rust (unlike
/// [`TaskRuntime`]'s pinned values), so the only way to keep every other variant's implicit
/// discriminant stable across builds with/without the `kafka` feature is to put the
/// cfg-gated variant after all of them — inserting or removing it then never shifts anyone
/// else's position.
#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EngineAction {
    /// Shuffle map phase: repartition elements by key into `num_output_partitions` buckets.
    ShuffleMap {
        #[rkyv(with = WireUsize)]
        shuffle_id: usize,
        #[rkyv(with = WireUsize)]
        num_output_partitions: usize,
    },
    /// Terminal identity op that caches this partition's bytes on the worker under
    /// `(rdd_id, partition_id)`, so a later job can be scheduled here and served from
    /// cache instead of recomputing. Emitted by a distributed `.cache()` / `persist()`.
    Cache {
        #[rkyv(with = WireUsize)]
        rdd_id: usize,
    },
    /// File-split source op. The worker opens `path`, optionally seeks to `start_byte`,
    /// reads lines up to `end_byte` (or EOF), and returns them as rkyv-encoded `Vec<String>`.
    /// All config is in the task `data` (rkyv-encoded `FileSplitPayload`); `op.payload`
    /// is empty.
    ReadFileSplit,
    /// Distributed stateful-streaming merge. The worker reads its shard's serialized
    /// state from `WORKER_STATE_STORE[state_id]`, applies the registered `merge_fn`
    /// (looked up in `STATE_MERGE_REGISTRY`) to this batch's partials, stores the new
    /// state, and returns the emitted cells. All per-shard config (state_id, params,
    /// partials) is in the task `data` (rkyv-encoded `StateMergePayload`).
    MergeState {
        /// Registered state-merge function name (e.g. `"atomic_structured::windowed_v1"`).
        merge_fn: String,
    },
    /// Map-side pre-combine that runs on the worker immediately before `ShuffleMap`,
    /// grouping same-key values within a map partition into fewer pre-combined pairs so
    /// less data crosses the network. Opt-in: only inserted when a combine handler was
    /// registered for the `(K, V[, C])` type (`register_combine!` /
    /// `register_combine_lift!`) and a `_task` pipeline precedes the shuffle in
    /// distributed mode.
    ///
    /// `combine_key` selects the generic worker handler in `TASK_REGISTRY`. `merge_task_name`
    /// is the registered reduction folded over each key's group; `lift_task_name` is `Some`
    /// only for the `C != V` case (`aggregate_by_key_task`), where each value is first lifted
    /// `V -> C` and the shuffle then carries `(K, C)` pairs.
    CombineByKey {
        combine_key: String,
        lift_task_name: Option<String>,
        merge_task_name: String,
    },
    /// Reduce side of a shuffle, run on a worker. Reduce task `r` (the task's `partition_id`)
    /// fetches bucket `r` of every map output of `shuffle_id` through the worker's own
    /// `ShuffleFetcher`, decodes it and applies the reduce selected by `reduce_key` (a
    /// `TASK_REGISTRY` key registered next to the shuffle-map handler for the same key and
    /// value types). The result continues into the following steps of the pipeline, which
    /// may include another `ShuffleMap`, so a chain of stages stays on workers.
    ///
    /// The step's `payload` is a [`ShuffleReducePayload`]. Its map output locations are
    /// filled in by the scheduler when the task is dispatched, after the upstream stage has
    /// finished, never when the plan was built. The task's `data` is the reduce partition
    /// number as eight little-endian bytes, which stays correct when an action dispatches
    /// only some of the partitions.
    ShuffleReduce {
        #[rkyv(with = WireUsize)]
        shuffle_id: usize,
        /// `TASK_REGISTRY` key of the registered reduce handler.
        reduce_key: String,
    },
    /// One task of a distributed SQL stage, run on a worker. The step's `payload` is a
    /// [`SqlStagePayload`](super::SqlStagePayload) (a serialized DataFusion plan fragment, the
    /// shuffle locations of its inputs, and the task limits); the task's `data` is the stage
    /// task index as eight little-endian bytes. A non-final stage stores its output buckets
    /// in the worker's shuffle store and answers with the shuffle-server URI, like
    /// `ShuffleMap`; the final stage answers with Arrow IPC frames of its rows.
    ///
    /// The handler is a registered task under [`SQL_STAGE_KEY`](super::SQL_STAGE_KEY)
    /// (registered by `atomic-sql`), so the registry fingerprint covers it.
    SqlStage,
    /// Kafka Direct source op (requires `kafka` feature). The worker `assign`+`seek`s to
    /// the given offset range and polls until `end_offset`, returning the messages as
    /// `rkyv`-encoded `Vec<String>`. `data` in the TaskEnvelope is ignored; all config
    /// is in `Step.payload` (rkyv-encoded `KafkaConsumePayload`).
    #[cfg(feature = "kafka")]
    KafkaConsume,
}

/// What a [`Step`] does: apply a registered task function with a combinator shape
/// ([`TaskAction`]), or run a built-in engine step ([`EngineAction`]).
#[derive(
    Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    /// Registered task function applied with a combinator shape. `task_name` names the function.
    Task(TaskAction),
    /// Built-in engine step. `task_name` is empty.
    Engine(EngineAction),
}

impl StepKind {
    /// The combinator shape if this is a task op, else `None`.
    pub fn task_action(&self) -> Option<&TaskAction> {
        match self {
            StepKind::Task(a) => Some(a),
            StepKind::Engine(_) => None,
        }
    }

    /// The engine action if this is an engine op, else `None`.
    pub fn engine_action(&self) -> Option<&EngineAction> {
        match self {
            StepKind::Engine(s) => Some(s),
            StepKind::Task(_) => None,
        }
    }
}

/// Metadata carried in `Step.payload` for a Python task step.
///
/// Serialized as JSON so both Python (via `json` stdlib) and Rust (`serde_json`) can
/// produce and consume it without a shared binary format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PythonTaskPayload {
    /// `cloudpickle`/`pickle`-serialized partition-level Python callable.
    pub fn_bytes: Vec<u8>,
}

/// Metadata carried in `Step.payload` for a JavaScript task step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsTaskPayload {
    /// JavaScript partition-level function source.
    pub fn_source: String,
    /// Optional JSON-encoded object of driver-side values to expose as `globalThis.__ctx`.
    /// `None` means no context — all existing payloads without this field deserialize to `None`.
    #[serde(default)]
    pub context_json: Option<String>,
}

crate::cfg_kafka! {
    /// Config for one Kafka Direct consume op shipped inside `Step.payload`.
    ///
    /// The worker creates a one-shot consumer, assigns to `(topic, partition)`,
    /// seeks to `start_offset`, polls until it reaches `end_offset` or `max_records`
    /// (whichever comes first), then closes the consumer and returns the messages.
    #[derive(
        Debug,
        Clone,
        PartialEq,
        Eq,
        serde::Serialize,
        serde::Deserialize,
        rkyv::Archive,
        rkyv::Serialize,
        rkyv::Deserialize,
    )]
    pub struct KafkaConsumePayload {
        pub brokers: String,
        pub topic: String,
        /// Kafka partition index (0-based).
        pub partition: i32,
        /// Inclusive start offset (`assign`+`seek` here).
        pub start_offset: i64,
        /// Exclusive end offset — stop before consuming this offset.
        pub end_offset: i64,
        /// Upper bound on messages consumed regardless of offset gap.
        #[rkyv(with = WireUsize)]
        pub max_records: usize,
    }
}

/// Config for one file-split read op shipped as `data` in a task envelope.
///
/// The worker opens `path`, seeks to `start_byte`, reads UTF-8 lines up to
/// `end_byte` (exclusive, or EOF when `None`), and returns them rkyv-encoded
/// as `Vec<String>`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct FileSplitPayload {
    pub path: String,
    /// Byte offset to seek to before reading (0 = beginning of file).
    pub start_byte: u64,
    /// Exclusive end byte; `None` means read to EOF.
    pub end_byte: Option<u64>,
}

/// Payload for one `EngineAction::ShuffleMap` pipeline op.
///
/// Sent in `Step.payload` and decoded on the worker by the native runtime.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ShuffleMapPayload {
    /// `SHUFFLE_MAP_REGISTRY` key for the concrete `(K, V)` pair.
    pub type_id: String,
    /// Serializable partitioner description used by the worker when writing buckets.
    pub partitioner_spec: PartitionerSchema,
}

/// What a [`EngineAction::ShuffleReduce`] step does with the rows it fetched.
///
/// The task's output is encoded rows whose type follows from the kind and from the registered
/// handler: `Merge` yields `(K, V)`, `Group` yields `(K, Vec<V>)`, `Passthrough` yields every
/// fetched `(K, V)`, `Sort` yields `(K, V)` or `V` in key order, `Keys` yields the distinct
/// `K`, and `Join` yields the rows of [`JoinKind`].
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum ReduceKind {
    /// Merge the values of each key with the registered binary task `merge_task`.
    /// `zero`, when set, is the rkyv-encoded value folded in front of every key's values.
    Merge {
        merge_task: String,
        zero: Option<Vec<u8>>,
    },
    /// Gather the values of each key into a `Vec`.
    Group,
    /// Keep every fetched row. Used by `partition_by`, whose shuffle only moves rows.
    Passthrough,
    /// Sort the fetched rows by key; equal keys keep an unspecified relative order. With
    /// `values_only` the keys are dropped from the output.
    Sort { ascending: bool, values_only: bool },
    /// One row per distinct key: the key alone.
    Keys,
    /// Combine two shuffles key by key. The step carries the left input in the payload's own
    /// fields and the right input in [`ShuffleReducePayload::others`].
    Join(JoinKind),
}

/// How a two-input reduce combines the values of one key from both sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum JoinKind {
    /// `(K, Vec<V>, Vec<W>)` for every key on either side.
    CoGroup,
    /// `(K, (V, W))` for every pair of values under a key present on both sides.
    Inner,
    /// `(K, (V, Option<W>))`: every left value, paired with each right value or `None`.
    LeftOuter,
    /// `(K, (Option<V>, W))`: every right value, paired with each left value or `None`.
    RightOuter,
    /// `(K, (Option<V>, Option<W>))` for every key on either side.
    FullOuter,
    /// `(K, V)`: the left rows whose key has no right row.
    SubtractRows,
    /// `K`: the key of each left row whose key has no right row. Set difference of elements
    /// that keeps duplicates, so it matches filtering the left side by the right.
    SubtractKeys,
    /// `K`: the key of each left row whose key also occurs on the right.
    IntersectKeys,
}

/// One shuffle a reduce task reads: its id, the number of reduce partitions the map side
/// wrote, and where each map output lives.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ReduceInput {
    #[rkyv(with = WireUsize)]
    pub shuffle_id: usize,
    /// Number of reduce partitions the map side wrote.
    #[rkyv(with = WireUsize)]
    pub num_reduce_partitions: usize,
    /// Number of reduce tasks after adaptive coalescing, when it ran for this shuffle.
    #[rkyv(with = Map<WireUsize>)]
    pub coalesced_partitions: Option<usize>,
    /// Shuffle-server URI of each map output, indexed by `map_id`; `None` is a lost output.
    /// Empty means the executing process resolves the locations from its own tracker.
    pub locations: Vec<Option<String>>,
}

/// Payload for one `EngineAction::ShuffleReduce` pipeline op.
///
/// One payload serves every reduce task of the stage; the task's `partition_id` picks the
/// bucket. The `locations` of each input are the only fields the scheduler rewrites at
/// dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ShuffleReducePayload {
    pub kind: ReduceKind,
    /// Number of reduce partitions the map side wrote.
    #[rkyv(with = WireUsize)]
    pub num_reduce_partitions: usize,
    /// Number of reduce tasks after adaptive coalescing, when it ran for this shuffle.
    #[rkyv(with = Map<WireUsize>)]
    pub coalesced_partitions: Option<usize>,
    /// Shuffle-server URI of each map output, indexed by `map_id`; `None` is a lost output.
    /// Empty means the executing process resolves the locations from its own tracker.
    pub locations: Vec<Option<String>>,
    /// The shuffles read besides the one named by the step. A join has one, its right side.
    pub others: Vec<ReduceInput>,
}

impl ShuffleReducePayload {
    /// The pipeline step that runs this reduce on a worker.
    pub fn into_step(self, shuffle_id: usize, reduce_key: &str) -> crate::error::DataResult<Step> {
        use super::WireEncode;
        Ok(Step {
            task_name: format!("shuffle-reduce-{shuffle_id}"),
            kind: StepKind::Engine(EngineAction::ShuffleReduce {
                shuffle_id,
                reduce_key: reduce_key.to_string(),
            }),
            runtime: TaskRuntime::Native,
            payload: self.encode_wire()?,
        })
    }
}

/// Per-shard input for a `MergeState` task (rkyv-encoded into task `data`).
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct StateMergePayload {
    /// Identifies the shard whose persistent state this task merges into.
    pub state_id: u64,
    /// Merge/emit configuration (e.g. watermark, output mode, window size).
    pub params: Vec<u8>,
    /// This batch's partial state for the shard.
    pub partials: Vec<u8>,
    /// When `Some`, the worker checkpoints the shard's post-merge state to
    /// `{dir}/shard-{state_id}.bin` and, on a cold shard (no in-memory state),
    /// reloads from there first — giving per-shard recovery after a restart.
    pub checkpoint_dir: Option<String>,
}

/// Result status codes for task execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum ResultStatus {
    Success,
    RetryableFailure,
    FatalFailure,
    /// The worker holds a `cache_source` request for an RDD partition that was
    /// evicted from its `WORKER_PARTITION_CACHE` (LRU pressure, not worker death).
    /// The driver recovers by re-dispatching the full recompute pipeline for this
    /// partition and removing the stale `cache_locs` entry.
    CacheMiss,
    /// A `ShuffleReduce` task could not read a map output (`error` holds a
    /// [`FetchFailedInfo`] line). The scheduler reruns that map task, then the reduce task.
    FetchFailed,
}

/// A map output a reduce task could not read.
///
/// Travels as one text line (`to_line`) in an error string, because the registered handler
/// ABI returns `Result<_, String>`. [`find_in`](Self::find_in) recovers it from any message
/// that embeds the line, however many layers of context were wrapped around it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailedInfo {
    pub shuffle_id: usize,
    pub map_id: usize,
    pub server_uri: String,
}

impl FetchFailedInfo {
    const MARKER: &'static str = "atomic-fetch-failed";

    pub fn to_line(&self) -> String {
        format!(
            "{} shuffle={} map={} uri={}",
            Self::MARKER,
            self.shuffle_id,
            self.map_id,
            self.server_uri
        )
    }

    pub fn find_in(text: &str) -> Option<Self> {
        let rest = &text[text.find(Self::MARKER)? + Self::MARKER.len()..];
        let mut fields = rest.split_whitespace();
        let shuffle_id = fields.next()?.strip_prefix("shuffle=")?.parse().ok()?;
        let map_id = fields.next()?.strip_prefix("map=")?.parse().ok()?;
        let server_uri = fields.next()?.strip_prefix("uri=")?.to_string();
        Some(Self {
            shuffle_id,
            map_id,
            server_uri,
        })
    }
}

/// The wire envelope sent from driver to worker for every distributed task.
///
/// Contains everything the worker needs to execute one partition of work:
/// - an ordered pipeline of operations (`steps`) — each carries a `task_name`, `action`, and `payload`
/// - the partition elements (`data`, rkyv-encoded `Vec<T>`)
///
/// Workers execute `steps` in order, threading partition data through each step.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct TaskEnvelope {
    #[rkyv(with = WireVersion)]
    pub version: u16,
    #[rkyv(with = WireUsize)]
    pub run_id: usize,
    #[rkyv(with = WireUsize)]
    pub stage_id: usize,
    #[rkyv(with = WireUsize)]
    pub task_id: usize,
    #[rkyv(with = WireUsize)]
    pub attempt_id: usize,
    #[rkyv(with = WireUsize)]
    pub partition_id: usize,
    /// Correlates scheduler logs and worker logs.
    pub trace_id: String,
    /// Ordered pipeline of operations to apply to the partition.
    pub steps: Vec<Step>,
    /// Serialized partition elements (rkyv-encoded `Vec<T>`).
    pub data: Vec<u8>,
    /// Every broadcast id this task reads. Always the full set the task needs; the
    /// worker resolves each id from its process-global broadcast cache.
    #[rkyv(with = Map<WireUsize>)]
    pub broadcast_ids: Vec<usize>,
    /// Broadcast payloads `(broadcast_id, rkyv-encoded value)` the **target worker does
    /// not yet hold**. A worker caches each broadcast by id for its process lifetime, so
    /// the driver sends the bytes only on the first task that reaches a given worker;
    /// later tasks carry just `broadcast_ids` and the worker reads from cache.
    #[rkyv(with = Map<Pair<WireUsize, Identity>>)]
    pub broadcast_values: Vec<(usize, Vec<u8>)>,
    /// When `Some(rdd_id)`, the worker loads this partition's input from its local
    /// cache instead of `data` — a locality-scheduled read of a previously-cached partition.
    #[rkyv(with = Map<WireUsize>)]
    pub cache_source: Option<usize>,
}

impl TaskEnvelope {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        trace_id: String,
        steps: Vec<Step>,
        data: Vec<u8>,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            trace_id,
            steps,
            data,
            broadcast_ids: vec![],
            broadcast_values: vec![],
            cache_source: None,
        }
    }

    /// Mark this task to load its input from the worker's partition cache under `rdd_id`.
    pub fn with_cache_source(mut self, rdd_id: usize) -> Self {
        self.cache_source = Some(rdd_id);
        self
    }

    /// Attach broadcast variable payloads to this envelope.
    ///
    /// Records the full id set in `broadcast_ids` and the bytes in `broadcast_values`.
    /// The driver later strips the bytes per target worker via
    /// [`project_broadcasts`](Self::project_broadcasts), keeping only ids that worker
    /// has not yet cached.
    pub fn with_broadcasts(mut self, values: Vec<(usize, Vec<u8>)>) -> Self {
        self.broadcast_ids = values.iter().map(|(id, _)| *id).collect();
        self.broadcast_values = values;
        self
    }

    /// Clone this envelope keeping broadcast **bytes** only for ids the target worker
    /// has not yet received (`already_cached` excluded); `broadcast_ids` is preserved in
    /// full so the worker still resolves every needed broadcast from its cache. Returns
    /// the projected envelope and the ids whose bytes it carries (newly sent to that worker).
    pub fn project_broadcasts(
        &self,
        already_cached: &std::collections::HashSet<usize>,
    ) -> (Self, Vec<usize>) {
        let mut projected = self.clone();
        projected
            .broadcast_values
            .retain(|(id, _)| !already_cached.contains(id));
        let newly_sent = projected
            .broadcast_values
            .iter()
            .map(|(id, _)| *id)
            .collect();
        (projected, newly_sent)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct TaskResultEnvelope {
    #[rkyv(with = WireVersion)]
    pub version: u16,
    #[rkyv(with = WireUsize)]
    pub run_id: usize,
    #[rkyv(with = WireUsize)]
    pub stage_id: usize,
    #[rkyv(with = WireUsize)]
    pub task_id: usize,
    #[rkyv(with = WireUsize)]
    pub attempt_id: usize,
    #[rkyv(with = WireUsize)]
    pub partition_id: usize,
    pub status: ResultStatus,
    pub data: Vec<u8>,
    pub error: Option<String>,
    pub worker_id: String,
    /// Set by the worker when the task contained a `ShuffleMap` action op.
    pub shuffle_server_uri: Option<String>,
    /// Accumulator deltas collected during task execution: `(accumulator_id, rkyv-encoded delta)`.
    #[rkyv(with = Map<Pair<WireUsize, Identity>>)]
    pub accumulator_deltas: Vec<(usize, Vec<u8>)>,
    /// Partitions this task cached on its worker: `(rdd_id, partition_id)` pairs.
    #[rkyv(with = Map<Pair<WireUsize, WireUsize>>)]
    pub cached_partitions: Vec<(usize, usize)>,
    /// State shards merged on this worker: the `state_id` values from any `MergeState` steps.
    /// The driver uses these to update `state_locs` for autoscaling-robust shard affinity.
    pub held_state_ids: Vec<u64>,
}

impl TaskResultEnvelope {
    #[allow(clippy::too_many_arguments)]
    pub fn ok(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        worker_id: String,
        data: Vec<u8>,
        shuffle_server_uri: Option<String>,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            status: ResultStatus::Success,
            data,
            error: None,
            worker_id,
            shuffle_server_uri,
            accumulator_deltas: vec![],
            cached_partitions: vec![],
            held_state_ids: vec![],
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn retryable_failure(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        worker_id: String,
        error: String,
        data: Vec<u8>,
        shuffle_server_uri: Option<String>,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            status: ResultStatus::RetryableFailure,
            data,
            error: Some(error),
            worker_id,
            shuffle_server_uri,
            accumulator_deltas: vec![],
            cached_partitions: vec![],
            held_state_ids: vec![],
        }
    }

    pub fn fatal_failure(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        worker_id: String,
        error: String,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            status: ResultStatus::FatalFailure,
            data: Vec::new(),
            error: Some(error),
            worker_id,
            shuffle_server_uri: None,
            accumulator_deltas: vec![],
            cached_partitions: vec![],
            held_state_ids: vec![],
        }
    }

    /// The worker's `WORKER_PARTITION_CACHE` entry for this partition was evicted
    /// (LRU pressure). The driver should re-dispatch a full recompute task.
    pub fn cache_miss(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        worker_id: String,
        rdd_id: usize,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            status: ResultStatus::CacheMiss,
            data: Vec::new(),
            error: Some(format!(
                "cache evicted: rdd {rdd_id} partition {partition_id}"
            )),
            worker_id,
            shuffle_server_uri: None,
            accumulator_deltas: vec![],
            cached_partitions: vec![],
            held_state_ids: vec![],
        }
    }

    /// A reduce task could not read a map output: the scheduler reruns the lost map task
    /// and then this task.
    pub fn fetch_failed(
        run_id: usize,
        stage_id: usize,
        task_id: usize,
        attempt_id: usize,
        partition_id: usize,
        worker_id: String,
        info: &FetchFailedInfo,
    ) -> Self {
        Self {
            version: WIRE_SCHEMA_VERSION,
            run_id,
            stage_id,
            task_id,
            attempt_id,
            partition_id,
            status: ResultStatus::FetchFailed,
            data: Vec::new(),
            error: Some(info.to_line()),
            worker_id,
            shuffle_server_uri: None,
            accumulator_deltas: vec![],
            cached_partitions: vec![],
            held_state_ids: vec![],
        }
    }

    /// Attach accumulator deltas to a successful result (called by NativeBackend).
    pub fn with_accumulator_deltas(mut self, deltas: Vec<(usize, Vec<u8>)>) -> Self {
        self.accumulator_deltas = deltas;
        self
    }

    /// Attach the partitions this task cached on its worker (called by NativeBackend).
    pub fn with_cached_partitions(mut self, cached: Vec<(usize, usize)>) -> Self {
        self.cached_partitions = cached;
        self
    }

    /// Attach the state shard IDs merged on this worker (called by NativeBackend for
    /// `MergeState` steps). The driver uses these to build `state_locs` for affinity routing.
    pub fn with_held_state_ids(mut self, ids: Vec<u64>) -> Self {
        self.held_state_ids = ids;
        self
    }
}
