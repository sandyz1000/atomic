//! Reduce-side shuffle handlers: the worker half of [`EngineAction::ShuffleReduce`].
//!
//! `register_shuffle_map!(K, V)` submits the handlers next to the shuffle-map one, under the
//! shuffle's dispatch key plus a suffix: [`MERGE_SUFFIX`], [`GROUP_SUFFIX`],
//! [`PASSTHROUGH_SUFFIX`] and [`KEYS_SUFFIX`]. `register_sort_shuffle_map!(K, V)` adds
//! [`SORT_SUFFIX`], and `register_join!(K, V, W)` the two-input handler of [`super::join`].
//! They are ordinary [`TaskEntry`]s in [`TASK_REGISTRY`], so they take part in the registry
//! fingerprint and dispatch through the same `TaskHandlerFn` ABI as every other registered
//! task.
//!
//! Reduce task `r` runs on whichever process executes the envelope: it fetches bucket `r`
//! of every map output, applies the reduce selected by [`ReduceKind`], and returns the
//! encoded rows. Map output locations arrive in the step payload, resolved by the scheduler
//! at dispatch time. An empty location list means the process is the driver of a local
//! context and reads its own tracker.
//!
//! A map output that cannot be read fails the task with a [`FetchFailedInfo`] line; the
//! scheduler reruns that map task and then this one.
//!
//! [`EngineAction::ShuffleReduce`]: atomic_data::distributed::EngineAction::ShuffleReduce
//! [`FetchFailedInfo`]: atomic_data::distributed::FetchFailedInfo

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use atomic_data::distributed::{
    FetchFailedInfo, ReduceInput, ReduceKind, ShuffleReducePayload, TaskAction, WireDecode,
    WireEncode, WireUsize,
};
use atomic_data::shuffle::error::ShuffleError;
use atomic_data::shuffle::fetcher::ShuffleFetcher;
use atomic_data::shuffle::reduce_partitions_of;

use crate::registry::TASK_REGISTRY;
use crate::task_traits::{OrdShuffleKey, ShuffleKey, ShuffleValue};

/// Suffix of the dispatch key of the merge reduce handler.
pub const MERGE_SUFFIX: &str = "::reduce_merge";
/// Suffix of the dispatch key of the group reduce handler.
pub const GROUP_SUFFIX: &str = "::reduce_group";
/// Suffix of the dispatch key of the passthrough reduce handler.
pub const PASSTHROUGH_SUFFIX: &str = "::reduce_passthrough";
/// Suffix of the dispatch key of the sort reduce handler.
pub const SORT_SUFFIX: &str = "::reduce_sort";
/// Suffix of the dispatch key of the distinct-keys reduce handler.
pub const KEYS_SUFFIX: &str = "::reduce_keys";
/// Suffix of the dispatch key of the sort sampling handler.
pub const SAMPLE_SUFFIX: &str = "::sort_sample";
/// Suffix of the dispatch key of the step that pairs each element with `()`.
pub const KEY_UNIT_SUFFIX: &str = "::key_unit";
/// Suffix of the dispatch key of the per-partition element counting step.
pub const COUNT_KEYS_SUFFIX: &str = "::count_keys";

/// Per-invocation reduce coordinates, packed by `NativeDispatcher` into the handler's
/// `payload` from the `ShuffleReduce` step and the task's `partition_id` (which is not part
/// of `TaskHandlerFn`'s signature).
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ShuffleReduceCtx {
    #[rkyv(with = WireUsize)]
    pub shuffle_id: usize,
    #[rkyv(with = WireUsize)]
    pub reduce_partition: usize,
    pub spec: ShuffleReducePayload,
}

impl ShuffleReduceCtx {
    /// The shuffle the step names.
    pub(crate) fn primary(&self) -> InputView<'_> {
        InputView {
            shuffle_id: self.shuffle_id,
            num_reduce_partitions: self.spec.num_reduce_partitions,
            coalesced_partitions: self.spec.coalesced_partitions,
            locations: &self.spec.locations,
        }
    }

    /// The `index`-th additional shuffle the step reads.
    pub(crate) fn other(&self, index: usize) -> Option<InputView<'_>> {
        self.spec.others.get(index).map(InputView::from)
    }
}

/// The part of a reduce payload that locates one shuffle's map outputs.
pub(crate) struct InputView<'a> {
    shuffle_id: usize,
    num_reduce_partitions: usize,
    coalesced_partitions: Option<usize>,
    locations: &'a [Option<String>],
}

impl<'a> From<&'a ReduceInput> for InputView<'a> {
    fn from(input: &'a ReduceInput) -> Self {
        Self {
            shuffle_id: input.shuffle_id,
            num_reduce_partitions: input.num_reduce_partitions,
            coalesced_partitions: input.coalesced_partitions,
            locations: &input.locations,
        }
    }
}

/// The reduce partition a task reads. The source bytes of a reduce task are its partition
/// number (eight little-endian bytes), so an action that dispatches only some partitions, or
/// renumbers them, still reads the right buckets; the task's own `partition_id` is the
/// fallback for an empty source.
pub(crate) fn decode_ctx(payload: &[u8], source: &[u8]) -> Result<ShuffleReduceCtx, String> {
    let mut ctx = ShuffleReduceCtx::decode_wire(payload)
        .map_err(|e| format!("shuffle reduce ctx decode: {e}"))?;
    if let Ok(bytes) = <[u8; 8]>::try_from(source) {
        ctx.reduce_partition = u64::from_le_bytes(bytes) as usize;
    }
    Ok(ctx)
}

fn fetch_error(error: ShuffleError) -> String {
    match error {
        ShuffleError::FetchFailed {
            shuffle_id,
            map_id,
            server_uri,
        } => FetchFailedInfo {
            shuffle_id,
            map_id,
            server_uri,
        }
        .to_line(),
        other => format!("shuffle reduce fetch: {other}"),
    }
}

/// Every run of every original reduce partition that reduce task `reduce_partition` covers
/// in `input`.
pub(crate) fn fetch_runs<K, V>(
    reduce_partition: usize,
    input: &InputView<'_>,
) -> Result<Vec<Vec<(K, V)>>, String>
where
    K: ShuffleKey,
    V: ShuffleValue,
{
    let mut runs = Vec::new();
    for reduce_id in reduce_partitions_of(
        reduce_partition,
        input.num_reduce_partitions,
        input.coalesced_partitions,
    ) {
        let shuffle_id = input.shuffle_id;
        let fetched = if input.locations.is_empty() {
            let tracker = atomic_data::env::get_map_output_tracker()
                .ok_or_else(|| "shuffle reduce: no map output tracker".to_string())?;
            crate::env::Env::block_on_shuffle_rt(async move {
                ShuffleFetcher::new(tracker)
                    .fetch_runs::<K, V>(shuffle_id, reduce_id)
                    .await
            })
        } else {
            let locations = input.locations.to_vec();
            crate::env::Env::block_on_shuffle_rt(async move {
                ShuffleFetcher::fetch_runs_at::<K, V>(shuffle_id, reduce_id, locations).await
            })
        };
        runs.extend(fetched.map_err(fetch_error)?);
    }
    Ok(runs)
}

/// Group pairs by key, keeping first-seen key order so output is deterministic for a given
/// fetch order.
pub(crate) fn group<K, V>(runs: Vec<Vec<(K, V)>>) -> Vec<(K, Vec<V>)>
where
    K: Clone + Eq + Hash,
{
    let mut order: Vec<(K, Vec<V>)> = Vec::new();
    let mut index: HashMap<K, usize> = HashMap::new();
    for (k, v) in runs.into_iter().flatten() {
        match index.get(&k) {
            Some(&i) => order[i].1.push(v),
            None => {
                index.insert(k.clone(), order.len());
                order.push((k, vec![v]));
            }
        }
    }
    order
}

/// `TaskHandlerFn` for [`ReduceKind::Merge`]: each key's values fold to one `V` through the
/// registered binary task's `Reduce`. Registered by `register_shuffle_map!(K, V)`.
pub fn reduce_merge_handler<K, V>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey + Eq,
    V: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    let ReduceKind::Merge { merge_task, zero } = &ctx.spec.kind else {
        return Err("reduce_merge_handler: step does not carry a merge reduce".to_string());
    };
    let merge = TASK_REGISTRY
        .get(merge_task.as_str())
        .ok_or_else(|| format!("reduce_merge_handler: merge task '{merge_task}' not registered"))?;
    let zero = zero
        .as_deref()
        .map(V::decode_wire)
        .transpose()
        .map_err(|e| format!("reduce_merge_handler: decode zero: {e}"))?;

    let mut out: Vec<(K, V)> = Vec::new();
    for (key, mut values) in group(fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?) {
        if let Some(zero) = &zero {
            values.insert(0, zero.clone());
        }
        let encoded = values
            .encode_wire()
            .map_err(|e| format!("reduce_merge_handler: encode group: {e}"))?;
        let merged = merge.call(&TaskAction::Reduce, &[], &encoded)?;
        let value = V::decode_wire(&merged)
            .map_err(|e| format!("reduce_merge_handler: decode merged value: {e}"))?;
        out.push((key, value));
    }
    out.encode_wire()
        .map_err(|e| format!("reduce_merge_handler: encode output: {e}"))
}

/// `TaskHandlerFn` for [`ReduceKind::Group`]: each key's values gather into a `Vec<V>`.
/// Registered by `register_shuffle_map!(K, V)`.
pub fn reduce_group_handler<K, V>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey + Eq,
    V: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    if !matches!(ctx.spec.kind, ReduceKind::Group) {
        return Err("reduce_group_handler: step does not carry a group reduce".to_string());
    }
    group(fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?)
        .encode_wire()
        .map_err(|e| format!("reduce_group_handler: encode output: {e}"))
}

/// `TaskHandlerFn` for [`ReduceKind::Passthrough`]: every fetched row, unchanged.
/// Registered by `register_shuffle_map!(K, V)`.
pub fn reduce_passthrough_handler<K, V>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey,
    V: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    if !matches!(ctx.spec.kind, ReduceKind::Passthrough) {
        return Err("reduce_passthrough_handler: step does not carry a passthrough".to_string());
    }
    let rows: Vec<(K, V)> = fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?
        .into_iter()
        .flatten()
        .collect();
    rows.encode_wire()
        .map_err(|e| format!("reduce_passthrough_handler: encode output: {e}"))
}

/// `TaskHandlerFn` for [`ReduceKind::Sort`]: the fetched rows in key order. Registered by
/// `register_sort_shuffle_map!(K, V)`.
pub fn reduce_sort_handler<K, V>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: OrdShuffleKey,
    V: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    let ReduceKind::Sort {
        ascending,
        values_only,
    } = ctx.spec.kind
    else {
        return Err("reduce_sort_handler: step does not carry a sort".to_string());
    };
    let mut rows: Vec<(K, V)> = fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?
        .into_iter()
        .flatten()
        .collect();
    if ascending {
        rows.sort_by(|a, b| a.0.cmp(&b.0));
    } else {
        rows.sort_by(|a, b| b.0.cmp(&a.0));
    }
    let encoded = if values_only {
        rows.into_iter()
            .map(|(_, v)| v)
            .collect::<Vec<V>>()
            .encode_wire()
    } else {
        rows.encode_wire()
    };
    encoded.map_err(|e| format!("reduce_sort_handler: encode output: {e}"))
}

/// `TaskHandlerFn` of the step that pairs every element with `()`: the keying step of
/// `distinct`, `subtract` and `intersection`. Runs as a whole-partition task over `K`.
/// Registered by `register_shuffle_map!(K, ())`.
pub fn key_unit_handler<K>(
    _action: &TaskAction,
    _payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey,
{
    Vec::<K>::decode_wire(data)
        .map_err(|e| format!("key_unit_handler: decode input: {e}"))?
        .into_iter()
        .map(|k| (k, ()))
        .collect::<Vec<(K, ())>>()
        .encode_wire()
        .map_err(|e| format!("key_unit_handler: encode output: {e}"))
}

/// `TaskHandlerFn` of the counting step of `count_by_value`: a whole-partition task from `K`
/// rows to `(K, count)` rows, one per distinct element. Registered by
/// `register_shuffle_map!(K, ())`.
pub fn count_keys_handler<K>(
    _action: &TaskAction,
    _payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey + Eq,
{
    let rows = Vec::<K>::decode_wire(data)
        .map_err(|e| format!("count_keys_handler: decode input: {e}"))?;
    let mut order: Vec<(K, u64)> = Vec::new();
    let mut index: HashMap<K, usize> = HashMap::new();
    for key in rows {
        match index.get(&key) {
            Some(&i) => order[i].1 += 1,
            None => {
                index.insert(key.clone(), order.len());
                order.push((key, 1));
            }
        }
    }
    order
        .encode_wire()
        .map_err(|e| format!("count_keys_handler: encode output: {e}"))
}

/// Keys each map partition contributes to the bounds of a range-partitioned sort.
pub const SORT_SAMPLE_PER_PARTITION: usize = 20;

/// `TaskHandlerFn` for the sampling step of a sort: runs as a whole-partition task over
/// `(K, V)` rows and returns the first [`SORT_SAMPLE_PER_PARTITION`] keys. Registered by
/// `register_sort_shuffle_map!(K, V)`.
pub fn sort_sample_handler<K, V>(
    _action: &TaskAction,
    _payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey,
    V: ShuffleValue,
{
    let rows = Vec::<(K, V)>::decode_wire(data)
        .map_err(|e| format!("sort_sample_handler: decode input: {e}"))?;
    rows.into_iter()
        .take(SORT_SAMPLE_PER_PARTITION)
        .map(|(k, _)| k)
        .collect::<Vec<K>>()
        .encode_wire()
        .map_err(|e| format!("sort_sample_handler: encode output: {e}"))
}

/// `TaskHandlerFn` for [`ReduceKind::Keys`]: each distinct key once, in first-seen order.
/// Registered by `register_shuffle_map!(K, V)`.
pub fn reduce_keys_handler<K, V>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey + Eq,
    V: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    if !matches!(ctx.spec.kind, ReduceKind::Keys) {
        return Err("reduce_keys_handler: step does not carry a keys reduce".to_string());
    }
    let mut seen: HashSet<K> = HashSet::new();
    let mut keys: Vec<K> = Vec::new();
    for (key, _) in fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?
        .into_iter()
        .flatten()
    {
        if seen.insert(key.clone()) {
            keys.push(key);
        }
    }
    keys.encode_wire()
        .map_err(|e| format!("reduce_keys_handler: encode output: {e}"))
}
