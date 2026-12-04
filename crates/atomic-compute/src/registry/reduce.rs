//! Reduce-side shuffle handlers: the worker half of [`EngineAction::ShuffleReduce`].
//!
//! `register_shuffle_map!(K, V)` submits two handlers next to the shuffle-map one, under the
//! shuffle's dispatch key plus [`MERGE_SUFFIX`] and [`GROUP_SUFFIX`]. They are ordinary
//! [`TaskEntry`]s in [`TASK_REGISTRY`], so they take part in the registry fingerprint and
//! dispatch through the same `TaskHandlerFn` ABI as every other registered task.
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

use std::collections::HashMap;
use std::hash::Hash;

use atomic_data::distributed::{
    FetchFailedInfo, ReduceKind, ShuffleReducePayload, TaskAction, WireDecode, WireEncode,
    WireUsize,
};
use atomic_data::shuffle::error::ShuffleError;
use atomic_data::shuffle::fetcher::ShuffleFetcher;
use atomic_data::shuffle::reduce_partitions_of;

use crate::registry::TASK_REGISTRY;
use crate::task_traits::ShuffleKey;

/// Suffix of the dispatch key of the merge reduce handler.
pub const MERGE_SUFFIX: &str = "::reduce_merge";
/// Suffix of the dispatch key of the group reduce handler.
pub const GROUP_SUFFIX: &str = "::reduce_group";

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

/// The reduce partition a task reads. The source bytes of a reduce task are its partition
/// number (eight little-endian bytes), so an action that dispatches only some partitions, or
/// renumbers them, still reads the right buckets; the task's own `partition_id` is the
/// fallback for an empty source.
fn decode_ctx(payload: &[u8], source: &[u8]) -> Result<ShuffleReduceCtx, String> {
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

/// Every run of every original reduce partition this task covers.
fn fetch_runs<K, V>(ctx: &ShuffleReduceCtx) -> Result<Vec<Vec<(K, V)>>, String>
where
    K: ShuffleKey,
    V: crate::task_traits::ShuffleValue,
{
    let spec = &ctx.spec;
    let mut runs = Vec::new();
    for reduce_id in reduce_partitions_of(
        ctx.reduce_partition,
        spec.num_reduce_partitions,
        spec.coalesced_partitions,
    ) {
        let shuffle_id = ctx.shuffle_id;
        let locations = spec.locations.clone();
        let fetched = if locations.is_empty() {
            let tracker = atomic_data::env::get_map_output_tracker()
                .ok_or_else(|| "shuffle reduce: no map output tracker".to_string())?;
            crate::env::Env::block_on_shuffle_rt(async move {
                ShuffleFetcher::new(tracker)
                    .fetch_runs::<K, V>(shuffle_id, reduce_id)
                    .await
            })
        } else {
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
fn group<K, V>(runs: Vec<Vec<(K, V)>>) -> Vec<(K, Vec<V>)>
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
    V: crate::task_traits::ShuffleValue,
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
    for (key, mut values) in group(fetch_runs::<K, V>(&ctx)?) {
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
    V: crate::task_traits::ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    if !matches!(ctx.spec.kind, ReduceKind::Group) {
        return Err("reduce_group_handler: step does not carry a group reduce".to_string());
    }
    group(fetch_runs::<K, V>(&ctx)?)
        .encode_wire()
        .map_err(|e| format!("reduce_group_handler: encode output: {e}"))
}
