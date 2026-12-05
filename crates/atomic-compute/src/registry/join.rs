//! Two-input reduce handler: the worker half of cogroup, the joins built on it, and the set
//! operations that compare two keyed sides.
//!
//! `register_join!(K, V, W)` submits [`reduce_join_handler`] under a key derived from the
//! three types and records it in [`JOIN_KEY_REGISTRY`] by `TypeId`, the same pairing
//! `register_shuffle_map!` uses for a single shuffle. A reduce task fetches its bucket of
//! the left shuffle `(K, V)` and of the right shuffle `(K, W)` through its own
//! `ShuffleFetcher`, groups both by key and writes the rows of the [`JoinKind`] the step
//! carries. Both shuffles use the same hash partitioner, so equal keys meet in one task.

use std::any::TypeId;
use std::collections::HashMap;
use std::hash::Hash;

use atomic_data::distributed::{JoinKind, ReduceKind, TaskAction, WireEncode};
use once_cell::sync::Lazy;

use crate::registry::reduce::{decode_ctx, fetch_runs, group};
use crate::task_traits::{ShuffleKey, ShuffleValue};

/// Maps `TypeId::of::<(K, V, W)>()` to the dispatch key of its join handler, so the driver
/// can tell whether this binary can run a join of those types on workers.
pub struct JoinKeyEntry {
    pub type_id: fn() -> TypeId,
    /// The `TASK_REGISTRY` key of the handler.
    pub key: &'static str,
}

inventory::collect!(JoinKeyEntry);

/// Global map from a join `TypeId` to its handler key.
pub static JOIN_KEY_REGISTRY: Lazy<HashMap<TypeId, &'static str>> = Lazy::new(|| {
    inventory::iter::<JoinKeyEntry>
        .into_iter()
        .map(|entry| ((entry.type_id)(), entry.key))
        .collect()
});

/// The dispatch key of the join handler for `(K, V, W)`, when the binary registered one.
pub fn join_handler_registered(type_id: TypeId) -> Option<&'static str> {
    JOIN_KEY_REGISTRY.get(&type_id).copied()
}

/// Both sides' values under one key, in first-seen key order: left keys first, then keys that
/// only the right side holds.
fn align<K, V, W>(left: Vec<(K, Vec<V>)>, right: Vec<(K, Vec<W>)>) -> Vec<(K, Vec<V>, Vec<W>)>
where
    K: Clone + Eq + Hash,
{
    let mut index: HashMap<K, usize> = HashMap::new();
    let mut rows: Vec<(K, Vec<V>, Vec<W>)> = Vec::with_capacity(left.len());
    for (key, values) in left {
        index.insert(key.clone(), rows.len());
        rows.push((key, values, Vec::new()));
    }
    for (key, values) in right {
        match index.get(&key) {
            Some(&i) => rows[i].2 = values,
            None => rows.push((key, Vec::new(), values)),
        }
    }
    rows
}

/// One row of a full outer join: a key with a value from each side that has one.
type FullOuterRow<K, V, W> = (K, (Option<V>, Option<W>));

fn encode<T: WireEncode>(rows: T) -> Result<Vec<u8>, String> {
    rows.encode_wire()
        .map_err(|e| format!("reduce_join_handler: encode output: {e}"))
}

/// `TaskHandlerFn` for [`ReduceKind::Join`]. Registered by `register_join!(K, V, W)`.
///
/// The step names the left shuffle; the right one is its first extra input.
pub fn reduce_join_handler<K, V, W>(
    _action: &TaskAction,
    payload: &[u8],
    data: &[u8],
) -> Result<Vec<u8>, String>
where
    K: ShuffleKey + Eq,
    V: ShuffleValue,
    W: ShuffleValue,
{
    let ctx = decode_ctx(payload, data)?;
    let ReduceKind::Join(kind) = ctx.spec.kind else {
        return Err("reduce_join_handler: step does not carry a join".to_string());
    };
    let right = ctx
        .other(0)
        .ok_or_else(|| "reduce_join_handler: step has no right input".to_string())?;
    let left = group(fetch_runs::<K, V>(ctx.reduce_partition, &ctx.primary())?);
    let right = group(fetch_runs::<K, W>(ctx.reduce_partition, &right)?);
    let rows = align(left, right);

    match kind {
        JoinKind::CoGroup => encode(rows),
        JoinKind::Inner => encode(
            rows.into_iter()
                .flat_map(|(k, vs, ws)| {
                    vs.into_iter().flat_map(move |v| {
                        let k = k.clone();
                        ws.clone()
                            .into_iter()
                            .map(move |w| (k.clone(), (v.clone(), w)))
                    })
                })
                .collect::<Vec<(K, (V, W))>>(),
        ),
        JoinKind::LeftOuter => encode(
            rows.into_iter()
                .flat_map(|(k, vs, ws)| {
                    let mut out: Vec<(K, (V, Option<W>))> = Vec::new();
                    for v in vs {
                        if ws.is_empty() {
                            out.push((k.clone(), (v, None)));
                        } else {
                            out.extend(
                                ws.iter().map(|w| (k.clone(), (v.clone(), Some(w.clone())))),
                            );
                        }
                    }
                    out
                })
                .collect::<Vec<_>>(),
        ),
        JoinKind::RightOuter => encode(
            rows.into_iter()
                .flat_map(|(k, vs, ws)| {
                    let mut out: Vec<(K, (Option<V>, W))> = Vec::new();
                    for w in ws {
                        if vs.is_empty() {
                            out.push((k.clone(), (None, w)));
                        } else {
                            out.extend(
                                vs.iter().map(|v| (k.clone(), (Some(v.clone()), w.clone()))),
                            );
                        }
                    }
                    out
                })
                .collect::<Vec<_>>(),
        ),
        JoinKind::FullOuter => encode(
            rows.into_iter()
                .flat_map(|(k, vs, ws)| {
                    let mut out: Vec<FullOuterRow<K, V, W>> = Vec::new();
                    match (vs.is_empty(), ws.is_empty()) {
                        (true, false) => {
                            out.extend(ws.into_iter().map(|w| (k.clone(), (None, Some(w)))));
                        }
                        (false, true) => {
                            out.extend(vs.into_iter().map(|v| (k.clone(), (Some(v), None))));
                        }
                        _ => {
                            for v in &vs {
                                out.extend(
                                    ws.iter()
                                        .map(|w| (k.clone(), (Some(v.clone()), Some(w.clone())))),
                                );
                            }
                        }
                    }
                    out
                })
                .collect::<Vec<_>>(),
        ),
        JoinKind::SubtractRows => encode(
            rows.into_iter()
                .filter(|(_, _, ws)| ws.is_empty())
                .flat_map(|(k, vs, _)| vs.into_iter().map(move |v| (k.clone(), v)))
                .collect::<Vec<(K, V)>>(),
        ),
        JoinKind::SubtractKeys => encode(
            rows.into_iter()
                .filter(|(_, _, ws)| ws.is_empty())
                .flat_map(|(k, vs, _)| vs.into_iter().map(move |_| k.clone()))
                .collect::<Vec<K>>(),
        ),
        JoinKind::IntersectKeys => encode(
            rows.into_iter()
                .filter(|(_, vs, ws)| !vs.is_empty() && !ws.is_empty())
                .flat_map(|(k, vs, _)| vs.into_iter().map(move |_| k.clone()))
                .collect::<Vec<K>>(),
        ),
    }
}
