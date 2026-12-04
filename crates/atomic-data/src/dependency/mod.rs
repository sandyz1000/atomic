//! RDD dependency edges. The narrow/shuffle lineage model (`DependencyType`,
//! `Dependency`) lives here; the shuffle-dependency subsystem lives in [`shuffle`]
//! and is re-exported so callers keep using `dependency::ShuffleDependency` etc.

use std::sync::Arc;

use crate::rdd::RddBase;
use crate::split::CoalescedRddSplit;

mod shuffle;
pub use shuffle::*;

/// Type of dependency between RDDs
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DependencyType {
    /// Narrow dependency where each partition depends on a known subset of parent partitions
    Narrow,
    /// Shuffle dependency where data needs to be redistributed across partitions
    Shuffle,
}

/// Dependency between RDDs
#[derive(Clone)]
pub enum Dependency {
    /// One-to-one narrow dependency where each partition depends on exactly one parent partition
    OneToOne {
        rdd_base: Arc<dyn RddBase>,
    },
    /// Range narrow dependency between ranges of partitions in parent and child RDDs
    Range {
        rdd_base: Arc<dyn RddBase>,
        /// the start of the range in the parent RDD
        in_start: usize,
        /// the start of the range in the child RDD
        out_start: usize,
        /// the length of the range
        length: usize,
    },

    CoalescedSplitDep {
        /// The RDD that this coalesced split depends on.
        /// This is a reference to the base RDD in the dependency graph.
        rdd: Arc<dyn RddBase>,
        /// The previous RDD in the transformation chain.
        /// Used to track the lineage of transformations leading to this coalesced split.
        prev: Arc<dyn RddBase>,
    },
    Shuffle(Arc<ShuffleDependency>),
}

impl Dependency {
    pub fn new_one_to_one(rdd_base: Arc<dyn RddBase>) -> Self {
        Dependency::OneToOne { rdd_base }
    }

    pub fn new_range(
        rdd_base: Arc<dyn RddBase>,
        in_start: usize,
        out_start: usize,
        length: usize,
    ) -> Self {
        Dependency::Range {
            rdd_base,
            in_start,
            out_start,
            length,
        }
    }

    pub fn get_parents(&self, partition_id: usize) -> Vec<usize> {
        match self {
            Dependency::OneToOne { .. } => vec![partition_id],
            Dependency::Range {
                in_start,
                out_start,
                length,
                ..
            } => {
                if partition_id >= *out_start && partition_id < out_start + length {
                    vec![(partition_id - out_start) + in_start]
                } else {
                    Vec::new()
                }
            }
            Dependency::Shuffle(_) => Vec::new(),
            Dependency::CoalescedSplitDep { rdd, .. } => rdd
                .splits()
                .into_iter()
                .enumerate()
                .find(|(i, _)| i == &partition_id)
                .and_then(|(_, p)| CoalescedRddSplit::downcasting(p).ok())
                .map(|split| split.parent_indices)
                .unwrap_or_default(),
        }
    }

    pub fn get_rdd_base(&self) -> Arc<dyn RddBase> {
        match self {
            Dependency::OneToOne { rdd_base } => rdd_base.clone(),
            Dependency::Range { rdd_base, .. } => rdd_base.clone(),
            Dependency::Shuffle(dep) => dep.get_rdd_base(),
            Dependency::CoalescedSplitDep { rdd: _, prev } => prev.clone(),
        }
    }

    pub fn is_shuffle(&self) -> bool {
        matches!(self, Dependency::Shuffle(_))
    }

    pub fn dependency_type(&self) -> DependencyType {
        match self {
            Dependency::OneToOne { .. }
            | Dependency::Range { .. }
            | Dependency::CoalescedSplitDep { .. } => DependencyType::Narrow,
            Dependency::Shuffle(_) => DependencyType::Shuffle,
        }
    }

    pub fn get_shuffle_id(&self) -> Option<usize> {
        match self {
            Dependency::Shuffle(dep) => Some(dep.get_shuffle_id()),
            _ => None,
        }
    }

    pub fn get_shuffle_dep(&self) -> Option<&ShuffleDependency> {
        match self {
            Dependency::Shuffle(dep) => Some(dep),
            _ => None,
        }
    }
}

/// Every reduce-side [`ShuffleDependency`] reachable from `rdd` through narrow
/// (`OneToOne`/`Range`/`CoalescedSplitDep`) dependencies, stopping at each shuffle boundary —
/// a shuffle's own input is the map side, resolved separately, so we never recurse past one.
///
/// An un-staged reduce needs this to find shuffles sitting one or more narrow hops upstream
/// (e.g. `reduce_by_key().values()`); a direct `get_dependencies` scan sees only depth-0 deps
/// and misses them, leaving the shuffle-map undispatched and the reduce-side fetch to hang.
/// Mirrors the narrow-vs-shuffle traversal `StagePlanner::visit_missing_parent` already uses.
pub fn reduce_side_shuffles(rdd: &Arc<dyn RddBase>) -> Vec<Arc<ShuffleDependency>> {
    let mut out = Vec::new();
    let mut visited = std::collections::HashSet::new();
    collect_reduce_side_shuffles(rdd, &mut out, &mut visited);
    out
}

fn collect_reduce_side_shuffles(
    rdd: &Arc<dyn RddBase>,
    out: &mut Vec<Arc<ShuffleDependency>>,
    visited: &mut std::collections::HashSet<usize>,
) {
    if !visited.insert(rdd.get_rdd_id()) {
        return;
    }
    for dep in rdd.get_dependencies() {
        match dep {
            Dependency::Shuffle(shuf) => out.push(shuf),
            Dependency::OneToOne { rdd_base } | Dependency::Range { rdd_base, .. } => {
                collect_reduce_side_shuffles(&rdd_base, out, visited)
            }
            // The coalesced RDD's own `rdd` is the RDD itself; its input is `prev`.
            Dependency::CoalescedSplitDep { prev, .. } => {
                collect_reduce_side_shuffles(&prev, out, visited)
            }
        }
    }
}

/// Every [`ShuffleDependency`] reachable from `rdd`, including ancestors behind other
/// shuffle boundaries, collected post-order so innermost/map-side shuffles come first.
///
/// Unlike [`reduce_side_shuffles`], this recurses past each `ShuffleDependency` into its
/// own map-side RDD, discovering chained shuffles (e.g. `by_dst.join` in graph `triplets`).
/// Consumers registering in iteration order see each ancestor's map outputs before the
/// shuffle that reads them.
pub fn ancestor_shuffles(rdd: &Arc<dyn RddBase>) -> Vec<Arc<ShuffleDependency>> {
    let mut out = Vec::new();
    let mut visited = std::collections::HashSet::new();
    collect_ancestor_shuffles(rdd, &mut out, &mut visited);
    out
}

fn collect_ancestor_shuffles(
    rdd: &Arc<dyn RddBase>,
    out: &mut Vec<Arc<ShuffleDependency>>,
    visited: &mut std::collections::HashSet<usize>,
) {
    if !visited.insert(rdd.get_rdd_id()) {
        return;
    }
    for dep in rdd.get_dependencies() {
        match dep {
            Dependency::Shuffle(shuf) => {
                // Recurse past this shuffle into its own map-side input before emitting
                // it (post-order), so ancestors are registered before the shuffle that
                // reads them.
                collect_ancestor_shuffles(&shuf.get_rdd_base(), out, visited);
                out.push(shuf.clone());
            }
            Dependency::OneToOne { rdd_base } | Dependency::Range { rdd_base, .. } => {
                collect_ancestor_shuffles(&rdd_base, out, visited)
            }
            Dependency::CoalescedSplitDep { prev, .. } => {
                collect_ancestor_shuffles(&prev, out, visited)
            }
        }
    }
}

/// Ids of the shuffles that feed an RDD with more than one input (a co-group, join, zip or
/// union), found anywhere in the lineage of `root`.
///
/// Adaptive coalescing sizes a shuffle on its own bytes, so two shuffles read by one RDD
/// can end up with different partition counts, while such an RDD pairs its inputs by
/// partition index. Those shuffles must keep the partition count the map side wrote.
pub fn shuffles_with_siblings(root: &Arc<dyn RddBase>) -> std::collections::HashSet<usize> {
    let mut found = std::collections::HashSet::new();
    let mut visited = std::collections::HashSet::new();
    collect_sibling_shuffles(root, &mut found, &mut visited);
    found
}

fn collect_sibling_shuffles(
    rdd: &Arc<dyn RddBase>,
    found: &mut std::collections::HashSet<usize>,
    visited: &mut std::collections::HashSet<usize>,
) {
    if !visited.insert(rdd.get_rdd_id()) {
        return;
    }
    let dependencies = rdd.get_dependencies();
    if dependencies.len() > 1 {
        for dependency in &dependencies {
            match dependency {
                Dependency::Shuffle(shuffle) => {
                    found.insert(shuffle.get_shuffle_id());
                }
                other => {
                    // The input may be a shuffled RDD itself, or sit narrow hops above one.
                    let input = other.get_rdd_base();
                    found.extend(
                        reduce_side_shuffles(&input)
                            .iter()
                            .map(|shuffle| shuffle.get_shuffle_id()),
                    );
                }
            }
        }
    }
    for dependency in dependencies {
        collect_sibling_shuffles(&dependency.get_rdd_base(), found, visited);
    }
}
