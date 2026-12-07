//! Binding parity: every public `TypedRdd` method must appear on the Python and JavaScript
//! RDD surfaces, or be named in an explicit exclusion list below.
//!
//! The method lists come from the source files (public `fn` names), so the test needs no built
//! extension. A new `TypedRdd` method that is bound nowhere fails here until it is either bound
//! or excluded with a reason; an exclusion that has since been bound fails too, so the list
//! cannot go stale.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;
use std::path::PathBuf;

/// `TypedRdd` methods that are Rust-only by design. Each group says why.
const EXCLUDED: &[&str] = &[
    // The `_task` family takes compiled `#[task]` values; the bindings ship closures instead
    // (cloudpickle / function source) through `map`, `filter`, `reduce`, ...
    "map_task",
    "filter_task",
    "flat_map_task",
    "fold_task",
    "reduce_task",
    "for_each_task",
    "key_by_task",
    "map_values_task",
    "flat_map_values_task",
    "map_partitions_task",
    "aggregate_task",
    "aggregate_by_key_task",
    "fold_by_key_task",
    "reduce_by_key_task",
    "sort_by_task",
    // Plumbing public for the macros and sibling modules, not API.
    "new",
    "inner",
    "into_rdd",
    "map_rdd",
    "failed_rdd",
    "combine_by_key_with",
    "resolve_pipeline",
    "dispatch_with_step",
    "collect_with",
    "combine_by_key_partitioned",
    "reduce_partitions",
    "reduce_by_key_local",
    "map_partitions_to_pair",
    // Plumbing shared by the shuffle and set-operation builders, `pub(super)` or
    // `pub(crate)`, not API.
    "cogroup_sides",
    "joined_on_workers",
    "reduced_on_workers",
    "registered_set_step",
    "shuffle_by",
    "sort_shuffle",
    "stage",
    "staged_shuffle_input",
    "subtract_by_key_shuffle",
];

/// Known gaps: they need compiled partitioners, partition indexes, lineage or cache state
/// that the dynamic bindings do not carry. Not bound for the beta; listed as unsupported in
/// the API docs.
const UNSUPPORTED: &[&str] = &[
    "partition_by",
    "partition_by_named",
    "repartition_and_sort",
    "map_partitions_with_index",
    "cogroup_shuffle",
    "join_local",
    "left_outer_join_local",
    "count_approx",
    "count_approx_distinct_sd",
    "to_local_iterator",
    "collect_partitions",
    "is_cached",
    "persist_with_disk",
    "to_debug_string",
    "repartition_shuffle",
];

fn crate_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(name)
}

fn public_fns(dir: PathBuf) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut stack = vec![dir];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap_or_else(|e| panic!("{}: {e}", d.display())) {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                for line in text.lines() {
                    let line = line.trim_start();
                    let Some(rest) = line.strip_prefix("pub") else {
                        continue;
                    };
                    let rest = match rest.strip_prefix('(') {
                        Some(restricted) => restricted.split_once(')').map_or("", |(_, r)| r),
                        None => rest,
                    };
                    if let Some(sig) = rest.trim_start().strip_prefix("fn ") {
                        let name: String = sig
                            .chars()
                            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                            .collect();
                        found.insert(name);
                    }
                }
            }
        }
    }
    found
}

fn surfaces() -> (BTreeSet<String>, BTreeSet<String>, BTreeSet<String>) {
    (
        public_fns(crate_dir("atomic-compute").join("src/rdd/typed")),
        public_fns(crate_dir("atomic-py").join("src/rdd")),
        public_fns(crate_dir("atomic-js").join("src/rdd")),
    )
}

#[test]
fn test_surface_parity() {
    let (typed, py, js) = surfaces();
    let excluded: BTreeSet<&str> = EXCLUDED.iter().chain(UNSUPPORTED).copied().collect();
    for (name, surface) in [("Python", &py), ("JavaScript", &js)] {
        let missing: Vec<&String> = typed
            .iter()
            .filter(|m| !surface.contains(*m) && !excluded.contains(m.as_str()))
            .collect();
        assert!(
            missing.is_empty(),
            "TypedRdd methods missing from the {name} binding and not excluded: {missing:?}"
        );
    }
}

#[test]
fn test_exclusions_current() {
    let (typed, py, js) = surfaces();
    for method in EXCLUDED.iter().chain(UNSUPPORTED) {
        assert!(
            typed.contains(*method),
            "excluded method `{method}` no longer exists on TypedRdd; remove it from the list"
        );
    }
    for method in UNSUPPORTED {
        assert!(
            !(py.contains(*method) && js.contains(*method)),
            "`{method}` is now bound in both bindings; remove it from UNSUPPORTED"
        );
    }
}

#[test]
fn test_bound_pair() {
    let (_, py, js) = surfaces();
    for method in ["group_by_key_n", "sort_by_key_range"] {
        assert!(py.contains(method), "Python is missing {method}");
        assert!(js.contains(method), "JavaScript is missing {method}");
    }
}
