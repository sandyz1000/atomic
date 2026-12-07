use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::Type;
use syn::parse_macro_input;

use super::KvPair;

/// The reduce-side handlers for `(K, V)`: merge, group, passthrough and distinct keys, keyed by
/// the shuffle's dispatch key plus a suffix. A driver embeds `<key>::reduce_merge` (and so on)
/// in a `ShuffleReduce` step; the worker runs the handler registered here.
pub(super) fn reduce_tokens(k: &Type, v: &Type) -> TokenStream2 {
    quote! {
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::reduce_merge"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_merge_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::reduce_group"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_group_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::reduce_passthrough"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_passthrough_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::reduce_keys"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_keys_handler::<#k, #v>,
            }
        );
    }
}

/// Whether `ty` is the unit type `()`, the value type of a set-like shuffle.
fn is_unit(ty: &Type) -> bool {
    matches!(ty, Type::Tuple(tuple) if tuple.elems.is_empty())
}

/// The steps that let `distinct`, `subtract`, `intersection` and `count_by_value` run on
/// workers for elements of type `K`: pairing each element with `()`, counting elements, and
/// the two-input reduce over `(K, ())` sides.
fn set_op_tokens(k: &Type) -> TokenStream2 {
    quote! {
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::()@", module_path!(), "::key_unit"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::key_unit_handler::<#k>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::()@", module_path!(), "::count_keys"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::count_keys_handler::<#k>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::()::()@", module_path!(), "::reduce_join"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_join_handler::<#k, (), ()>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::JoinKeyEntry {
                type_id: || ::std::any::TypeId::of::<(#k, (), ())>(),
                key: concat!(stringify!(#k), "::()::()@", module_path!(), "::reduce_join"),
            }
        );
    }
}

/// The base hash-partitioned handler registration, shared by both macros below:
/// `register_sort_shuffle_map!` registers this too (matching the original
/// `macro_rules!`, which called `$crate::register_shuffle_map!($K, $V)` as its
/// first step) plus its own sorted-handler entry.
///
/// Submits a plain `TaskEntry` — shuffle-map handlers dispatch through the same
/// `TASK_REGISTRY`/`TaskHandlerFn` every other registered task does, not a separate
/// shuffle-specific registry/ABI.
fn shuffle_map_tokens(k: &Type, v: &Type) -> TokenStream2 {
    let reduce = reduce_tokens(k, v);
    let set_ops = if is_unit(v) {
        set_op_tokens(k)
    } else {
        TokenStream2::new()
    };
    quote! {
        #reduce
        #set_ops
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!()),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::shuffle_map_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::ShuffleKeyEntry {
                type_id: || ::std::any::TypeId::of::<(#k, #v)>(),
                key: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!()),
            }
        );
    }
}

/// Register a shuffle-write handler for the `(K, V)` key-value type pair.
///
/// Place this once in the binary that calls `reduce_by_key` or `group_by_key`
/// on a `TypedRdd<(K, V)>`. Both the driver and worker binary must contain the
/// same call (they are the same binary in Atomic's model, so one call suffices).
///
/// The dispatch key is generated at compile time from the source-level token text
/// of `K` and `V` plus the registering module (`"String::u32@my_crate::my_mod"`).
/// `std::any::type_name` would name the real types, but it is not callable in the
/// `const` context a registry entry needs. Token text alone collides for two different
/// types that share a name in different modules, so the module path is part of the key;
/// the driver never rebuilds the key, it reads it back from the `TypeId` registry.
///
/// # Example
///
/// ```rust,ignore
/// // In main.rs, before any shuffle operations:
/// atomic_compute::register_shuffle_map!(String, u32);
/// ```
pub(crate) fn expand(input: TokenStream) -> TokenStream {
    let KvPair { k, v } = parse_macro_input!(input as KvPair);
    TokenStream::from(shuffle_map_tokens(&k, &v))
}

/// Register a **sorted** shuffle-write handler for `(K, V)` where `K: Ord`.
///
/// Use this (instead of / in addition to `register_shuffle_map!`) for key types that are
/// `Ord` and may be shuffled with a range partitioner (e.g. via `sort_by_key`). It registers
/// the base hash handler **and** a sorted handler: in distributed mode the worker then
/// partitions with the RDD's real partitioner and writes sorted runs, so the driver-side reduce
/// produces globally-ordered output. For non-`Ord` keys, use `register_shuffle_map!`.
///
/// ```rust,ignore
/// atomic_compute::register_sort_shuffle_map!(i64, f64);
/// ```
pub(crate) fn expand_sort(input: TokenStream) -> TokenStream {
    let KvPair { k, v } = parse_macro_input!(input as KvPair);
    let base = shuffle_map_tokens(&k, &v);

    TokenStream::from(quote! {
        #base
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::sorted"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::sort_shuffle_map_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::reduce_sort"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_sort_handler::<#k, #v>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "@", module_path!(), "::sort_sample"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::sort_sample_handler::<#k, #v>,
            }
        );
    })
}
