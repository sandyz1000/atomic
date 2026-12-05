use proc_macro::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Token, Type, parse_macro_input};

/// `register_join!` input: `$K:ty, $V:ty, $W:ty`.
struct KvwTriple {
    k: Type,
    v: Type,
    w: Type,
}

impl Parse for KvwTriple {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let k: Type = input.parse()?;
        input.parse::<Token![,]>()?;
        let v: Type = input.parse()?;
        input.parse::<Token![,]>()?;
        let w: Type = input.parse()?;
        Ok(KvwTriple { k, v, w })
    }
}

/// Run cogroup and the joins built on it (`join`, `left_outer_join`, `right_outer_join`,
/// `full_outer_join`, `subtract_by_key`) on workers for `TypedRdd<(K, V)>` joined with
/// `TypedRdd<(K, W)>`.
///
/// Place this once in the binary next to `register_shuffle_map!(K, V)` and
/// `register_shuffle_map!(K, W)`. Each reduce task then reads its bucket of both shuffles on
/// the worker that runs it, so the joined rows never pass through the driver. Without this
/// call the shuffles still run, but the two sides are combined on the driver.
///
/// ```rust,ignore
/// atomic_compute::register_shuffle_map!(u32, String);
/// atomic_compute::register_shuffle_map!(u32, f64);
/// atomic_compute::register_join!(u32, String, f64);
/// ```
pub(crate) fn expand(input: TokenStream) -> TokenStream {
    let KvwTriple { k, v, w } = parse_macro_input!(input as KvwTriple);
    TokenStream::from(quote! {
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: concat!(stringify!(#k), "::", stringify!(#v), "::", stringify!(#w), "@", module_path!(), "::reduce_join"),
                body_hash: 0,
                handler: ::atomic_compute::__macro_support::reduce_join_handler::<#k, #v, #w>,
            }
        );
        ::atomic_compute::__macro_support::inventory::submit!(
            ::atomic_compute::__macro_support::JoinKeyEntry {
                type_id: || ::std::any::TypeId::of::<(#k, #v, #w)>(),
                key: concat!(stringify!(#k), "::", stringify!(#v), "::", stringify!(#w), "@", module_path!(), "::reduce_join"),
            }
        );
    })
}
