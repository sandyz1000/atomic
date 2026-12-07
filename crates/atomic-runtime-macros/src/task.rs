use heck::ToUpperCamelCase;
use proc_macro::TokenStream;
use proc_macro2::Span;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Expr, ExprLit, FnArg, ItemFn, Lit, LitStr, MetaNameValue, ReturnType, Type};

use crate::body_hash::body_hash_parts;
use crate::shape::{is_bool_type, is_vec_type};

/// The argument list of `#[task(...)]`: nothing, a bare name literal, or `name = "..."`.
struct TaskArgs {
    name: Option<String>,
}

impl Parse for TaskArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.is_empty() {
            return Ok(TaskArgs { name: None });
        }
        let (name, span_of) = if input.peek(LitStr) {
            let lit: LitStr = input.parse()?;
            (lit.value(), lit.span())
        } else {
            let nv: MetaNameValue = input.parse()?;
            if !nv.path.is_ident("name") {
                return Err(syn::Error::new_spanned(
                    &nv.path,
                    "unknown #[task] argument; the only supported form is `name = \"...\"`",
                ));
            }
            match nv.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(lit), ..
                }) => (lit.value(), lit.span()),
                other => {
                    return Err(syn::Error::new_spanned(
                        other,
                        "the task `name` must be a string literal",
                    ));
                }
            }
        };
        if name.is_empty() {
            return Err(syn::Error::new(span_of, "the task name must not be empty"));
        }
        if !input.is_empty() {
            return Err(input.error("unexpected tokens after the task name"));
        }
        Ok(TaskArgs { name: Some(name) })
    }
}

/// Reject function shapes the generated task struct and dispatcher cannot represent, with an
/// error on the offending tokens instead of a type error inside generated code.
fn check_signature(input: &ItemFn) -> syn::Result<()> {
    let sig = &input.sig;
    if let Some(asyncness) = &sig.asyncness {
        return Err(syn::Error::new_spanned(
            asyncness,
            "#[task] functions cannot be async; a worker runs them synchronously",
        ));
    }
    if !sig.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &sig.generics,
            "#[task] functions cannot be generic; register one task per concrete type",
        ));
    }
    if let Some(variadic) = &sig.variadic {
        return Err(syn::Error::new_spanned(
            variadic,
            "#[task] functions cannot be variadic",
        ));
    }
    let mut types = Vec::new();
    for arg in &sig.inputs {
        match arg {
            FnArg::Typed(pat_type) => types.push(&*pat_type.ty),
            FnArg::Receiver(receiver) => {
                return Err(syn::Error::new_spanned(
                    receiver,
                    "#[task] must be a free function, not a method with `self`",
                ));
            }
        }
    }
    match types.as_slice() {
        [_] => Ok(()),
        [first, second] => {
            let same = |a: &Type, b: &Type| quote!(#a).to_string() == quote!(#b).to_string();
            if !same(first, second) {
                return Err(syn::Error::new_spanned(
                    second,
                    "a binary #[task] must be `fn(T, T) -> T`: both arguments need the same type",
                ));
            }
            match &sig.output {
                ReturnType::Type(_, ret) if same(first, ret) => Ok(()),
                other => Err(syn::Error::new_spanned(
                    other,
                    "a binary #[task] must be `fn(T, T) -> T`: the return type must equal the argument type",
                )),
            }
        }
        _ => Err(syn::Error::new(
            sig.paren_token.span.join(),
            "a #[task] takes one argument (`fn(T) -> U`) or two of the same type (`fn(T, T) -> T`)",
        )),
    }
}

/// Attribute macro for defining a distributed Atomic task function.
///
/// Annotating a function with `#[task]` does three things at compile time:
///
/// 1. **Preserves the original function** exactly as written — it can still be
///    called directly in local mode, tests, or anywhere in the same binary.
///
/// 2. **Generates a zero-sized task struct** (PascalCase of the function name) that
///    implements `UnaryTask` or `BinaryTask` from `atomic_compute::__macro_support`.
///    The struct carries `const NAME: &'static str` matching the inventory registration,
///    so the `task_name` is available statically at the call site — inspired by rusty-celery.
///
/// 3. **Registers a dispatch handler** into the global compile-time task registry
///    via the `inventory` crate. When the binary runs as a worker, incoming
///    `TaskEnvelope` messages are dispatched to the handler by `task_name`.
///
/// # Generated names
///
/// | Function | Task struct |
/// |---|---|
/// | `fn double` | `struct Double` |
/// | `fn is_positive` | `struct IsPositive` |
/// | `fn flat_map_words` | `struct FlatMapWords` |
///
/// The `task_name` defaults to `"<crate>::<module>::<fn_name>"` but can be overridden:
///
/// ```ignore
/// #[task]                        // task_name = "mycrate::mymod::double"
/// fn double(x: i32) -> i32 { x * 2 }
///
/// #[task(name = "custom.op.v1")]  // task_name = "custom.op.v1"
/// fn double_v1(x: i32) -> i32 { x * 2 }
/// ```
///
/// # Usage in TypedRdd
///
/// ```ignore
/// ctx.parallelize_typed(data, 2).map_task(Double).collect()?;
/// ctx.parallelize_typed(data, 2).fold_task(0i32, Add)?;
/// ```
///
/// # Dispatch handler
///
/// For each `#[task]`-annotated function the macro generates a private function
/// `__atomic_dispatch_<fn_name>` that accepts a `TaskAction`, a `payload` byte
/// slice (rkyv-encoded action config), and a `data` byte slice (rkyv-encoded
/// `Vec<T>` partition elements). It returns `Result<Vec<u8>, String>`.
///
/// Supported actions depend on function signature:
///
/// **Unary `fn(T) -> U`** (single argument):
/// - `TaskAction::Map`     — apply element-wise, return `Vec<U>`
/// - `TaskAction::Filter`  — only if U is `bool`: keep elements where fn returns true
/// - `TaskAction::FlatMap` — U must implement `IntoIterator`; flatten results
/// - `TaskAction::Collect` — same element-wise mapping as `Map`; the function is applied,
///   not skipped
///
/// **Binary `fn(T, T) -> T`** (two arguments, same type):
/// - `TaskAction::Fold`    — fold with rkyv-decoded zero from `payload`
/// - `TaskAction::Reduce`  — reduce using fn as combiner (empty bytes on an empty partition)
/// - `TaskAction::Aggregate` — same as Fold
pub(crate) fn expand(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_tokens(attr.into(), item.into()).into()
}

/// The expansion on `proc_macro2` tokens, so unit tests can run it outside a macro call.
pub(crate) fn expand_tokens(attr: TokenStream2, item: TokenStream2) -> TokenStream2 {
    let args = match syn::parse2::<TaskArgs>(attr) {
        Ok(args) => args,
        Err(err) => return err.to_compile_error(),
    };
    let input = match syn::parse2::<ItemFn>(item) {
        Ok(input) => input,
        Err(err) => return err.to_compile_error(),
    };
    if let Err(err) = check_signature(&input) {
        return err.to_compile_error();
    }
    let custom_name = args.name;

    let fn_name = &input.sig.ident;
    let fn_name_str = fn_name.to_string();

    // PascalCase struct name: double → Double, is_positive → IsPositive
    let struct_name_str = fn_name_str.to_upper_camel_case();
    let struct_name = syn::Ident::new(&struct_name_str, Span::call_site());

    let dispatch_fn_name =
        syn::Ident::new(&format!("__atomic_dispatch_{}", fn_name), Span::call_site());

    let fn_vis = &input.vis;
    let fn_sig = &input.sig;
    let fn_block = &input.block;
    let fn_attrs = &input.attrs;

    // Number of arguments determines dispatch shape.
    let num_args = input.sig.inputs.len();

    // First argument type — the partition element type T.
    let input_type: proc_macro2::TokenStream = input
        .sig
        .inputs
        .iter()
        .next()
        .and_then(|arg| match arg {
            syn::FnArg::Typed(pat_type) => Some(*pat_type.ty.clone()),
            _ => None,
        })
        .map(|ty| quote! { #ty })
        .unwrap_or_else(|| quote! { Vec<u8> });

    // Return type U.
    let output_type: proc_macro2::TokenStream = match &input.sig.output {
        ReturnType::Default => quote! { () },
        ReturnType::Type(_, ty) => {
            let ty: &Type = ty;
            quote! { #ty }
        }
    };

    // Whether the return type is plain `bool` — determines if Filter is generated.
    let is_bool_return = match &input.sig.output {
        ReturnType::Type(_, ty) => is_bool_type(ty),
        _ => false,
    };

    // Whether the return type is `Vec<_>` — determines if FlatMap is generated.
    let is_vec_return = match &input.sig.output {
        ReturnType::Type(_, ty) => is_vec_type(ty),
        _ => false,
    };

    // Fingerprint — FNV-1a of the signature and body tokens. Stable across line-number
    // changes and reformatting; changes when the argument or return types or the body
    // change, so a worker built from different logic or a different wire type fails the
    // fingerprint check instead of decoding with the wrong type.
    let (body_hash_short, body_hash_lit) =
        body_hash_parts(&format!("{}|{}", quote! { #fn_sig }, quote! { #fn_block }));

    // task_name: custom names are left as-is (user owns stability); generated names
    // include the body hash so a body change produces a new task_name and workers fail
    // loudly instead of silently executing stale logic.
    let op_id_expr: proc_macro2::TokenStream = if let Some(ref name) = custom_name {
        quote! { #name }
    } else {
        quote! { concat!(module_path!(), "::", #fn_name_str, "::", #body_hash_short) }
    };

    // The dispatch handler routes through the generated task struct's trait method
    // (`__task.call(...)`), not the bare function, so a manual `call()` override runs on
    // the worker exactly as it does locally — matching `task_fn!` and keeping the trait
    // method the single execution contract.
    let dispatch_body = if num_args == 2 {
        quote! {
            use ::atomic_compute::__macro_support::{BinaryTask, TaskAction, WireDecode, WireEncode};
            let __task = #struct_name;
            match action {
                TaskAction::Fold | TaskAction::Aggregate => {
                    let zero = <#input_type>::decode_wire(payload)
                        .map_err(|e| e.to_string())?;
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result = items.into_iter().fold(zero, |acc, x| __task.call(acc, x));
                    result.encode_wire().map_err(|e| e.to_string())
                }
                TaskAction::Reduce => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let mut iter = items.into_iter();
                    // An empty partition has no value: empty bytes, which the driver skips.
                    let ::std::option::Option::Some(first) = iter.next() else {
                        return ::std::result::Result::Ok(::std::vec::Vec::new());
                    };
                    let result = iter.fold(first, |acc, x| __task.call(acc, x));
                    result.encode_wire().map_err(|e| e.to_string())
                }
                other => Err(::std::format!(
                    "task '{}' (binary fn) does not support action {:?}",
                    #fn_name_str, other
                )),
            }
        }
    } else if is_bool_return {
        quote! {
            use ::atomic_compute::__macro_support::{TaskAction, UnaryTask, WireDecode, WireEncode};
            let __task = #struct_name;
            match action {
                TaskAction::Map | TaskAction::Collect => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result: ::std::vec::Vec<bool> =
                        items.into_iter().map(|x| __task.call(x)).collect();
                    result.encode_wire().map_err(|e| e.to_string())
                }
                TaskAction::Filter => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result: ::std::vec::Vec<#input_type> =
                        items.into_iter().filter(|x| __task.call(x.clone())).collect();
                    result.encode_wire().map_err(|e| e.to_string())
                }
                other => Err(::std::format!(
                    "task '{}' (predicate fn) does not support action {:?}",
                    #fn_name_str, other
                )),
            }
        }
    } else if is_vec_return {
        quote! {
            use ::atomic_compute::__macro_support::{TaskAction, UnaryTask, WireDecode, WireEncode};
            let __task = #struct_name;
            match action {
                TaskAction::Map | TaskAction::Collect => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result: ::std::vec::Vec<#output_type> =
                        items.into_iter().map(|x| __task.call(x)).collect();
                    result.encode_wire().map_err(|e| e.to_string())
                }
                TaskAction::FlatMap => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result: ::std::vec::Vec<_> =
                        items.into_iter().flat_map(|x| __task.call(x)).collect();
                    result.encode_wire().map_err(|e| e.to_string())
                }
                TaskAction::MapPartitions => {
                    let items = <#input_type>::decode_wire(data).map_err(|e| e.to_string())?;
                    let result = __task.call(items);
                    result.encode_wire().map_err(|e| e.to_string())
                }
                other => Err(::std::format!(
                    "task '{}' does not support action {:?}",
                    #fn_name_str, other
                )),
            }
        }
    } else {
        quote! {
            use ::atomic_compute::__macro_support::{TaskAction, UnaryTask, WireDecode, WireEncode};
            let __task = #struct_name;
            match action {
                TaskAction::Map | TaskAction::Collect => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    let result: ::std::vec::Vec<#output_type> =
                        items.into_iter().map(|x| __task.call(x)).collect();
                    result.encode_wire().map_err(|e| e.to_string())
                }
                TaskAction::Foreach => {
                    let items = ::std::vec::Vec::<#input_type>::decode_wire(data)
                        .map_err(|e| e.to_string())?;
                    for x in items {
                        __task.call(x);
                    }
                    ::std::result::Result::Ok(::std::vec::Vec::new())
                }
                other => Err(::std::format!(
                    "task '{}' does not support action {:?}",
                    #fn_name_str, other
                )),
            }
        }
    };

    //
    // Binary fn(T, T) -> T  →  BinaryTask<T>
    // Unary fn(T) -> U      →  UnaryTask<T, U>
    let task_struct_impl = if num_args == 2 {
        quote! {
            /// Zero-sized task struct for [`#fn_name`]. Implements
            /// `::atomic_compute::__macro_support::BinaryTask`.
            #[allow(non_camel_case_types)]
            #[derive(Clone, Copy)]
            #fn_vis struct #struct_name;

            impl ::atomic_compute::__macro_support::BinaryTask<#input_type> for #struct_name {
                const NAME: &'static str = #op_id_expr;
                fn call(&self, a: #input_type, b: #input_type) -> #input_type {
                    #fn_name(a, b)
                }
            }
        }
    } else {
        quote! {
            /// Zero-sized task struct for [`#fn_name`]. Implements
            /// `::atomic_compute::__macro_support::UnaryTask`.
            #[allow(non_camel_case_types)]
            #[derive(Clone, Copy)]
            #fn_vis struct #struct_name;

            impl ::atomic_compute::__macro_support::UnaryTask<#input_type, #output_type>
                for #struct_name
            {
                const NAME: &'static str = #op_id_expr;
                fn call(&self, input: #input_type) -> #output_type {
                    #fn_name(input)
                }
            }
        }
    };

    quote! {
        // 1. Preserve the original function unchanged — callable directly anywhere.
        #(#fn_attrs)*
        #fn_vis #fn_sig {
            #fn_block
        }

        // 2. Zero-sized task struct with statically-known NAME.
        //    Inspired by rusty-celery: the struct is what you pass to map_task / fold_task,
        //    giving the RDD API access to the task_name without runtime lookup.
        #task_struct_impl

        // 3. Dispatch handler: decodes partition bytes, applies the requested action,
        //    re-encodes the result. Called by NativeBackend when task_name matches.
        #[doc(hidden)]
        fn #dispatch_fn_name(
            action: &::atomic_compute::__macro_support::TaskAction,
            payload: &[u8],
            data: &[u8],
        ) -> ::std::result::Result<::std::vec::Vec<u8>, ::std::string::String> {
            #dispatch_body
        }

        // 4. Compile-time registration via inventory.
        //    The worker binary collects all submitted entries at startup.
        ::atomic_compute::__macro_support::inventory::submit! {
            ::atomic_compute::__macro_support::TaskEntry {
                task_name: #op_id_expr,
                body_hash: #body_hash_lit,
                handler: #dispatch_fn_name,
            }
        }
    }
}
