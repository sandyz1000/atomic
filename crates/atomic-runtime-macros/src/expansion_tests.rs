//! Expansion-level tests for `#[task]` and `task_fn!`.
//!
//! The macros expand on `proc_macro2` tokens, so these tests run them directly: malformed
//! input must come back as a `compile_error!`, never a panic, and the registry fingerprint
//! (`body_hash`) must move with the signature, the body and the capture types.

use proc_macro2::TokenStream;
use quote::quote;

use crate::task::expand_tokens as expand_task;
use crate::task_fn::expand_tokens as expand_task_fn;

fn text(tokens: &TokenStream) -> String {
    tokens.to_string()
}

fn is_error(tokens: &TokenStream, needle: &str) -> bool {
    let rendered = text(tokens);
    rendered.contains("compile_error") && rendered.contains(needle)
}

/// The `u64` literal the expansion registers as `body_hash`.
fn body_hash(tokens: &TokenStream) -> String {
    let rendered = text(tokens);
    let start = rendered
        .find("body_hash :")
        .unwrap_or_else(|| panic!("no body_hash in expansion: {rendered}"))
        + "body_hash :".len();
    rendered[start..]
        .split(',')
        .next()
        .expect("literal")
        .trim()
        .to_string()
}

fn task(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_task(attr, item)
}

#[test]
fn test_attr_unknown_key() {
    let out = task(
        quote!(nme = "x"),
        quote!(
            fn f(x: i32) -> i32 {
                x
            }
        ),
    );
    assert!(is_error(&out, "unknown #[task] argument"), "{}", text(&out));
}

#[test]
fn test_attr_name_type() {
    let out = task(
        quote!(name = 7),
        quote!(
            fn f(x: i32) -> i32 {
                x
            }
        ),
    );
    assert!(is_error(&out, "string literal"), "{}", text(&out));
}

#[test]
fn test_attr_empty_name() {
    let out = task(
        quote!(name = ""),
        quote!(
            fn f(x: i32) -> i32 {
                x
            }
        ),
    );
    assert!(is_error(&out, "must not be empty"), "{}", text(&out));
}

#[test]
fn test_attr_trailing_tokens() {
    let out = task(
        quote!("a" "b"),
        quote!(
            fn f(x: i32) -> i32 {
                x
            }
        ),
    );
    assert!(is_error(&out, "unexpected tokens"), "{}", text(&out));
}

#[test]
fn test_attr_forms_ok() {
    for attr in [quote!(), quote!("custom.op"), quote!(name = "custom.op")] {
        let out = task(
            attr,
            quote!(
                fn f(x: i32) -> i32 {
                    x
                }
            ),
        );
        assert!(!text(&out).contains("compile_error"), "{}", text(&out));
    }
}

#[test]
fn test_signature_rejected() {
    let cases = [
        (
            quote!(
                fn f() -> i32 {
                    1
                }
            ),
            "takes one argument",
        ),
        (
            quote!(
                fn f(a: i32, b: i32, c: i32) -> i32 {
                    a
                }
            ),
            "takes one argument",
        ),
        (
            quote!(
                fn f<T>(x: T) -> T {
                    x
                }
            ),
            "cannot be generic",
        ),
        (
            quote!(
                async fn f(x: i32) -> i32 {
                    x
                }
            ),
            "cannot be async",
        ),
        (
            quote!(
                fn f(&self, x: i32) -> i32 {
                    x
                }
            ),
            "not a method",
        ),
        (
            quote!(
                fn f(a: i32, b: i64) -> i32 {
                    a
                }
            ),
            "same type",
        ),
        (
            quote!(
                fn f(a: i32, b: i32) -> bool {
                    a < b
                }
            ),
            "return type",
        ),
    ];
    for (item, needle) in cases {
        let out = task(quote!(), item.clone());
        assert!(is_error(&out, needle), "{item}: {}", text(&out));
    }
}

#[test]
fn test_task_hash_stable() {
    let item = quote!(
        fn f(x: i32) -> i32 {
            x * 2
        }
    );
    let first = body_hash(&task(quote!(), item.clone()));
    let second = body_hash(&task(quote!(), item));
    assert_eq!(first, second);
}

#[test]
fn test_hash_ignores_layout() {
    let compact = quote!(
        fn f(x: i32) -> i32 {
            x * 2
        }
    );
    let spread: TokenStream = "fn   f ( x : i32 )\n -> i32 {\n    x   *   2\n}"
        .parse()
        .expect("tokens");
    assert_eq!(
        body_hash(&task(quote!(), compact)),
        body_hash(&task(quote!(), spread))
    );
}

#[test]
fn test_task_hash_body() {
    let a = body_hash(&task(
        quote!(),
        quote!(
            fn f(x: i32) -> i32 {
                x * 2
            }
        ),
    ));
    let b = body_hash(&task(
        quote!(),
        quote!(
            fn f(x: i32) -> i32 {
                x * 3
            }
        ),
    ));
    assert_ne!(a, b);
}

#[test]
fn test_task_hash_signature() {
    let a = body_hash(&task(
        quote!(),
        quote!(
            fn f(x: i32) -> i32 {
                x
            }
        ),
    ));
    let wider_arg = body_hash(&task(
        quote!(),
        quote!(
            fn f(x: i64) -> i32 {
                x
            }
        ),
    ));
    let wider_ret = body_hash(&task(
        quote!(),
        quote!(
            fn f(x: i32) -> i64 {
                x
            }
        ),
    ));
    assert_ne!(a, wider_arg);
    assert_ne!(a, wider_ret);
    assert_ne!(wider_arg, wider_ret);
}

#[test]
fn test_task_fn_arity() {
    let zero = expand_task_fn(quote!(|| -> i32 { 1 }));
    assert!(is_error(&zero, "one argument"), "{}", text(&zero));
    let three = expand_task_fn(quote!(|a: i32, b: i32, c: i32| -> i32 { a }));
    assert!(is_error(&three, "one argument"), "{}", text(&three));
}

#[test]
fn test_task_fn_untyped() {
    let out = expand_task_fn(quote!(|x| -> i32 { 1 }));
    assert!(is_error(&out, "must be typed"), "{}", text(&out));
}

#[test]
fn test_fn_binary_types() {
    let out = expand_task_fn(quote!(|a: i32, b: i64| a));
    assert!(is_error(&out, "same type"), "{}", text(&out));
}

#[test]
fn test_fn_no_return() {
    let out = expand_task_fn(quote!(|x: i32| { x }));
    assert!(is_error(&out, "explicit return type"), "{}", text(&out));
}

#[test]
fn test_fn_hash_stable() {
    let input = quote!(|x: i32| -> i32 { x + 1 });
    assert_eq!(
        body_hash(&expand_task_fn(input.clone())),
        body_hash(&expand_task_fn(input))
    );
}

#[test]
fn test_fn_hash_moves() {
    let base = body_hash(&expand_task_fn(quote!(|x: i32| -> i32 { x + 1 })));
    let body = body_hash(&expand_task_fn(quote!(|x: i32| -> i32 { x + 2 })));
    let arg = body_hash(&expand_task_fn(quote!(|x: i64| -> i32 { x + 1 })));
    let ret = body_hash(&expand_task_fn(quote!(|x: i32| -> i64 { x + 1 })));
    let renamed = body_hash(&expand_task_fn(quote!(|y: i32| -> i32 { x + 1 })));
    assert_ne!(base, body);
    assert_ne!(base, arg);
    assert_ne!(base, ret);
    // Argument names are not part of the fingerprint.
    assert_eq!(base, renamed);
}

#[test]
fn test_fn_hash_capture() {
    let narrow = body_hash(&expand_task_fn(quote!([k: i32] |x: i32| -> i32 { x * k })));
    let wide = body_hash(&expand_task_fn(quote!([k: i64] |x: i32| -> i32 { x * k })));
    let none = body_hash(&expand_task_fn(quote!(|x: i32| -> i32 { x * k })));
    assert_ne!(narrow, wide);
    assert_ne!(narrow, none);
}

#[test]
fn test_fn_capture_encode() {
    let out = text(&expand_task_fn(quote!([k: i32] |x: i32| -> i32 { x * k })));
    assert!(!out.contains("unwrap_or_default"), "{out}");
    // A failed encode reaches the caller as an error; it neither ships an empty payload nor panics.
    assert!(!out.contains("panic"), "{out}");
    assert!(out.contains("DataResult"), "{out}");
}
