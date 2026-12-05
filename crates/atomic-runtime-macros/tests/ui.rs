//! Compile-time contract for `#[task]` and `task_fn!` (T11).
//!
//! `ui/pass` files must compile; `ui/fail` files must be rejected with the diagnostic in the
//! matching `.stderr`. After an intentional change to a message, regenerate the snapshots
//! with `TRYBUILD=overwrite cargo test -p atomic-runtime-macros --test ui` and review the diff.
//!
//! Only diagnostics written by these macros are snapshotted, plus one stable rustc error
//! (duplicate definitions), so a compiler upgrade rewords as little as possible.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[test]
fn test_ui() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/ui/pass/*.rs");
    cases.compile_fail("tests/ui/fail/*.rs");
}
