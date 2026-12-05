//! T6-10: 1,000 consecutive mixed jobs (normal, hanging, crashing, memory-hungry) per language
//! leave process memory, descriptors and subprocess count at baseline.
//!
//! One test, so no other test in this binary perturbs the counters.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use atomic_compute::sandbox::{Language, SandboxLimits, SandboxOp};
use common::*;

const JOBS: usize = 1000;
/// Allowed resident-memory growth between the warm-up point and the end, in KiB.
const RSS_SLACK_KB: u64 = 96 * 1024;

fn mixed_job(
    lang: Language,
    i: usize,
    tight: &SandboxLimits,
    roomy: &SandboxLimits,
) -> (&'static str, bool) {
    let crash = match lang {
        Language::JavaScript => "x => { throw new Error('boom'); }",
        Language::Python => "def fn(x):\n    raise RuntimeError('boom')\n",
    };
    // Only the hanging job needs the short timeout. Well-behaved and crashing jobs get a
    // roomy one so a slow machine (a Python subprocess takes time to start) cannot fail them.
    let (source, expect_ok, limits) = match i % 20 {
        7 => (INFINITE_LOOP.source(lang), false, tight),
        13 => (MEMORY_BOMB.source(lang), false, roomy),
        3 | 11 | 17 => (crash, false, roomy),
        _ => (DOUBLE.source(lang), true, roomy),
    };
    let result = run(lang, SandboxOp::Map, source, "[1,2,3]", limits);
    match (&result, expect_ok) {
        (Ok(out), true) => assert_eq!(out.rows_json, "[2,4,6]"),
        (Err(e), false) => assert!(
            matches!(e.kind(), "timeout" | "memory_limit" | "runtime"),
            "job {i}: unexpected {e}"
        ),
        other => panic!("{lang:?} job {i}: unexpected outcome {other:?}"),
    }
    (source, expect_ok)
}

fn soak(lang: Language) {
    let tight = SandboxLimits {
        timeout: Duration::from_millis(300),
        heap_bytes: 64 * 1024 * 1024,
        ..SandboxLimits::default()
    };
    let roomy = SandboxLimits {
        timeout: Duration::from_secs(30),
        ..tight.clone()
    };
    let warmup = JOBS / 10;
    let mut baseline = None;
    for i in 0..JOBS {
        mixed_job(lang, i, &tight, &roomy);
        if i + 1 == warmup {
            baseline = Some((rss_kb(), open_fds(), child_count()));
        }
    }
    let (rss0, fds0, children0) = baseline.unwrap();
    let (rss1, fds1, children1) = (rss_kb(), open_fds(), child_count());

    assert_eq!(children1, children0, "{lang:?}: leaked subprocesses");
    assert_eq!(children1, 0, "{lang:?}: subprocesses outlived their jobs");
    assert!(
        fds1 <= fds0 + 2,
        "{lang:?}: descriptors grew from {fds0} to {fds1}"
    );
    if let (Some(a), Some(b)) = (rss0, rss1) {
        assert!(
            b <= a + RSS_SLACK_KB,
            "{lang:?}: resident memory grew from {a} KiB to {b} KiB"
        );
    }
}

#[test]
fn test_mixed_soak() {
    soak(Language::JavaScript);
    soak(Language::Python);
}
