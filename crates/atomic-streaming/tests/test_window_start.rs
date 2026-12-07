//! A window that reaches back past the first batch must not repeat batch 0.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use atomic_compute::context::Context;
use atomic_data::rdd::Rdd;
use atomic_streaming::dstream::windowed::WindowedDStream;
use atomic_streaming::dstream::{DStream, DStreamBase};

/// A parent that has a batch at every time `>= 0`, holding that batch's time.
struct TimeStream {
    sc: Arc<Context>,
}

impl DStreamBase for TimeStream {
    fn slide_duration(&self) -> Duration {
        Duration::from_millis(60)
    }
    fn id(&self) -> usize {
        0x9300_0001
    }
    fn base_dependencies(&self) -> Vec<Arc<dyn DStreamBase>> {
        Vec::new()
    }
}

impl DStream<i64> for TimeStream {
    fn compute(&self, valid_time_ms: u64) -> Option<Arc<dyn Rdd<Item = i64>>> {
        Some(
            self.sc
                .parallelize_typed(vec![valid_time_ms as i64], 1)
                .into_rdd(),
        )
    }

    fn get_or_compute(&self, valid_time_ms: u64) -> Option<Arc<dyn Rdd<Item = i64>>> {
        self.compute(valid_time_ms)
    }
}

#[test]
fn test_early_window_unique() {
    let sc = Context::local().unwrap();
    let parent = Arc::new(TimeStream { sc: sc.clone() });
    // Window of three batches, evaluated at the second batch time: only batches 60 and 0
    // exist, so the window must hold each exactly once.
    let windowed = WindowedDStream::new(
        0x9300_0002,
        parent as Arc<dyn DStream<i64>>,
        Duration::from_millis(180),
        Duration::from_millis(60),
    );

    let rdd = windowed.compute(60).expect("window has data");
    let mut got: Vec<i64> = sc
        .run_job(rdd, |iter| iter.collect::<Vec<i64>>())
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
    got.sort();
    assert_eq!(got, vec![0, 60], "batch 0 was repeated to fill the window");
}
