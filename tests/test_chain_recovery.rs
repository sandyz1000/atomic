//! Recovery inside a chain of shuffle-map stages, against scripted workers.
//!
//! Stage `k + 1` of a chain starts every map task with a `ShuffleReduce` step that reads the
//! outputs of shuffle `k`. When a worker holding some of those outputs is gone, the reader
//! fails with a fetch failure that names a lost map output. The scheduler reruns exactly
//! that map task from the recipe it recorded for shuffle `k`, whose own tasks read shuffle
//! `k - 1`, so the same step repeats down the chain. These tests script the worker's replies
//! and count the dispatches.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_data::distributed::{
    EngineAction, JoinKind, ReduceInput, ReduceKind, ShuffleMapPayload, ShuffleReducePayload, Step,
    StepKind, TaskRuntime, WireDecode, WireEncode, WorkerCapabilities,
};
use atomic_data::partitioner::PartitionerSchema;
use atomic_data::shuffle::MapOutputTracker;
use atomic_scheduler::DistributedScheduler;
use atomic_simtest::{Behavior, FakeWorker};

/// Serializes tests: they share the process-global `MAP_OUTPUT_TRACKER`, and the schedulers
/// snapshot it at construction.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const LOST: &str = "http://127.0.0.1:41001";
const FRESH: &str = "http://127.0.0.1:41002";

fn map_step(shuffle_id: usize) -> Step {
    Step {
        task_name: format!("shuffle-map-{shuffle_id}"),
        kind: StepKind::Engine(EngineAction::ShuffleMap {
            shuffle_id,
            num_output_partitions: 1,
        }),
        runtime: TaskRuntime::Native,
        payload: ShuffleMapPayload {
            type_id: "K::V".to_string(),
            partitioner_spec: PartitionerSchema::Hash { num_parts: 1 },
        }
        .encode_wire()
        .expect("encode map payload"),
    }
}

fn reduce_step(shuffle_id: usize) -> Step {
    ShuffleReducePayload {
        kind: ReduceKind::Group,
        num_reduce_partitions: 1,
        coalesced_partitions: None,
        locations: Vec::new(),
        others: Vec::new(),
    }
    .into_step(shuffle_id, "K::V::reduce_group")
    .expect("reduce step")
}

/// Map steps of stage `shuffle_id`: it reads the previous shuffle, except the first stage.
fn stage_steps(shuffle_id: usize) -> Vec<Step> {
    if shuffle_id == 1 {
        vec![map_step(1)]
    } else {
        vec![reduce_step(shuffle_id - 1), map_step(shuffle_id)]
    }
}

fn fetch_failed(shuffle_id: usize, map_id: usize) -> Behavior {
    Behavior::FetchFailed {
        shuffle_id,
        map_id,
        server_uri: LOST.to_string(),
    }
}

async fn scheduler_over(script: Vec<Behavior>) -> (DistributedScheduler, FakeWorker) {
    let worker = FakeWorker::builder()
        .script(script)
        .spawn()
        .await
        .expect("fake worker");
    let sched = DistributedScheduler::new(2);
    sched
        .register_worker(
            worker.addr(),
            WorkerCapabilities::new("w1".to_string(), 8, vec![]),
        )
        .expect("register");
    (sched, worker)
}

fn install_tracker() -> Arc<MapOutputTracker> {
    let tracker = Arc::new(MapOutputTracker::default());
    atomic_data::env::set_map_output_tracker(Arc::clone(&tracker));
    tracker
}

fn stat(sched: &DistributedScheduler, shuffle_id: usize) -> (usize, usize, usize) {
    let stats = sched.map_stage_stats();
    let s = stats
        .iter()
        .find(|s| s.shuffle_id == shuffle_id)
        .unwrap_or_else(|| panic!("no stats for shuffle {shuffle_id}: {stats:?}"));
    (s.executions, s.recoveries, s.stage_retries)
}

/// The last stage's task loses an output of shuffle 2, whose rerun loses an output of
/// shuffle 1. Each lost task reruns once, innermost first, and no stage restarts.
#[tokio::test]
async fn test_cascade_reruns_lost() {
    let _env = ENV_LOCK.lock().await;
    let tracker = install_tracker();
    // Arrival order: three first runs; the last stage loses shuffle 2; its rerun loses
    // shuffle 1; shuffle 1 reruns; shuffle 2 reruns; the last stage runs again.
    let (sched, worker) = scheduler_over(vec![
        Behavior::succeed_with_uri(LOST),
        Behavior::succeed_with_uri(LOST),
        fetch_failed(2, 0),
        fetch_failed(1, 0),
        Behavior::succeed_with_uri(FRESH),
        Behavior::succeed_with_uri(FRESH),
        Behavior::succeed_with_uri(FRESH),
    ])
    .await;

    for shuffle_id in 1..=3 {
        sched
            .run_shuffle_map_stage(shuffle_id, stage_steps(shuffle_id), vec![vec![0u8; 8]])
            .await
            .expect("stage");
    }

    assert_eq!(
        worker.task_count(),
        7,
        "three first runs, two reruns, two retries"
    );
    assert_eq!(stat(&sched, 1), (2, 1, 0), "shuffle 1: run + rerun");
    assert_eq!(
        stat(&sched, 2),
        (3, 1, 0),
        "shuffle 2: run + failed rerun + rerun"
    );
    assert_eq!(stat(&sched, 3), (2, 0, 0), "shuffle 3: failed run + retry");
    assert_eq!(sched.lost_map_servers(), vec![LOST.to_string()]);
    for shuffle_id in 1..=3 {
        assert_eq!(
            tracker
                .map_output_uris
                .get(&shuffle_id)
                .expect("registered")[0]
                .as_deref(),
            Some(FRESH),
            "shuffle {shuffle_id}: slot after recovery"
        );
    }
}

/// Two map tasks of one stage lose the same output of the stage before. It reruns once, not
/// once per reader.
#[tokio::test]
async fn test_readers_share_rerun() {
    let _env = ENV_LOCK.lock().await;
    let _tracker = install_tracker();
    // Stage 1 has one map task, stage 2 has two; both lose shuffle 1, whose single rerun
    // serves both before they run again.
    let (sched, worker) = scheduler_over(vec![
        Behavior::succeed_with_uri(LOST),
        fetch_failed(1, 0),
        fetch_failed(1, 0),
        Behavior::succeed_with_uri(FRESH),
        Behavior::succeed_with_uri(FRESH),
        Behavior::succeed_with_uri(FRESH),
    ])
    .await;

    sched
        .run_shuffle_map_stage(1, stage_steps(1), vec![vec![0u8; 8]])
        .await
        .expect("stage 1");
    sched
        .run_shuffle_map_stage(2, stage_steps(2), vec![vec![0u8; 8], vec![1u8; 8]])
        .await
        .expect("stage 2");

    assert_eq!(
        worker.task_count(),
        6,
        "one first run, two failures, one rerun, two retries"
    );
    assert_eq!(stat(&sched, 1), (2, 1, 0));
    assert_eq!(stat(&sched, 2), (4, 0, 0));
}

/// A reader of a shuffle nobody recorded cannot be recovered: the failure ends the stage with
/// a typed error instead of looping.
#[tokio::test]
async fn test_unknown_shuffle_errors() {
    let _env = ENV_LOCK.lock().await;
    let tracker = install_tracker();
    tracker.register_map_outputs(9, vec![Some(LOST.to_string())]);
    let (sched, _worker) = scheduler_over(vec![fetch_failed(9, 0)]).await;

    let outcome = sched
        .run_shuffle_map_stage(10, stage_steps(10), vec![vec![0u8; 8]])
        .await;

    assert!(
        outcome.is_err(),
        "a lost output with no recipe must not report success"
    );
}

/// A join reduce step names two shuffles. Each map task of the stage that runs it carries the
/// current locations of both, bound at dispatch.
#[tokio::test]
async fn test_join_inputs_bound() {
    let _env = ENV_LOCK.lock().await;
    let tracker = install_tracker();
    let left = vec![Some("http://10.0.0.1:1".to_string()), None];
    let right = vec![Some("http://10.0.0.2:2".to_string())];
    tracker.register_map_outputs(4, left.clone());
    tracker.register_map_outputs(5, right.clone());
    let (sched, worker) = scheduler_over(vec![Behavior::succeed_with_uri(FRESH)]).await;
    let join = ShuffleReducePayload {
        kind: ReduceKind::Join(JoinKind::Inner),
        num_reduce_partitions: 1,
        coalesced_partitions: None,
        locations: Vec::new(),
        others: vec![ReduceInput {
            shuffle_id: 5,
            num_reduce_partitions: 1,
            coalesced_partitions: None,
            locations: Vec::new(),
        }],
    }
    .into_step(4, "K::V::W::reduce_join")
    .expect("join step");

    sched
        .run_shuffle_map_stage(6, vec![join, map_step(6)], vec![vec![0u8; 8]])
        .await
        .expect("stage");

    let sent = worker.received();
    let payload = ShuffleReducePayload::decode_wire(&sent[0].steps[0].payload).expect("payload");
    assert_eq!(payload.locations, left, "left input locations");
    assert_eq!(payload.others[0].locations, right, "right input locations");
}
