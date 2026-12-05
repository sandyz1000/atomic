//! Reduce-side fetch after map outputs are lost (T3-01, T3-02).
//!
//! Three stub shuffle servers hold map outputs 0..3. A worker "dies" (its server stops
//! and its tracker slots are cleared, as `remove_worker` does). The reduce-side fetch must
//! then name exactly the lost `map_id`, and after the scheduler recomputes that map task
//! on a live worker the fetch must read every output from its own map id.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_data::distributed::{Step, StepKind, TaskAction, TaskRuntime, WorkerCapabilities};
use atomic_data::shuffle::MapOutputTracker;
use atomic_data::shuffle::error::ShuffleError;
use atomic_data::shuffle::fetcher::ShuffleFetcher;
use atomic_scheduler::DistributedScheduler;
use atomic_simtest::{Behavior, FakeWorker, StubShuffleServer};

const SHUFFLE_ID: usize = 61;
const MAPS: usize = 3;

/// The tracker is process-global and schedulers snapshot it at construction.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn noop_steps() -> Vec<Step> {
    vec![Step {
        task_name: "no.op".to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![],
    }]
}

async fn servers() -> Vec<StubShuffleServer> {
    let mut servers = Vec::new();
    for tag in 0..MAPS as i32 {
        servers.push(StubShuffleServer::spawn(tag).await.expect("stub server"));
    }
    servers
}

fn register_all(tracker: &MapOutputTracker, servers: &[StubShuffleServer]) {
    tracker.register_map_outputs(SHUFFLE_ID, servers.iter().map(|s| Some(s.uri())).collect());
}

/// Kill the worker behind map `k`: clear its slot the way `remove_worker` does.
fn kill(tracker: &MapOutputTracker, servers: &mut [Option<StubShuffleServer>], k: usize) {
    let server = servers[k].take().expect("server alive");
    let port: u16 = server
        .uri()
        .rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .expect("port");
    assert_eq!(tracker.unregister_outputs_on_endpoint("127.0.0.1", port), 1);
    server.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lost_map_named() {
    let _env = ENV_LOCK.lock().await;
    for lost in 0..MAPS {
        let tracker = Arc::new(MapOutputTracker::default());
        let live = servers().await;
        register_all(&tracker, &live);
        let mut live: Vec<Option<StubShuffleServer>> = live.into_iter().map(Some).collect();
        kill(&tracker, &mut live, lost);

        let outcome = ShuffleFetcher::new(Arc::clone(&tracker))
            .fetch_runs::<i32, i32>(SHUFFLE_ID, 0)
            .await;

        match outcome {
            Err(ShuffleError::FetchFailed { map_id, .. }) => {
                assert_eq!(map_id, lost, "the fetch named the wrong map output")
            }
            other => panic!(
                "map {lost} lost: expected FetchFailed, got {:?}",
                other.map(|r| r.len())
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_recompute_reads_own() {
    let _env = ENV_LOCK.lock().await;
    for lost in 0..MAPS {
        let tracker = Arc::new(MapOutputTracker::default());
        atomic_data::env::set_map_output_tracker(Arc::clone(&tracker));

        let live = servers().await;
        register_all(&tracker, &live);
        let mut live: Vec<Option<StubShuffleServer>> = live.into_iter().map(Some).collect();
        kill(&tracker, &mut live, lost);

        // The recomputed map output is served by a fresh server tagged 9.
        let replacement = StubShuffleServer::spawn(9).await.expect("replacement");
        let worker = FakeWorker::spawn(Behavior::succeed_with_uri(replacement.uri()))
            .await
            .expect("fake worker");
        let sched = DistributedScheduler::new(1);
        sched
            .register_worker(
                worker.addr(),
                WorkerCapabilities::new("survivor".to_string(), 2, vec![]),
            )
            .expect("register");
        sched
            .rerun_shuffle_map_partition(SHUFFLE_ID, lost, noop_steps(), vec![])
            .await
            .expect("recompute on a live worker");

        let mut pairs: Vec<(i32, i32)> = ShuffleFetcher::new(Arc::clone(&tracker))
            .fetch::<i32, i32>(SHUFFLE_ID, 0)
            .await
            .expect("every map output is live again")
            .collect();
        pairs.sort_unstable();

        let expected: Vec<(i32, i32)> = (0..MAPS as i32)
            .map(|map| (map, if map as usize == lost { 9 } else { map }))
            .collect();
        assert_eq!(pairs, expected, "map {lost} was recomputed");
        assert_eq!(replacement.requested_maps(), vec![lost]);
    }
}
