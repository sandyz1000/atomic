use super::*;
use atomic_data::distributed::{
    PlatformField, PlatformInfo, ResultStatus, Step, StepKind, TRANSPORT_HEADER_LEN, TaskAction,
    TaskEnvelope, TaskResultEnvelope, TaskRuntime, TransportFrameKind, WireDecode, WireEncode,
    parse_transport_header, try_encode_transport_frame,
};

type AccumulatorDeltas = Vec<(usize, Vec<u8>)>;

#[test]
fn accumulator_sink_merges() {
    let sched = DistributedScheduler::new(4);
    // No sink installed: silently ignored.
    sched.merge_accumulator(&[(1, vec![1])]);

    let seen: Arc<Mutex<AccumulatorDeltas>> = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    sched.set_accumulator_sink(Arc::new(move |deltas| {
        sink_seen.lock().extend_from_slice(deltas);
    }));
    sched.merge_accumulator(&[(7, vec![42])]);
    sched.merge_accumulator(&[]);
    assert_eq!(*seen.lock(), vec![(7, vec![42_u8])]);
}

#[test]
fn drain_idle() {
    let sched = DistributedScheduler::new(4);
    assert_eq!(sched.total_inflight(), 0);
    assert!(sched.drain(Duration::from_millis(100), Duration::from_millis(5)));
}

#[test]
fn drain_timeout() {
    let sched = DistributedScheduler::new(4);
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 31099);
    sched.inflight.insert(addr, Arc::new(AtomicI16::new(1)));
    assert_eq!(sched.total_inflight(), 1);
    assert!(!sched.drain(Duration::from_millis(50), Duration::from_millis(5)));
}

#[test]
fn register_worker_adds() {
    let scheduler = DistributedScheduler::new(4);
    let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 31001);
    scheduler
        .register_worker(
            addr,
            WorkerCapabilities::new("native-1".to_string(), 2, vec![]),
        )
        .expect("register");
    let selected = scheduler.next_executor().expect("should select worker");
    assert_eq!(selected, addr);
}

#[test]
fn scoped_pins_subset() {
    let sched = DistributedScheduler::new(4);
    let all: Vec<_> = (0..3)
        .map(|i| SocketAddrV4::new(Ipv4Addr::LOCALHOST, 32000 + i))
        .collect();
    for (i, addr) in all.iter().enumerate() {
        sched
            .register_worker(*addr, WorkerCapabilities::new(format!("w{i}"), 2, vec![]))
            .expect("register");
    }

    let view = sched.scoped_to(vec![all[0], all[2]]);

    // The view places only on the two scoped endpoints...
    let mut picked = vec![view.next_executor().unwrap(), view.next_executor().unwrap()];
    picked.sort();
    assert_eq!(picked, vec![all[0], all[2]]);
    // ...while still sharing the full capability registry with the parent.
    assert_eq!(view.worker_capabilities.len(), 3);
    assert_eq!(sched.server_uris.lock().len(), 3);
}

#[test]
fn plan_serve_cached() {
    use atomic_data::distributed::{EngineAction, Step, StepKind, TaskAction, TaskRuntime};
    let sched = DistributedScheduler::new(4);
    let ip = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001);
    sched.register_cache_locs(&[(700, 0), (700, 1)], ip);

    let cache_op = Step {
        task_name: String::new(),
        kind: StepKind::Engine(EngineAction::Cache { rdd_id: 700 }),
        runtime: TaskRuntime::Native,
        payload: vec![],
    };
    let map_op = Step {
        task_name: "m".into(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![],
    };
    let steps = vec![map_op.clone(), cache_op];

    match sched.plan_cache_dispatch(&steps, 2) {
        CacheDispatch::Serve {
            rdd_id,
            post_ops,
            locs,
        } => {
            assert_eq!(rdd_id, 700);
            assert!(post_ops.is_empty());
            assert_eq!(locs, vec![ip, ip]);
        }
        other => panic!("expected Serve, got {other:?}"),
    }
    assert_eq!(
        sched.plan_cache_dispatch(&steps, 3),
        CacheDispatch::Recompute
    );
    assert_eq!(
        sched.plan_cache_dispatch(std::slice::from_ref(&map_op), 2),
        CacheDispatch::Recompute
    );
}

#[test]
fn death_clears_cache() {
    let sched = DistributedScheduler::new(4);
    let dead = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001);
    let live = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 11002);
    sched.register_cache_locs(&[(800, 0), (800, 1)], dead);
    sched.register_cache_locs(&[(800, 1)], live);

    sched.remove_worker(dead);

    let locs = sched.cache_endpoints.clone();
    let entry = locs.get(&800).unwrap();
    assert!(entry[0].is_empty(), "dead worker's sole copy removed");
    assert_eq!(entry[1], vec![live], "replica on live worker survives");
}

#[test]
fn unpersist_clears_rdd() {
    let sched = DistributedScheduler::new(4);
    sched.register_cache_locs(
        &[(801, 0)],
        SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001),
    );
    assert!(sched.cache_endpoints.contains_key(&801));
    sched.invalidate_rdd_cache(801);
    assert!(!sched.cache_endpoints.contains_key(&801));
}

#[test]
fn cache_locs_sparse() {
    let scheduler = DistributedScheduler::new(4);
    let ip = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 7), 11007);
    scheduler.register_cache_locs(&[(500, 2), (500, 0)], ip);
    let locs = scheduler.cache_endpoints.clone();
    let entry = locs.get(&500).expect("rdd 500 registered");
    assert_eq!(entry.len(), 3);
    assert_eq!(entry[2], vec![ip]);
    assert_eq!(entry[0], vec![ip]);
    assert!(entry[1].is_empty());
    drop(entry);
    scheduler.register_cache_locs(&[(500, 2)], ip);
    assert_eq!(locs.get(&500).unwrap()[2], vec![ip]);
}

#[test]
fn executor_round_robin() {
    let scheduler = DistributedScheduler::new(4);
    let addr1 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 31011);
    let addr2 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 31012);
    scheduler
        .register_worker(addr1, WorkerCapabilities::new("w1".to_string(), 1, vec![]))
        .expect("register");
    scheduler
        .register_worker(addr2, WorkerCapabilities::new("w2".to_string(), 1, vec![]))
        .expect("register");
    let first = scheduler.next_executor().unwrap();
    let second = scheduler.next_executor().unwrap();
    assert_ne!(first, second);
}

#[tokio::test]
async fn submit_task_roundtrip() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let scheduler = DistributedScheduler::new(4);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let endpoint = listener.local_addr().expect("local addr");
    let endpoint = SocketAddrV4::new(Ipv4Addr::LOCALHOST, endpoint.port());
    scheduler
        .register_worker(
            endpoint,
            WorkerCapabilities::new("w1".to_string(), 1, vec![]),
        )
        .expect("register");

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut header = [0_u8; TRANSPORT_HEADER_LEN];
        socket.read_exact(&mut header).await.expect("read header");
        let (kind, payload_len) = parse_transport_header(&header).expect("parse header");
        assert_eq!(kind, TransportFrameKind::TaskEnvelope);
        let mut payload = vec![0_u8; payload_len];
        socket.read_exact(&mut payload).await.expect("read payload");
        let task = TaskEnvelope::decode_wire(&payload).expect("decode task");
        assert_eq!(task.steps[0].task_name, "mycrate::double");
        let response = TaskResultEnvelope::ok(
            task.run_id,
            task.stage_id,
            task.task_id,
            task.attempt_id,
            task.partition_id,
            "worker-1".to_string(),
            vec![42],
            None,
        );
        let resp_bytes = response.encode_wire().expect("encode response");
        let frame = try_encode_transport_frame(TransportFrameKind::TaskResultEnvelope, &resp_bytes)
            .unwrap();
        socket.write_all(&frame).await.expect("write response");
    });

    let task = TaskEnvelope::new(
        1,
        2,
        3,
        0,
        0,
        "trace-1".to_string(),
        vec![Step {
            task_name: "mycrate::double".to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload: vec![],
        }],
        vec![1, 2, 3],
    );
    let result = scheduler
        .submit_task_to_worker(&task, endpoint)
        .await
        .expect("submit");
    assert_eq!(result.status, ResultStatus::Success);
    assert_eq!(result.data, vec![42]);
    server.await.expect("server join");
}

// G1: report-back state affinity tests.

#[test]
fn state_pin_prefers() {
    let sched = DistributedScheduler::new(4);
    let w1 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001);
    let w2 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 11002);
    sched
        .register_worker(w1, WorkerCapabilities::new("w1".to_string(), 4, vec![]))
        .expect("register");
    sched
        .register_worker(w2, WorkerCapabilities::new("w2".to_string(), 4, vec![]))
        .expect("register");

    // Before any registration: falls back to modulo (shard 0 → index 0).
    let cold = sched.pin_state_shard(0, None);
    assert!(cold.is_some(), "modulo fallback should pick a worker");

    // Register shard 42 on w2.
    sched.register_state_locs(&[42u64], w2);

    // After registration: shard 42 pinned to w2 regardless of index.
    assert_eq!(sched.pin_state_shard(99, Some(42)), Some(w2));
    // Unregistered shard falls back to modulo.
    assert_ne!(sched.pin_state_shard(0, Some(999)), Some(w2));
}

#[test]
fn invalidate_worker_shards() {
    let sched = DistributedScheduler::new(4);
    let w1 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001);
    let w2 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 11002);

    sched.register_state_locs(&[1u64, 2, 3], w1);
    sched.register_state_locs(&[4u64], w2);

    // Invalidate w1.
    sched.invalidate_worker_state(w1);

    // w1's shards are gone.
    assert!(!sched.state_locs.contains_key(&1));
    assert!(!sched.state_locs.contains_key(&2));
    assert!(!sched.state_locs.contains_key(&3));
    // w2's shard is untouched.
    assert_eq!(*sched.state_locs.get(&4).unwrap(), w2);
}

#[test]
fn pin_shard_fallback() {
    let sched = DistributedScheduler::new(4);
    let w1 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 11001);
    let w2 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 11002);
    sched
        .register_worker(w2, WorkerCapabilities::new("w2".to_string(), 4, vec![]))
        .expect("register");

    // Register shard 7 on w1, but w1 is NOT in server_uris (it's "dead").
    sched.register_state_locs(&[7u64], w1);

    // pin_state_shard: w1 is not live → falls back to modulo (w2 at index 0).
    let picked = sched.pin_state_shard(0, Some(7));
    assert_eq!(
        picked,
        Some(w2),
        "should fall back to live worker via modulo"
    );
}

#[test]
fn rejects_closure_tasks() {
    let sched = DistributedScheduler::new(4);
    assert!(
        !sched.supports_closure_tasks(),
        "distributed scheduler must reject closure-backed ResultTask execution"
    );
}

fn envelope_with_ops(steps: Vec<Step>) -> TaskEnvelope {
    TaskEnvelope::new(0, 0, 0, 0, 0, "test".to_string(), steps, Vec::new())
}

#[test]
fn timeout_non_agent() {
    let sched = DistributedScheduler::new(4);
    let task = envelope_with_ops(vec![Step {
        task_name: String::new(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![],
    }]);
    assert_eq!(sched.effective_timeout(&task), sched.task_timeout);
}

mod sim {
    use std::sync::atomic::AtomicI16;

    use atomic_data::task::{PipelineTask, TaskOption};
    use atomic_simtest::{
        Behavior, FailureKind, FakeWorker, noop_steps, noop_task, probe_capabilities,
    };

    use super::*;

    fn caps(id: &str, max_tasks: u16) -> WorkerCapabilities {
        WorkerCapabilities::new(id.to_string(), max_tasks, vec![])
    }

    #[tokio::test]
    async fn test_capacity_queues() {
        let worker = FakeWorker::spawn(Behavior::Slow {
            delay: Duration::from_millis(30),
        })
        .await
        .expect("worker");
        let sched = Arc::new(DistributedScheduler::new(1));
        let _ = sched.register_worker(worker.addr(), caps("w", 2));

        let peak = Arc::new(AtomicI16::new(0));
        let sampler = {
            let sched = Arc::clone(&sched);
            let peak = Arc::clone(&peak);
            tokio::spawn(async move {
                loop {
                    peak.fetch_max(sched.total_inflight() as i16, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
        };
        let submits = (0..8).map(|partition| {
            let sched = Arc::clone(&sched);
            async move { sched.submit_native_task(&noop_task(partition), None).await }
        });
        let results = futures::future::join_all(submits).await;
        sampler.abort();

        for result in &results {
            assert!(result.is_ok(), "a busy pool must queue, got {result:?}");
        }
        assert!(
            peak.load(Ordering::SeqCst) <= 2,
            "in-flight exceeded capacity"
        );
        assert_eq!(worker.task_count(), 8);
    }

    #[test]
    fn test_shuffle_capability() {
        use atomic_data::distributed::{EngineAction, ShuffleMapPayload};
        use atomic_data::partitioner::PartitionerSchema;

        let payload = ShuffleMapPayload {
            type_id: "String::i32".to_string(),
            partitioner_spec: PartitionerSchema::Hash { num_parts: 2 },
        }
        .encode_wire()
        .expect("encode");
        let step = Step {
            task_name: "shuffle-map-0".to_string(),
            kind: StepKind::Engine(EngineAction::ShuffleMap {
                shuffle_id: 0,
                num_output_partitions: 2,
            }),
            runtime: TaskRuntime::Native,
            payload,
        };
        assert_eq!(
            DistributedScheduler::required_capability(&step),
            "shuffle:String::i32"
        );
    }

    /// One failure budget per map partition: stage retries and task retries draw from the
    /// same `max_task_failures`, instead of multiplying.
    #[tokio::test]
    async fn test_map_budget() {
        let worker = FakeWorker::spawn(Behavior::fail(FailureKind::Retryable, "boom"))
            .await
            .expect("worker");
        let sched = DistributedScheduler::new(20).with_max_task_failures(3);
        sched
            .register_worker(worker.addr(), caps("w", 2))
            .expect("register");

        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            sched.run_shuffle_map_stage(78, noop_steps(), vec![Vec::new()]),
        )
        .await
        .expect("retry layers compounded into a hang");

        assert!(matches!(outcome, Err(SchedulerError::MaxTaskFailures(_))));
        assert_eq!(worker.task_count(), 3, "one attempt per allowed failure");
    }

    #[tokio::test]
    async fn test_map_stage_queues() {
        let worker = FakeWorker::spawn(Behavior::Slow {
            delay: Duration::from_millis(20),
        })
        .await
        .expect("worker");
        let sched = DistributedScheduler::new(1);
        sched
            .register_worker(worker.addr(), caps("w", 2))
            .expect("register");

        let partitions = vec![Vec::new(); 10];
        sched
            .run_shuffle_map_stage(77, noop_steps(), partitions)
            .await
            .expect("more map partitions than capacity must queue");

        assert_eq!(worker.task_count(), 10, "no map partition ran twice");
    }

    fn driver(fingerprint: u64) -> DistributedScheduler {
        DistributedScheduler::new(1).with_driver_fingerprint(fingerprint)
    }

    fn endpoint(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
    }

    #[test]
    fn test_mismatch_rejected() {
        let sched = driver(9);
        let _ = sched.register_worker(endpoint(33001), caps("w", 1).with_registry_fingerprint(7));
        assert!(!sched.is_worker_registered(&endpoint(33001)));
    }

    #[test]
    fn test_zero_rejected() {
        let sched = driver(9);
        let _ = sched.register_worker(endpoint(33002), caps("w", 1));
        assert!(!sched.is_worker_registered(&endpoint(33002)));
    }

    #[test]
    fn test_zero_allowed() {
        let sched = driver(9).with_allow_unversioned_workers(true);
        let _ = sched.register_worker(endpoint(33003), caps("w", 1));
        assert!(sched.is_worker_registered(&endpoint(33003)));
    }

    #[test]
    fn test_match_accepted() {
        let sched = driver(9);
        let _ = sched.register_worker(endpoint(33004), caps("w", 1).with_registry_fingerprint(9));
        assert!(sched.is_worker_registered(&endpoint(33004)));
    }

    #[test]
    fn test_unset_driver_accepts() {
        let sched = driver(0);
        let _ = sched.register_worker(endpoint(33005), caps("w", 1));
        assert!(sched.is_worker_registered(&endpoint(33005)));
    }

    fn register_platform(
        sched: &DistributedScheduler,
        port: u16,
        platform: Option<PlatformInfo>,
    ) -> Result<(), SchedulerError> {
        sched.register_worker(endpoint(port), caps("w", 1).with_platform(platform))
    }

    fn changed(edit: impl FnOnce(&mut PlatformInfo)) -> Option<PlatformInfo> {
        let mut platform = PlatformInfo::current();
        edit(&mut platform);
        Some(platform)
    }

    fn rejected_field(result: Result<(), SchedulerError>) -> PlatformField {
        match result {
            Err(SchedulerError::IncompatiblePlatform { mismatch, .. }) => mismatch.field,
            other => panic!("expected IncompatiblePlatform, got {other:?}"),
        }
    }

    #[test]
    fn test_platform_current() {
        let sched = DistributedScheduler::new(1);
        register_platform(&sched, 33010, Some(PlatformInfo::current())).expect("same build");
        assert!(sched.is_worker_registered(&endpoint(33010)));
    }

    #[test]
    fn test_arch_os_allowed() {
        let sched = DistributedScheduler::new(1);
        let other = changed(|p| {
            p.target_arch = "riscv64".into();
            p.target_os = "freebsd".into();
        });
        register_platform(&sched, 33011, other).expect("another target is allowed");
        assert!(sched.is_worker_registered(&endpoint(33011)));
    }

    #[test]
    fn test_mixed_arch_pair() {
        let mut driver = PlatformInfo::current();
        driver.target_arch = "aarch64".into();
        driver.target_os = "macos".into();
        let sched = DistributedScheduler::new(1).with_driver_platform(driver);
        let mut worker = PlatformInfo::current();
        worker.target_arch = "x86_64".into();
        worker.target_os = "linux".into();
        register_platform(&sched, 33012, Some(worker)).expect("aarch64 driver, x86_64 worker");
        assert!(sched.is_worker_registered(&endpoint(33012)));
    }

    #[test]
    fn test_endian_rejected() {
        let sched = DistributedScheduler::new(1);
        let big = changed(|p| p.endian = "big".into());
        assert_eq!(
            rejected_field(register_platform(&sched, 33013, big)),
            PlatformField::Endian
        );
        assert!(!sched.is_worker_registered(&endpoint(33013)));
    }

    #[test]
    fn test_width_rejected() {
        let sched = DistributedScheduler::new(1);
        let narrow = changed(|p| p.pointer_width = 32);
        assert_eq!(
            rejected_field(register_platform(&sched, 33014, narrow)),
            PlatformField::PointerWidth
        );
    }

    #[test]
    fn test_schema_rejected() {
        let sched = DistributedScheduler::new(1);
        let older = changed(|p| p.wire_schema_version -= 1);
        assert_eq!(
            rejected_field(register_platform(&sched, 33015, older)),
            PlatformField::WireSchemaVersion
        );
    }

    #[test]
    fn test_version_rejected() {
        let sched = DistributedScheduler::new(1);
        let other = changed(|p| p.atomic_version = "0.0.1".into());
        assert_eq!(
            rejected_field(register_platform(&sched, 33016, other)),
            PlatformField::AtomicVersion
        );
    }

    #[test]
    fn test_engine_versions_rejected() {
        let sched = DistributedScheduler::new(1);
        let datafusion = changed(|p| p.datafusion_version = "0.0.1".into());
        assert_eq!(
            rejected_field(register_platform(&sched, 33017, datafusion)),
            PlatformField::DatafusionVersion
        );
        let arrow = changed(|p| p.arrow_version = "0.0.1".into());
        assert_eq!(
            rejected_field(register_platform(&sched, 33018, arrow)),
            PlatformField::ArrowVersion
        );
    }

    #[test]
    fn test_mismatch_named() {
        let sched = DistributedScheduler::new(1);
        let big = changed(|p| p.endian = "big".into());
        let err = register_platform(&sched, 33019, big).expect_err("rejected");
        let text = err.to_string();
        assert!(text.contains("endian"), "{text}");
        assert!(text.contains("little") && text.contains("big"), "{text}");
    }

    #[test]
    fn test_no_platform_rejected() {
        let sched = DistributedScheduler::new(1);
        assert!(matches!(
            register_platform(&sched, 33020, None),
            Err(SchedulerError::WorkerRejected { .. })
        ));
        assert!(!sched.is_worker_registered(&endpoint(33020)));
    }

    #[test]
    fn test_no_platform_allowed() {
        let sched = DistributedScheduler::new(1).with_allow_unversioned_workers(true);
        register_platform(&sched, 33021, None).expect("unversioned workers are allowed");
        assert!(sched.is_worker_registered(&endpoint(33021)));
    }

    #[test]
    fn test_allowed_still_checked() {
        let sched = DistributedScheduler::new(1).with_allow_unversioned_workers(true);
        let big = changed(|p| p.endian = "big".into());
        assert_eq!(
            rejected_field(register_platform(&sched, 33022, big)),
            PlatformField::Endian
        );
    }

    #[tokio::test]
    async fn test_handshake_platform() {
        let ok = FakeWorker::builder().spawn().await.expect("worker");
        let big = FakeWorker::builder()
            .platform(changed(|p| p.endian = "big".into()))
            .spawn()
            .await
            .expect("worker");
        let sched = DistributedScheduler::new(1);
        let advertised = probe_capabilities(ok.addr()).await.expect("handshake");
        sched
            .register_worker(ok.addr(), advertised)
            .expect("same platform");
        let advertised = probe_capabilities(big.addr()).await.expect("handshake");
        assert_eq!(
            rejected_field(sched.register_worker(big.addr(), advertised)),
            PlatformField::Endian
        );
    }

    #[tokio::test]
    async fn test_rejected_idle() {
        let worker = FakeWorker::spawn(Behavior::WrongFingerprint(0xBAD))
            .await
            .expect("worker");
        let advertised = probe_capabilities(worker.addr()).await.expect("handshake");
        let sched = driver(9);
        let _ = sched.register_worker(worker.addr(), advertised);

        let outcome = sched.submit_native_task(&noop_task(0), None).await;
        assert!(outcome.is_err(), "no worker is registered");
        assert_eq!(worker.task_count(), 0, "a rejected worker received a task");
    }

    fn completed_event(output_id: usize) -> crate::dag::CompletionEvent {
        let task = PipelineTask::new(
            output_id,
            1,
            1,
            output_id,
            vec![],
            vec![],
            noop_steps(),
            vec![],
            output_id,
            None,
        );
        crate::dag::CompletionEvent {
            task: TaskOption::PipelineTask(task),
            reason: crate::dag::TaskEndReason::Success,
            result: Some(Box::new(Vec::<u8>::new()) as Box<dyn Data>),
        }
    }

    /// The driver blocks its only runtime thread on a dispatch future, as
    /// `Context::run_pending_shuffle_stages` does with `futures::executor::block_on`.
    /// The worker round trip must not need that thread.
    #[test]
    fn test_blocked_driver() {
        let workers = tokio::runtime::Runtime::new().expect("worker runtime");
        let worker = workers
            .block_on(FakeWorker::spawn(Behavior::succeed()))
            .expect("worker");
        let sched = DistributedScheduler::new(0);
        sched
            .register_worker(worker.addr(), caps("w", 2))
            .expect("register");

        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let driver = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("driver runtime");
            let outcome = driver.block_on(async {
                futures::executor::block_on(sched.submit_native_task(&noop_task(0), None))
            });
            let _ = tx.send(outcome.is_ok());
        });
        let finished = rx.recv_timeout(Duration::from_secs(10));
        assert_eq!(finished, Ok(true), "dispatch deadlocked the driver runtime");
    }

    /// A timer must fire while the caller's own runtime is blocked on it.
    #[test]
    fn test_blocked_sleep() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let driver = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("driver runtime");
            driver.block_on(async {
                futures::executor::block_on(crate::dispatch_rt::sleep(Duration::from_millis(10)))
            });
            let _ = tx.send(());
        });
        assert!(
            rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "the timer was bound to the blocked caller runtime"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_wait_yields() {
        let sched = DistributedScheduler::new(1);
        let queues = Arc::clone(sched.state.get_event_queue());
        queues.insert(5, VecDeque::new());
        let producer = {
            let queues = Arc::clone(&queues);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                if let Some(mut queue) = queues.get_mut(&5) {
                    queue.push_back(completed_event(0));
                }
            })
        };
        let got = sched.wait_for_event(5, 2000).await;
        producer.abort();
        assert!(
            got.is_some(),
            "waiting for an event must not block the runtime that produces it"
        );
    }
}
