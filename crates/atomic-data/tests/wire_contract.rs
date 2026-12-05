//! Wire contract: schema versions, fixed-width ids, aligned decode, and the fallible
//! worker-side helpers (S4, S11, S12, S13, C8, C15).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::accumulator::{Accumulator, drain_deltas};
use atomic_data::broadcast::{BROADCAST_CACHE_MISS, BroadcastVar};
use atomic_data::distributed::{
    EngineAction, FetchFailedInfo, PlatformField, PlatformInfo, ReduceKind, ResultStatus,
    ShuffleReducePayload, SqlFailure, SqlFailureKind, SqlStageInputRef, SqlStagePayload,
    SqlTaskLimits, StepKind, TaskEnvelope, TaskResultEnvelope, TaskRuntime, WIRE_SCHEMA_V2,
    WIRE_SCHEMA_V3, WIRE_SCHEMA_V4, WIRE_SCHEMA_V5, WIRE_SCHEMA_V6, WIRE_SCHEMA_VERSION,
    WireDecode, WireEncode, WorkerCapabilities,
};
use atomic_data::error::DataError;
use atomic_data::partitioner::{Partitioner, PartitionerSchema};

fn envelope() -> TaskEnvelope {
    TaskEnvelope::new(1, 2, 3, 0, 4, "t".to_string(), vec![], vec![1, 2, 3])
}

#[test]
fn test_envelope_version_checked() {
    let mut task = envelope();
    task.version = 999;
    let bytes = task.encode_wire().expect("encode");
    assert!(matches!(
        TaskEnvelope::decode_wire(&bytes),
        Err(DataError::UnsupportedWireVersion { found: 999, .. })
    ));
}

#[test]
fn test_result_version_checked() {
    let mut result = TaskResultEnvelope::ok(1, 2, 3, 0, 4, "w".into(), vec![], None);
    result.version = 999;
    let bytes = result.encode_wire().expect("encode");
    assert!(matches!(
        TaskResultEnvelope::decode_wire(&bytes),
        Err(DataError::UnsupportedWireVersion { found: 999, .. })
    ));
}

#[test]
fn test_caps_version_checked() {
    let mut caps = WorkerCapabilities::new("w".into(), 1, vec![]);
    caps.version = 999;
    let bytes = caps.encode_wire().expect("encode");
    assert!(matches!(
        WorkerCapabilities::decode_wire(&bytes),
        Err(DataError::UnsupportedWireVersion { found: 999, .. })
    ));
}

#[test]
fn test_old_schema_rejected() {
    for old in [
        1,
        WIRE_SCHEMA_V2,
        WIRE_SCHEMA_V3,
        WIRE_SCHEMA_V4,
        WIRE_SCHEMA_V5,
    ] {
        let mut task = envelope();
        task.version = old;
        let bytes = task.encode_wire().expect("encode");
        assert!(
            matches!(
                TaskEnvelope::decode_wire(&bytes),
                Err(DataError::UnsupportedWireVersion { found, .. }) if found == old
            ),
            "schema {old} must be rejected"
        );
    }
}

#[test]
fn test_current_schema_v6() {
    assert_eq!(WIRE_SCHEMA_VERSION, WIRE_SCHEMA_V6);
    assert_eq!(envelope().version, 6);
}

#[test]
fn test_reduce_step_roundtrip() {
    let payload = ShuffleReducePayload {
        kind: ReduceKind::Merge {
            merge_task: "m::add".into(),
            zero: Some(vec![0, 0, 0, 0]),
        },
        num_reduce_partitions: 8,
        coalesced_partitions: Some(3),
        locations: vec![Some("http://10.0.0.1:9000".into()), None],
        others: Vec::new(),
    };
    let step = payload.clone().into_step(7, "K::V::reduce_merge").unwrap();
    let task = TaskEnvelope::new(1, 2, 3, 0, 4, "t".into(), vec![step], vec![]);
    let decoded = TaskEnvelope::decode_wire(&task.encode_wire().unwrap()).unwrap();
    let StepKind::Engine(EngineAction::ShuffleReduce {
        shuffle_id,
        reduce_key,
    }) = &decoded.steps[0].kind
    else {
        panic!("not a reduce step: {:?}", decoded.steps[0].kind);
    };
    assert_eq!(
        (*shuffle_id, reduce_key.as_str()),
        (7, "K::V::reduce_merge")
    );
    assert_eq!(
        ShuffleReducePayload::decode_wire(&decoded.steps[0].payload).unwrap(),
        payload
    );
}

#[test]
fn test_join_step_roundtrip() {
    use atomic_data::distributed::{JoinKind, ReduceInput};
    let kinds = [
        ReduceKind::Group,
        ReduceKind::Passthrough,
        ReduceKind::Keys,
        ReduceKind::Sort {
            ascending: true,
            values_only: false,
        },
        ReduceKind::Join(JoinKind::CoGroup),
        ReduceKind::Join(JoinKind::FullOuter),
        ReduceKind::Join(JoinKind::SubtractRows),
        ReduceKind::Join(JoinKind::IntersectKeys),
    ];
    for kind in kinds {
        let payload = ShuffleReducePayload {
            kind,
            num_reduce_partitions: 6,
            coalesced_partitions: None,
            locations: vec![Some("http://10.0.0.1:9000".into())],
            others: vec![ReduceInput {
                shuffle_id: 9,
                num_reduce_partitions: 6,
                coalesced_partitions: Some(2),
                locations: vec![None, Some("http://10.0.0.2:9000".into())],
            }],
        };
        let step = payload
            .clone()
            .into_step(4, "K::V::W::reduce_join")
            .unwrap();
        let task = TaskEnvelope::new(1, 2, 3, 0, 4, "t".into(), vec![step], vec![]);
        let decoded = TaskEnvelope::decode_wire(&task.encode_wire().unwrap()).unwrap();
        assert_eq!(
            ShuffleReducePayload::decode_wire(&decoded.steps[0].payload).unwrap(),
            payload
        );
    }
}

#[test]
fn test_sql_step_roundtrip() {
    let payload = SqlStagePayload {
        stage_id: 2,
        plan_bytes: vec![9; 64],
        output_shuffle_id: Some(11),
        inputs: vec![SqlStageInputRef {
            stage_id: 1,
            shuffle_id: 10,
            locations: vec![Some("http://10.0.0.1:9000".into()), None],
        }],
        limits: SqlTaskLimits {
            memory_bytes: 1 << 20,
            spill_bytes: 0,
            timeout_ms: 5_000,
            max_result_rows: 50,
        },
    };
    let step = payload.clone().into_step().unwrap();
    let task = TaskEnvelope::new(
        1,
        2,
        3,
        0,
        4,
        "t".into(),
        vec![step],
        7_u64.to_le_bytes().to_vec(),
    );
    let decoded = TaskEnvelope::decode_wire(&task.encode_wire().unwrap()).unwrap();
    assert_eq!(
        decoded.steps[0].kind,
        StepKind::Engine(EngineAction::SqlStage)
    );
    assert_eq!(
        SqlStagePayload::decode_wire(&decoded.steps[0].payload).unwrap(),
        payload
    );
}

#[test]
fn test_sql_failure_typed() {
    let failure = SqlFailure::new(SqlFailureKind::Timeout, "stage 3 task 1 exceeded 5s");
    let result = TaskResultEnvelope::fatal_failure(
        1,
        2,
        3,
        0,
        4,
        "w".into(),
        format!("pipeline: {}", failure.to_line()),
    );
    let decoded = TaskResultEnvelope::decode_wire(&result.encode_wire().unwrap()).unwrap();
    assert_eq!(
        SqlFailure::find_in(&decoded.error.expect("error")),
        Some(failure)
    );
}

#[test]
fn test_fetch_failed_status() {
    let info = FetchFailedInfo {
        shuffle_id: 5,
        map_id: 9,
        server_uri: "http://10.0.0.2:7001".into(),
    };
    let result = TaskResultEnvelope::fetch_failed(1, 2, 3, 0, 4, "w".into(), &info);
    let decoded = TaskResultEnvelope::decode_wire(&result.encode_wire().unwrap()).unwrap();
    assert_eq!(decoded.status, ResultStatus::FetchFailed);
    let line = decoded.error.expect("error line");
    assert_eq!(
        FetchFailedInfo::find_in(&format!("wrapped: {line} (retry)")),
        Some(info)
    );
}

#[test]
fn test_fetch_info_absent() {
    assert_eq!(FetchFailedInfo::find_in("some other failure"), None);
    assert_eq!(
        FetchFailedInfo::find_in("atomic-fetch-failed shuffle=x"),
        None
    );
}

#[test]
#[cfg(target_pointer_width = "64")]
fn test_ids_not_truncated() {
    let big = (1_usize << 32) + 7;
    let task = TaskEnvelope::new(big, big, big, big, big, "t".into(), vec![], vec![])
        .with_cache_source(big)
        .with_broadcasts(vec![(big, vec![9])]);
    let decoded = TaskEnvelope::decode_wire(&task.encode_wire().expect("encode")).expect("decode");
    assert_eq!(decoded, task);
    assert_eq!(decoded.partition_id, big);
    assert_eq!(decoded.broadcast_ids, vec![big]);
    assert_eq!(decoded.cache_source, Some(big));
}

#[test]
#[cfg(target_pointer_width = "64")]
fn test_result_ids_wide() {
    let big = (1_usize << 33) + 1;
    let result = TaskResultEnvelope::ok(big, big, big, big, big, "w".into(), vec![], None)
        .with_accumulator_deltas(vec![(big, vec![1, 2])])
        .with_cached_partitions(vec![(big, big + 1)]);
    let decoded =
        TaskResultEnvelope::decode_wire(&result.encode_wire().expect("encode")).expect("decode");
    assert_eq!(decoded, result);
}

#[test]
fn test_engine_ids_wide() {
    use atomic_data::distributed::{EngineAction, Step};
    let big = (1_usize << 32) + 5;
    let step = Step {
        task_name: String::new(),
        kind: StepKind::Engine(EngineAction::ShuffleMap {
            shuffle_id: big,
            num_output_partitions: big,
        }),
        runtime: TaskRuntime::Native,
        payload: vec![],
    };
    let task = TaskEnvelope::new(1, 1, 1, 0, 0, "t".into(), vec![step], vec![]);
    let decoded = TaskEnvelope::decode_wire(&task.encode_wire().expect("encode")).expect("decode");
    assert_eq!(decoded, task);
}

#[test]
fn test_misaligned_decode() {
    let bytes = envelope().encode_wire().expect("encode");
    let mut shifted = vec![0_u8; bytes.len() + 16];
    for offset in 1..16 {
        shifted[offset..offset + bytes.len()].copy_from_slice(&bytes);
        let slice = &shifted[offset..offset + bytes.len()];
        assert_eq!(
            TaskEnvelope::decode_wire(slice).expect("misaligned decode"),
            envelope(),
            "offset {offset}"
        );
    }
}

#[test]
fn test_misaligned_generic() {
    let bytes = vec![1_u32, 2, 3].encode_wire().expect("encode");
    let mut shifted = vec![0_u8; bytes.len() + 1];
    shifted[1..].copy_from_slice(&bytes);
    assert_eq!(
        Vec::<u32>::decode_wire(&shifted[1..]).expect("decode"),
        vec![1, 2, 3]
    );
}

#[test]
fn test_corrupt_bounds_error() {
    let schema = PartitionerSchema::Range {
        num_parts: 3,
        ascending: true,
        bounds_bytes: vec![0xFF; 5],
    };
    assert!(schema.into_partitioner::<i32>().is_err());
}

#[test]
fn test_bounds_count_mismatch() {
    let bounds = vec![1_i32, 5].encode_wire().expect("encode");
    let schema = PartitionerSchema::Range {
        num_parts: 9,
        ascending: true,
        bounds_bytes: bounds,
    };
    assert!(schema.into_partitioner::<i32>().is_err());
}

#[test]
fn test_range_roundtrip() {
    let partitioner = Partitioner::try_range(vec![3_i32, 7], true).expect("range");
    let rebuilt = partitioner
        .to_spec()
        .into_partitioner::<i32>()
        .expect("rebuild");
    for key in [1_i32, 3, 6, 7, 100] {
        assert_eq!(
            partitioner.try_get_partition(&key).expect("original"),
            rebuilt.try_get_partition(&key).expect("rebuilt")
        );
    }
}

#[test]
fn test_key_mismatch_error() {
    let hash = Partitioner::hash::<i32>(4);
    assert!(hash.try_get_partition(&"text".to_string()).is_err());
    let range = Partitioner::try_range(vec![1_i32, 5], true).expect("range");
    assert!(range.try_get_partition(&"text".to_string()).is_err());
}

#[test]
fn test_accumulator_adds_merge() {
    let _ = drain_deltas();
    let acc = Accumulator::<i64>::new(424_242);
    acc.try_add(1).expect("add");
    acc.try_add(2).expect("add");
    let total: i64 = drain_deltas()
        .into_iter()
        .filter(|(id, _)| *id == 424_242)
        .map(|(_, bytes)| i64::decode_wire(&bytes).expect("decode"))
        .sum();
    assert_eq!(total, 3, "both adds must reach the driver");
}

#[test]
fn test_broadcast_miss_error() {
    let err = BroadcastVar::<i32>::new(987_654)
        .try_value()
        .expect_err("uncached id");
    assert!(err.to_string().contains(BROADCAST_CACHE_MISS));
}

#[test]
fn test_platform_roundtrip() {
    let caps = WorkerCapabilities::new("w".into(), 1, vec![]);
    let decoded =
        WorkerCapabilities::decode_wire(&caps.encode_wire().expect("encode")).expect("decode");
    assert_eq!(decoded.platform, Some(PlatformInfo::current()));
}

#[test]
fn test_platform_current() {
    let platform = PlatformInfo::current();
    assert_eq!(platform.endian, "little");
    assert_eq!(platform.pointer_width, 64);
    assert_eq!(platform.wire_schema_version, WIRE_SCHEMA_VERSION);
    assert_eq!(platform.arrow_version, arrow::ARROW_VERSION);
    assert!(!platform.datafusion_version.is_empty());
    assert_ne!(
        platform.datafusion_version, "unknown",
        "built inside the workspace"
    );
}

#[test]
fn test_platform_target_free() {
    let driver = PlatformInfo::current();
    let mut worker = driver.clone();
    worker.target_arch = "x86_64".into();
    worker.target_os = "linux".into();
    assert!(driver.check_compatible(&worker).is_ok());
    worker.endian = "big".into();
    let mismatch = driver
        .check_compatible(&worker)
        .expect_err("endian differs");
    assert_eq!(mismatch.field, PlatformField::Endian);
}

#[test]
fn test_caps_json_unversioned() {
    let caps = WorkerCapabilities::new("w".into(), 1, vec![]);
    let mut json = serde_json::to_value(&caps).expect("json");
    json.as_object_mut().expect("object").remove("platform");
    let decoded: WorkerCapabilities = serde_json::from_value(json).expect("old registration body");
    assert_eq!(decoded.platform, None);
}
