//! Wire contract: schema versions, fixed-width ids, aligned decode, and the fallible
//! worker-side helpers (S4, S11, S12, S13, C8, C15).

use atomic_data::accumulator::{Accumulator, drain_deltas};
use atomic_data::broadcast::{BROADCAST_CACHE_MISS, BroadcastVar};
use atomic_data::distributed::{
    StepKind, TaskEnvelope, TaskResultEnvelope, TaskRuntime, WireDecode, WireEncode,
    WorkerCapabilities,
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
    let mut task = envelope();
    task.version = 1;
    let bytes = task.encode_wire().expect("encode");
    assert!(TaskEnvelope::decode_wire(&bytes).is_err());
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
