use rkyv::{de::pooling::Pool, rancor::Error, ser::allocator::ArenaHandle, util::AlignedVec};

mod capabilities;
mod envelope;
mod sql_stage;
mod transport;
mod wire;
pub mod wire_arrow;

pub use capabilities::*;
pub use envelope::*;
pub use sql_stage::*;
pub use transport::*;
pub use wire::*;

pub type RkyvWireSerializer<'a> =
    rkyv::api::high::HighSerializer<AlignedVec, ArenaHandle<'a>, Error>;
pub type RkyvWireValidator<'a> = rkyv::api::high::HighValidator<'a, Error>;
pub type RkyvWireStrategy = rkyv::rancor::Strategy<Pool, Error>;

/// Wire schema 2: ids and counts are fixed-width 64-bit integers ([`WireUsize`]); schema 1
/// archived them as 32-bit and truncated larger values without an error.
pub const WIRE_SCHEMA_V2: u16 = 2;

/// Wire schema 3: adds `EngineAction::ShuffleReduce`, its payload types, and
/// `ResultStatus::FetchFailed`.
pub const WIRE_SCHEMA_V3: u16 = 3;

/// Wire schema 4: adds `EngineAction::SqlStage` and its payload types.
pub const WIRE_SCHEMA_V4: u16 = 4;

/// Wire schema 5: `WorkerCapabilities` carries a [`PlatformInfo`], the build and platform the
/// driver checks at registration.
pub const WIRE_SCHEMA_V5: u16 = 5;

/// Wire schema 6: `ShuffleReducePayload` carries extra inputs (`others`), and `ReduceKind`
/// gains `Passthrough`, `Sort`, `Keys` and `Join` with `JoinKind`, so a reduce task can read
/// two shuffles and run sorts, joins and set operations on workers.
pub const WIRE_SCHEMA_V6: u16 = 6;

/// The schema version this build writes and the only one it accepts on decode.
pub const WIRE_SCHEMA_VERSION: u16 = WIRE_SCHEMA_V6;

/// Decode an rkyv-encoded value from a byte slice.
pub fn decode_payload<T: WireDecode>(bytes: &[u8]) -> crate::error::DataResult<T> {
    T::decode_wire(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_envelope_roundtrip() {
        let steps = vec![Step {
            task_name: "mycrate::double".to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload: vec![],
        }];
        let envelope =
            TaskEnvelope::new(1, 2, 3, 0, 4, "trace-1".to_string(), steps, vec![1, 2, 3]);
        let bytes = envelope.encode_wire().expect("serialize envelope");
        let decoded = TaskEnvelope::decode_wire(&bytes).expect("deserialize envelope");
        assert_eq!(decoded.steps.len(), 1);
        assert_eq!(decoded.steps[0].task_name, "mycrate::double");
        assert_eq!(decoded.steps[0].kind, StepKind::Task(TaskAction::Map));
        assert_eq!(decoded.data, vec![1, 2, 3]);
    }

    #[test]
    fn task_result_roundtrip() {
        let result =
            TaskResultEnvelope::ok(1, 2, 3, 0, 0, "worker-1".to_string(), vec![4, 5, 6], None);
        let bytes = result.encode_wire().expect("serialize result");
        let decoded = TaskResultEnvelope::decode_wire(&bytes).expect("deserialize result");
        assert_eq!(decoded.status, ResultStatus::Success);
        assert_eq!(decoded.data, vec![4, 5, 6]);
        assert_eq!(decoded.worker_id, "worker-1");
    }

    #[test]
    fn fold_action_roundtrip() {
        let steps = vec![Step {
            task_name: "mycrate::sum".to_string(),
            kind: StepKind::Task(TaskAction::Fold),
            runtime: TaskRuntime::Native,
            payload: 0_i32.to_le_bytes().to_vec(),
        }];
        let envelope =
            TaskEnvelope::new(1, 2, 3, 0, 4, "trace-2".to_string(), steps, vec![1, 2, 3]);
        let bytes = envelope.encode_wire().expect("serialize");
        let decoded = TaskEnvelope::decode_wire(&bytes).expect("deserialize");
        assert_eq!(decoded.steps[0].kind, StepKind::Task(TaskAction::Fold));
        assert_eq!(decoded.steps[0].payload, 0_i32.to_le_bytes().to_vec());
    }

    #[test]
    fn shuffle_map_ids() {
        let steps = vec![Step {
            task_name: "sys.shuffle_map".to_string(),
            kind: StepKind::Engine(EngineAction::ShuffleMap {
                shuffle_id: 7,
                num_output_partitions: 4,
            }),
            runtime: TaskRuntime::Native,
            payload: vec![],
        }];
        let envelope = TaskEnvelope::new(1, 2, 3, 0, 4, "trace-3".to_string(), steps, vec![]);
        let bytes = envelope.encode_wire().expect("serialize");
        let decoded = TaskEnvelope::decode_wire(&bytes).expect("deserialize");
        assert!(matches!(
            decoded.steps[0].kind,
            StepKind::Engine(EngineAction::ShuffleMap {
                shuffle_id: 7,
                num_output_partitions: 4
            })
        ));
    }

    #[test]
    fn pipeline_roundtrip() {
        let steps = vec![
            Step {
                task_name: "myapp::double".to_string(),
                kind: StepKind::Task(TaskAction::Map),
                runtime: TaskRuntime::Native,
                payload: vec![],
            },
            Step {
                task_name: "myapp::is_positive".to_string(),
                kind: StepKind::Task(TaskAction::Filter),
                runtime: TaskRuntime::Native,
                payload: vec![],
            },
            Step {
                task_name: "myapp::add".to_string(),
                kind: StepKind::Task(TaskAction::Fold),
                runtime: TaskRuntime::Native,
                payload: 0_i32.to_le_bytes().to_vec(),
            },
        ];
        let envelope = TaskEnvelope::new(1, 2, 3, 0, 0, "trace-multi".to_string(), steps, vec![]);
        let bytes = envelope.encode_wire().expect("serialize");
        let decoded = TaskEnvelope::decode_wire(&bytes).expect("deserialize");
        assert_eq!(decoded.steps.len(), 3);
        assert_eq!(decoded.steps[0].task_name, "myapp::double");
        assert_eq!(decoded.steps[1].kind, StepKind::Task(TaskAction::Filter));
        assert_eq!(decoded.steps[2].task_name, "myapp::add");
    }

    #[test]
    fn default_runtime_native() {
        let op = Step {
            task_name: "x".to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::default(),
            payload: vec![],
        };
        assert_eq!(op.runtime, TaskRuntime::Native);
    }

    #[test]
    fn native_runtime_roundtrip() {
        let steps = vec![Step {
            task_name: "x".to_string(),
            kind: StepKind::Task(TaskAction::Map),
            runtime: TaskRuntime::Native,
            payload: vec![],
        }];
        let envelope = TaskEnvelope::new(1, 2, 3, 0, 0, "t".to_string(), steps, vec![]);
        let bytes = envelope.encode_wire().unwrap();
        let decoded = TaskEnvelope::decode_wire(&bytes).unwrap();
        assert_eq!(decoded.steps[0].runtime, TaskRuntime::Native);
    }

    #[test]
    fn task_action_exhaustive() {
        let action = TaskAction::Map;
        let _ = match action {
            TaskAction::Map
            | TaskAction::Filter
            | TaskAction::FlatMap
            | TaskAction::Fold
            | TaskAction::Reduce
            | TaskAction::Aggregate
            | TaskAction::Collect
            | TaskAction::MapPartitions
            | TaskAction::Foreach => true,
        };
    }

    #[test]
    fn step_kind_exhaustive() {
        let step = EngineAction::ReadFileSplit;
        let _ = match step {
            EngineAction::ShuffleMap { .. }
            | EngineAction::Cache { .. }
            | EngineAction::ReadFileSplit
            | EngineAction::MergeState { .. }
            | EngineAction::ShuffleReduce { .. }
            | EngineAction::SqlStage
            | EngineAction::CombineByKey { .. } => true,
            #[cfg(feature = "kafka")]
            EngineAction::KafkaConsume => true,
        };
    }

    #[test]
    fn worker_caps_roundtrip() {
        let steps = vec!["myapp::double".to_string(), "myapp::sum".to_string()];
        let caps = WorkerCapabilities::new("worker-42".to_string(), 8, steps.clone());
        let bytes = caps.encode_wire().expect("serialize caps");
        let decoded = WorkerCapabilities::decode_wire(&bytes).expect("deserialize caps");
        assert_eq!(decoded.worker_id, "worker-42");
        assert_eq!(decoded.max_tasks, 8);
        assert_eq!(decoded.registered_ops, steps);
    }

    #[test]
    fn legacy_frames_rejected() {
        assert!(TransportFrameKind::try_from(1).is_err());
        assert!(TransportFrameKind::try_from(2).is_err());
    }

    #[test]
    fn rkyv_codec_roundtrip() {
        let encoded = vec![1_u32, 2, 3].encode_wire().expect("serialize values");
        let decoded = Vec::<u32>::decode_wire(&encoded).expect("deserialize values");
        assert_eq!(decoded, vec![1, 2, 3]);
    }
}
