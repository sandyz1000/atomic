//! Golden wire bytes: the rkyv layout must be identical on every supported target.
//!
//! Each sample below is encoded and compared with the bytes committed here. A target, an rkyv
//! feature or a type change that alters the layout fails this test. The bytes were produced on
//! aarch64 and checked on x86_64.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{
    JoinKind, PlatformInfo, ReduceInput, ReduceKind, ShuffleReducePayload, SqlStageInputRef,
    SqlStagePayload, SqlTaskLimits, Step, StepKind, TaskAction, TaskEnvelope, TaskResultEnvelope,
    TaskRuntime, WireDecode, WireEncode, WorkerCapabilities,
};

fn platform() -> PlatformInfo {
    PlatformInfo {
        target_arch: "aarch64".into(),
        target_os: "macos".into(),
        endian: "little".into(),
        pointer_width: 64,
        atomic_version: "0.1.0".into(),
        datafusion_version: "54.1.0".into(),
        arrow_version: "58.4.0".into(),
        wire_schema_version: 6,
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn samples() -> Vec<(&'static str, Vec<u8>)> {
    let steps = vec![Step {
        task_name: "demo::double::0123456789abcdef".to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![9, 8, 7],
    }];
    let envelope = TaskEnvelope::new(
        1,
        2,
        3,
        0,
        4,
        "trace-1".to_string(),
        steps,
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
    );
    let ok = TaskResultEnvelope::ok(1, 2, 3, 0, 4, "w-1".to_string(), vec![4, 5, 6], None);
    let failed = TaskResultEnvelope::fatal_failure(1, 2, 3, 0, 4, "w-1".into(), "boom".to_string());
    let mut caps = WorkerCapabilities::new("worker-42".to_string(), 8, vec!["demo::double".into()])
        .with_registry_fingerprint(0xfeed_beef_0123_4567);
    caps.platform = Some(platform());
    caps.shuffle_server_port = Some(7001);
    let reduce = ShuffleReducePayload {
        kind: ReduceKind::Merge {
            merge_task: "m::add".into(),
            zero: Some(vec![0, 0, 0, 0]),
        },
        num_reduce_partitions: 8,
        coalesced_partitions: Some(3),
        locations: vec![Some("http://10.0.0.1:9000".into()), None],
        others: Vec::new(),
    };
    let join = ShuffleReducePayload {
        kind: ReduceKind::Join(JoinKind::LeftOuter),
        num_reduce_partitions: 8,
        coalesced_partitions: None,
        locations: vec![Some("http://10.0.0.1:9000".into())],
        others: vec![ReduceInput {
            shuffle_id: 12,
            num_reduce_partitions: 8,
            coalesced_partitions: None,
            locations: vec![None, Some("http://10.0.0.2:9000".into())],
        }],
    };
    let sort = ShuffleReducePayload {
        kind: ReduceKind::Sort {
            ascending: false,
            values_only: true,
        },
        num_reduce_partitions: 4,
        coalesced_partitions: None,
        locations: Vec::new(),
        others: Vec::new(),
    };
    let sql = SqlStagePayload {
        stage_id: 2,
        plan_bytes: vec![9; 12],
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
    vec![
        ("task_envelope", envelope.encode_wire().expect("encode")),
        ("result_ok", ok.encode_wire().expect("encode")),
        ("result_failed", failed.encode_wire().expect("encode")),
        ("worker_capabilities", caps.encode_wire().expect("encode")),
        ("reduce_payload", reduce.encode_wire().expect("encode")),
        ("reduce_join_payload", join.encode_wire().expect("encode")),
        ("reduce_sort_payload", sort.encode_wire().expect("encode")),
        ("sql_payload", sql.encode_wire().expect("encode")),
        (
            "wire_scalars",
            (
                vec![1_u16, 2],
                vec![(7_u64, "k".to_string())],
                -5_i64,
                Some(1.5_f64),
                true,
            )
                .encode_wire()
                .expect("encode"),
        ),
    ]
}

const GOLDEN: &[(&str, &str)] = &[
    (
        "task_envelope",
        "64656d6f3a3a646f75626c653a3a30313233343536373839616263646566090807000000000000009e000000d8ffffff0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000c2ffffff03000000000000000102030405060708090000000000000006000000000000000100000000000000020000000000000003000000000000000000000000000000040000000000000074726163652d31ff78ffffff01000000b0ffffff09000000b8ffffff00000000b0ffffff0000000000000000000000000000000000000000",
    ),
    (
        "result_ok",
        "040506000000000006000000000000000100000000000000020000000000000003000000000000000000000000000000040000000000000000000000c4ffffff03000000000000000000000000000000772d31ffffffffff000000000000000000000000a4ffffff000000009cffffff0000000094ffffff0000000000000000",
    ),
    (
        "result_failed",
        "06000000000000000100000000000000020000000000000003000000000000000000000000000000040000000000000002000000ccffffff0000000001000000626f6f6dffffffff772d31ffffffffff000000000000000000000000a4ffffff000000009cffffff0000000094ffffff0000000000000000",
    ),
    (
        "worker_capabilities",
        "776f726b65722d343264656d6f3a3a646f75626c650000008c000000f1ffffff0600000089000000dcffffff08000000e8ffffff010000000100591b0000000067452301efbeedfe0100000061617263683634ff6d61636f73ffffff6c6974746c65ffff40000000302e312e30ffffff35342e312e30ffff35382e342e30ffff0600000000000000",
    ),
    (
        "reduce_payload",
        "00000000687474703a2f2f31302e302e302e313a393030300100000094000000e8ffffff000000000000000000000000000000006d3a3a616464ffff01000000c0ffffff04000000080000000000000001000000000000000300000000000000b8ffffff02000000c8ffffff00000000",
    ),
    (
        "reduce_join_payload",
        "687474703a2f2f31302e302e302e313a393030300100000094000000e8ffffff687474703a2f2f31302e302e302e323a393030300000000000000000000000000100000094000000dcffffff000000000c00000000000000080000000000000000000000000000000000000000000000c4ffffff020000000502000000000000000000000000000000000000000000000800000000000000000000000000000000000000000000006cffffff01000000a0ffffff01000000",
    ),
    (
        "reduce_sort_payload",
        "030001000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000d0ffffff00000000c8ffffff00000000",
    ),
    (
        "sql_payload",
        "090909090909090909090909687474703a2f2f31302e302e302e313a393030300100000094000000e8ffffff00000000000000000000000001000000000000000a00000000000000d8ffffff0200000002000000acffffff0c0000000000000001000000000000000b00000000000000c8ffffff010000000000100000000000000000000000000088130000000000003200000000000000",
    ),
    (
        "wire_scalars",
        "010002000000000007000000000000006bffffffffffffffe8ffffff02000000e8ffffff01000000fbffffffffffffff0100000000000000000000000000f83f0100000000000000",
    ),
];

#[test]
fn test_golden_bytes() {
    let samples = samples();
    assert_eq!(samples.len(), GOLDEN.len(), "golden table out of sync");
    for ((name, bytes), (golden_name, golden)) in samples.iter().zip(GOLDEN) {
        assert_eq!(name, golden_name);
        assert_eq!(&hex(bytes), golden, "wire bytes of {name}");
    }
}

#[test]
fn test_golden_decodes() {
    for (name, hex_bytes) in GOLDEN {
        let bytes: Vec<u8> = (0..hex_bytes.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex_bytes[i..i + 2], 16).expect("hex"))
            .collect();
        match *name {
            "task_envelope" => {
                let decoded = TaskEnvelope::decode_wire(&bytes).expect("decode");
                assert_eq!(decoded.steps[0].task_name, "demo::double::0123456789abcdef");
            }
            "worker_capabilities" => {
                let decoded = WorkerCapabilities::decode_wire(&bytes).expect("decode");
                assert_eq!(decoded.platform, Some(platform()));
                assert_eq!(decoded.registry_fingerprint, 0xfeed_beef_0123_4567);
            }
            _ => {}
        }
    }
}
