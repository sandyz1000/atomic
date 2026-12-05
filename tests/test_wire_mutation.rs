//! Deterministic mutation pass over the wire decoders (T5, the stable-toolchain companion to
//! the `fuzz/` targets): every truncation and every single-byte corruption of a valid message
//! must decode to a value or an error, never panic, and header parsing must never accept a
//! length above the cap.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use atomic_data::distributed::{
    MAX_FRAME_LEN, Step, StepKind, TRANSPORT_HEADER_LEN, TaskAction, TaskEnvelope,
    TaskResultEnvelope, TaskRuntime, TransportFrameKind, WireDecode, WireEncode,
    WorkerCapabilities, parse_transport_header, try_encode_transport_frame,
};

fn sample_task() -> TaskEnvelope {
    let steps = vec![Step {
        task_name: "demo::double".to_string(),
        kind: StepKind::Task(TaskAction::Map),
        runtime: TaskRuntime::Native,
        payload: vec![1, 2, 3],
    }];
    TaskEnvelope::new(1, 2, 3, 0, 4, "trace".to_string(), steps, vec![9; 32])
        .with_broadcasts(vec![(5, vec![1, 2])])
}

fn sample_result() -> TaskResultEnvelope {
    TaskResultEnvelope::ok(1, 2, 3, 0, 4, "w".to_string(), vec![7; 16], None)
        .with_accumulator_deltas(vec![(1, vec![1])])
        .with_cached_partitions(vec![(2, 3)])
}

fn mutations(valid: &[u8]) -> Vec<Vec<u8>> {
    let mut all = Vec::new();
    for len in 0..valid.len() {
        all.push(valid[..len].to_vec());
    }
    for index in 0..valid.len() {
        for flip in [0x01_u8, 0x80, 0xFF] {
            let mut copy = valid.to_vec();
            copy[index] ^= flip;
            all.push(copy);
        }
    }
    all
}

#[test]
fn test_task_mutations() {
    let valid = sample_task().encode_wire().expect("encode");
    assert!(TaskEnvelope::decode_wire(&valid).is_ok());
    for bytes in mutations(&valid) {
        let _ = TaskEnvelope::decode_wire(&bytes);
    }
}

#[test]
fn test_result_mutations() {
    let valid = sample_result().encode_wire().expect("encode");
    assert!(TaskResultEnvelope::decode_wire(&valid).is_ok());
    for bytes in mutations(&valid) {
        let _ = TaskResultEnvelope::decode_wire(&bytes);
    }
}

#[test]
fn test_caps_mutations() {
    let caps = WorkerCapabilities::new("worker".to_string(), 4, vec!["a".into(), "b".into()]);
    let valid = caps.encode_wire().expect("encode");
    assert!(WorkerCapabilities::decode_wire(&valid).is_ok());
    for bytes in mutations(&valid) {
        let _ = WorkerCapabilities::decode_wire(&bytes);
    }
}

#[test]
fn test_header_mutations() {
    let frame = try_encode_transport_frame(TransportFrameKind::TaskEnvelope, b"payload").unwrap();
    let header: [u8; TRANSPORT_HEADER_LEN] = frame[..TRANSPORT_HEADER_LEN]
        .try_into()
        .expect("header length");
    for index in 0..TRANSPORT_HEADER_LEN {
        for value in 0..=u8::MAX {
            let mut copy = header;
            copy[index] = value;
            if let Ok((_, len)) = parse_transport_header(&copy) {
                assert!(len <= MAX_FRAME_LEN, "accepted a {len} byte frame");
            }
        }
    }
}
