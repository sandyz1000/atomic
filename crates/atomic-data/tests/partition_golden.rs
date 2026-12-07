//! Golden partition ids for the RDD hash partitioner.
//!
//! A driver and a worker on different CPU architectures must send a key to the same partition.
//! The hash is `FxHasher` over the key's `Hash` impl, which is plain 64-bit integer arithmetic
//! on every supported target. These vectors pin the 64-bit hash and the partition ids among 7 and
//! 64 partitions for representative keys, so any change in `rustc-hash`, in the key encoding or
//! in the target fails here. The table was produced on aarch64 and checked on x86_64.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::any::Any;

use atomic_data::partitioner::{Partitioner, hash, hash_partition};

/// `(label, hash, partition among 7, partition among 64)`.
type Row = (&'static str, u64, usize, usize);

const GOLDEN: &[Row] = &[
    ("i32 0", 0x0000000000000000, 0, 0),
    ("i32 1", 0xa8b98aa717c4d5eb, 6, 43),
    ("i32 -1", 0x6b467558ecf4b4bb, 6, 59),
    ("i32 42", 0xae70bf694a4b18a9, 6, 41),
    ("i32 max", 0xe1467558ec97ef67, 3, 39),
    ("i64 1", 0xa8b98aa717c4d5eb, 6, 43),
    ("i64 min", 0x0000000002000000, 2, 0),
    ("u64 max", 0x57467558ec3b2a14, 6, 20),
    ("usize 7", 0x9d12ca918e61d971, 0, 49),
    ("isize -3", 0x05d3600ac4b17e3d, 3, 61),
    ("u8 200", 0xd0f45287a1c7201b, 2, 27),
    ("i128 5", 0x885441dff5931a9f, 2, 31),
    ("bool true", 0xa8b98aa717c4d5eb, 6, 43),
    ("char e-acute", 0x90df32113626b37c, 5, 60),
    ("string empty", 0xc15c636231f9c328, 0, 40),
    ("string a", 0x54494a0e72ff0634, 4, 52),
    ("string hello", 0xabfef171d415c070, 3, 48),
    ("string 8 bytes", 0x4ceb3b545f6c13ee, 1, 46),
    ("string 9 bytes", 0xa4e5a55d40c16ae4, 1, 36),
    ("string unicode", 0x8b03dcccc1a613bd, 1, 61),
    ("bytes", 0x0d59c7ad5dc1394b, 4, 11),
    ("vec i32", 0x66a30a673a9d4659, 1, 25),
    ("option none", 0x0000000000000000, 0, 0),
    ("option some", 0xaf0a46bba39f20af, 2, 47),
    ("tuple i32 string", 0x9e5a32dce275a923, 3, 35),
    ("tuple string string", 0x561801926301632d, 5, 45),
    ("tuple mixed ints", 0x844b28032a94c160, 4, 32),
    ("nested tuple", 0xf48e1f4a56802e35, 4, 53),
];

fn row<K: atomic_data::data::Data + std::hash::Hash + Eq>(label: &'static str, key: K) -> Row {
    let p7 = Partitioner::hash::<K>(7)
        .try_get_partition(&key as &dyn Any)
        .unwrap();
    let p64 = Partitioner::hash::<K>(64)
        .try_get_partition(&key as &dyn Any)
        .unwrap();
    assert_eq!(p7, hash_partition(&key, 7).unwrap());
    assert_eq!(p64, hash_partition(&key, 64).unwrap());
    (label, hash(&key), p7, p64)
}

fn rows() -> Vec<Row> {
    vec![
        row("i32 0", 0_i32),
        row("i32 1", 1_i32),
        row("i32 -1", -1_i32),
        row("i32 42", 42_i32),
        row("i32 max", i32::MAX),
        row("i64 1", 1_i64),
        row("i64 min", i64::MIN),
        row("u64 max", u64::MAX),
        row("usize 7", 7_usize),
        row("isize -3", -3_isize),
        row("u8 200", 200_u8),
        row("i128 5", 5_i128),
        row("bool true", true),
        row("char e-acute", '\u{e9}'),
        row("string empty", String::new()),
        row("string a", "a".to_string()),
        row("string hello", "hello".to_string()),
        row("string 8 bytes", "12345678".to_string()),
        row("string 9 bytes", "123456789".to_string()),
        row("string unicode", "h\u{e9}llo \u{4e16}\u{754c}".to_string()),
        row("bytes", vec![0_u8, 1, 2, 255]),
        row("vec i32", vec![1_i32, 2, 3]),
        row("option none", None::<i32>),
        row("option some", Some(3_i32)),
        row("tuple i32 string", (7_i32, "x".to_string())),
        row("tuple string string", ("a".to_string(), "b".to_string())),
        row("tuple mixed ints", (1_u8, 2_u16, 3_u32, 4_u64)),
        row("nested tuple", ((1_i64, 2_i64), "k".to_string())),
    ]
}

#[test]
fn test_golden_partitions() {
    let rows = rows();
    assert_eq!(rows.len(), GOLDEN.len(), "golden table out of sync");
    for (got, want) in rows.iter().zip(GOLDEN) {
        assert_eq!(got, want, "partition of {}", want.0);
    }
}

#[test]
fn test_partition_in_range() {
    for (_, h, p7, p64) in rows() {
        assert!(p7 < 7 && p64 < 64);
        assert_eq!(p7, (h as usize) % 7);
        assert_eq!(p64, (h as usize) % 64);
    }
}
