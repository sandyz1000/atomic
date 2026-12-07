//! The stage bucket hash must give one answer on every target.
//!
//! Two kinds of evidence stand in for a mixed-architecture run. The golden table pins the exact
//! 64-bit hash and the buckets for 7 and 64 of representative values, so a build on any target
//! that disagrees fails here. The reference implementation below is written independently from
//! the specification in the module docs, on scalar values, and is compared with the vectorized
//! implementation over random arrays of every supported type, including sliced ones.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use atomic_sql::stages::{StableHashError, bucket_for, stable_hash_arrays, supports_stable_hash};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, DictionaryArray,
    DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray,
    DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int32Builder, Int64Array, IntervalDayTimeArray,
    IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, MapBuilder, NullArray, PrimitiveArray, StringArray, StringBuilder,
    StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Fields, Int8Type, Int32Type, Int64Type, TimeUnit,
    UInt16Type, i256,
};
use datafusion::common::ScalarValue;

fn hash_of(columns: &[ArrayRef]) -> u64 {
    let rows = columns.first().map_or(0, |c| c.len());
    stable_hash_arrays(columns, rows).expect("hash")[0]
}

fn ints(values: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strs(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn list_i32(rows: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows))
}

/// One row per entry: `(name, key columns)`.
fn golden_inputs() -> Vec<(&'static str, Vec<ArrayRef>)> {
    let struct_fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let struct_row = StructArray::new(
        struct_fields,
        vec![
            Arc::new(Int32Array::from(vec![Some(7)])),
            Arc::new(StringArray::from(vec![Some("x")])),
        ],
        None,
    );
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_value(9);
    map.append(true).expect("map row");
    let dict = DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(1)]),
        Arc::new(StringArray::from(vec!["skip", "hello"])),
    );
    let float16 = cast(&Float32Array::from(vec![1.5_f32]), &DataType::Float16).expect("f16");
    let big = i256::from_parts(5, 7);
    let decimal256 = Decimal256Array::from(vec![Some(big)])
        .with_precision_and_scale(60, 2)
        .expect("decimal256");
    let decimal128 = |v: i128| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(vec![Some(v)])
                .with_precision_and_scale(38, 2)
                .expect("decimal128"),
        )
    };
    vec![
        ("int8_5", vec![Arc::new(Int8Array::from(vec![5]))]),
        ("int32_5", vec![Arc::new(Int32Array::from(vec![5]))]),
        ("int64_5", vec![ints(&[Some(5)])]),
        ("int64_neg1", vec![ints(&[Some(-1)])]),
        ("int64_min", vec![ints(&[Some(i64::MIN)])]),
        (
            "uint64_max",
            vec![Arc::new(UInt64Array::from(vec![u64::MAX]))],
        ),
        ("uint8_200", vec![Arc::new(UInt8Array::from(vec![200]))]),
        ("bool_true", vec![Arc::new(BooleanArray::from(vec![true]))]),
        (
            "bool_false",
            vec![Arc::new(BooleanArray::from(vec![false]))],
        ),
        ("f64_1_5", vec![Arc::new(Float64Array::from(vec![1.5]))]),
        (
            "f64_neg_zero",
            vec![Arc::new(Float64Array::from(vec![-0.0]))],
        ),
        ("f64_zero", vec![Arc::new(Float64Array::from(vec![0.0]))]),
        (
            "f64_nan",
            vec![Arc::new(Float64Array::from(vec![f64::NAN]))],
        ),
        ("f32_1_5", vec![Arc::new(Float32Array::from(vec![1.5_f32]))]),
        ("f16_1_5", vec![float16]),
        ("date32", vec![Arc::new(Date32Array::from(vec![19_000]))]),
        (
            "date64",
            vec![Arc::new(Date64Array::from(vec![1_641_600_000_000]))],
        ),
        (
            "timestamp_ms_utc",
            vec![Arc::new(
                TimestampMillisecondArray::from(vec![1_700_000_000_123]).with_timezone("UTC"),
            )],
        ),
        (
            "timestamp_ns",
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                1_700_000_000_123_456_789,
            ]))],
        ),
        (
            "time64_us",
            vec![Arc::new(Time64MicrosecondArray::from(vec![86_399_999_999]))],
        ),
        ("decimal128_small", vec![decimal128(12_345)]),
        ("decimal128_big", vec![decimal128(i128::MAX - 3)]),
        ("decimal256_big", vec![Arc::new(decimal256)]),
        ("utf8_empty", vec![strs(&[Some("")])]),
        ("utf8_a", vec![strs(&[Some("a")])]),
        ("utf8_8_bytes", vec![strs(&[Some("12345678")])]),
        ("utf8_9_bytes", vec![strs(&[Some("123456789")])]),
        (
            "utf8_unicode",
            vec![strs(&[Some("h\u{e9}llo \u{4e16}\u{754c} \u{1f980}")])],
        ),
        (
            "large_utf8_a",
            vec![Arc::new(LargeStringArray::from(vec!["a"]))],
        ),
        (
            "utf8_view_a",
            vec![Arc::new(StringViewArray::from(vec!["a"]))],
        ),
        (
            "binary_bytes",
            vec![Arc::new(BinaryArray::from_vec(vec![
                &[0u8, 1, 2, 255, 254][..],
            ]))],
        ),
        ("null_int64", vec![ints(&[None])]),
        ("null_utf8", vec![strs(&[None])]),
        ("dictionary_hello", vec![Arc::new(dict)]),
        ("utf8_hello", vec![strs(&[Some("hello")])]),
        ("struct_7_x", vec![Arc::new(struct_row)]),
        (
            "list_1_2_3",
            vec![list_i32(vec![Some(vec![Some(1), Some(2), Some(3)])])],
        ),
        ("list_empty", vec![list_i32(vec![Some(vec![])])]),
        ("list_null", vec![list_i32(vec![None])]),
        (
            "list_with_null",
            vec![list_i32(vec![Some(vec![Some(1), None])])],
        ),
        (
            "fixed_list_1_2",
            vec![Arc::new(FixedSizeListArray::from_iter_primitive::<
                Int32Type,
                _,
                _,
            >(
                vec![Some(vec![Some(1), Some(2)])], 2
            ))],
        ),
        ("map_k_9", vec![Arc::new(map.finish())]),
        ("two_cols_1_x", vec![ints(&[Some(1)]), strs(&[Some("x")])]),
        ("two_cols_x_1", vec![strs(&[Some("x")]), ints(&[Some(1)])]),
        (
            "three_cols_with_null",
            vec![
                ints(&[Some(1)]),
                strs(&[None]),
                Arc::new(Float64Array::from(vec![2.5])),
            ],
        ),
    ]
}

/// `(name, hash, bucket among 7, bucket among 64)`.
const GOLDEN: &[(&str, u64, usize, usize)] = &[
    ("int8_5", 0x30336f9c0636dca3, 1, 12),
    ("int32_5", 0x30336f9c0636dca3, 1, 12),
    ("int64_5", 0x30336f9c0636dca3, 1, 12),
    ("int64_neg1", 0x216fe887bb920fa8, 0, 8),
    ("int64_min", 0x4e2d3eca7f4fac7c, 2, 19),
    ("uint64_max", 0x216fe887bb920fa8, 0, 8),
    ("uint8_200", 0xbe5d382cc72a098a, 5, 47),
    ("bool_true", 0x0c6eb782392e3c9e, 0, 3),
    ("bool_false", 0xa3398e936cf02273, 4, 40),
    ("f64_1_5", 0xcfd5f029cc349d13, 5, 51),
    ("f64_neg_zero", 0xa3398e936cf02273, 4, 40),
    ("f64_zero", 0xa3398e936cf02273, 4, 40),
    ("f64_nan", 0xe2b1364d3066a0ff, 6, 56),
    ("f32_1_5", 0xcfd5f029cc349d13, 5, 51),
    ("f16_1_5", 0xcfd5f029cc349d13, 5, 51),
    ("date32", 0x5b221f540c614278, 2, 22),
    ("date64", 0xee50f0df8f601662, 6, 59),
    ("timestamp_ms_utc", 0xaee4cbabc3cfb315, 4, 43),
    ("timestamp_ns", 0x57e363c1420475ff, 2, 21),
    ("time64_us", 0x5ff1171b24a63913, 2, 23),
    ("decimal128_small", 0x1d4b549014b27c6f, 0, 7),
    ("decimal128_big", 0x1398887373f497ec, 0, 4),
    ("decimal256_big", 0xe2a9911c28a79767, 6, 56),
    ("utf8_empty", 0x1f5b0def6d7fdf83, 0, 7),
    ("utf8_a", 0x7b46e642d5f600bd, 3, 30),
    ("utf8_8_bytes", 0x87be3106e5b08c11, 3, 33),
    ("utf8_9_bytes", 0x01768ab40bd6d921, 0, 0),
    ("utf8_unicode", 0x32412a2b7abd0e2a, 1, 12),
    ("large_utf8_a", 0x7b46e642d5f600bd, 3, 30),
    ("utf8_view_a", 0x7b46e642d5f600bd, 3, 30),
    ("binary_bytes", 0x3922a3e7517f9204, 1, 14),
    ("null_int64", 0x9274845b973edef0, 4, 36),
    ("null_utf8", 0x9274845b973edef0, 4, 36),
    ("dictionary_hello", 0x72c1bc850a6aca3d, 3, 28),
    ("utf8_hello", 0x72c1bc850a6aca3d, 3, 28),
    ("struct_7_x", 0x0e41cdb8a2da0712, 0, 3),
    ("list_1_2_3", 0xc904b52452ff6294, 5, 50),
    ("list_empty", 0x083e125a9ad5af26, 0, 2),
    ("list_null", 0x9274845b973edef0, 4, 36),
    ("list_with_null", 0x0f2d571d6d8ecb5d, 0, 3),
    ("fixed_list_1_2", 0xbc2b2f1f26494998, 5, 47),
    ("map_k_9", 0x6d38d4b8e1f72ee1, 2, 27),
    ("two_cols_1_x", 0x913a6e630aef1e5d, 3, 36),
    ("two_cols_x_1", 0xf514b9fbe6cfb0b5, 6, 61),
    ("three_cols_with_null", 0x60f0941b1adecc66, 2, 24),
];

#[test]
fn test_golden_vectors() {
    let inputs = golden_inputs();
    assert_eq!(inputs.len(), GOLDEN.len(), "golden table out of sync");
    for ((name, columns), (golden_name, hash, b7, b64)) in inputs.iter().zip(GOLDEN) {
        assert_eq!(name, golden_name);
        let h = hash_of(columns);
        assert_eq!(h, *hash, "hash of {name}");
        assert_eq!(bucket_for(h, 7), *b7, "bucket of {name} among 7");
        assert_eq!(bucket_for(h, 64), *b64, "bucket of {name} among 64");
    }
}

fn golden(name: &str) -> u64 {
    GOLDEN
        .iter()
        .find(|(n, ..)| *n == name)
        .map(|(_, h, ..)| *h)
        .expect("golden name")
}

#[test]
fn test_equal_values_agree() {
    for (a, b) in [
        ("int8_5", "int32_5"),
        ("int32_5", "int64_5"),
        ("f64_neg_zero", "f64_zero"),
        ("null_int64", "null_utf8"),
        ("dictionary_hello", "utf8_hello"),
        ("large_utf8_a", "utf8_a"),
        ("utf8_view_a", "utf8_a"),
    ] {
        assert_eq!(golden(a), golden(b), "{a} and {b} must hash alike");
    }
}

#[test]
fn test_distinct_values_differ() {
    for (a, b) in [
        ("int64_5", "int64_neg1"),
        ("two_cols_1_x", "two_cols_x_1"),
        ("list_empty", "list_null"),
        ("utf8_empty", "null_utf8"),
        ("bool_true", "bool_false"),
        ("f64_1_5", "f64_nan"),
    ] {
        assert_ne!(golden(a), golden(b), "{a} and {b} must hash apart");
    }
}

#[test]
fn test_nan_canonical() {
    let nans = [f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)];
    let hashes: Vec<u64> = nans
        .iter()
        .map(|n| hash_of(&[Arc::new(Float64Array::from(vec![*n]))]))
        .collect();
    assert!(hashes.windows(2).all(|w| w[0] == w[1]));
}

#[test]
fn test_timestamp_unit_ignored() {
    let a = TimestampSecondArray::from(vec![42]).with_timezone("UTC");
    let b = TimestampNanosecondArray::from(vec![42]);
    assert_eq!(hash_of(&[Arc::new(a)]), hash_of(&[Arc::new(b)]));
}

#[test]
fn test_batches_agree() {
    let whole = ints(&[Some(1), Some(2), None, Some(4)]);
    let all = stable_hash_arrays(&[Arc::clone(&whole)], 4).expect("hash");
    let (left, right) = (whole.slice(0, 2), whole.slice(2, 2));
    let mut parts = stable_hash_arrays(&[left], 2).expect("hash");
    parts.extend(stable_hash_arrays(&[right], 2).expect("hash"));
    assert_eq!(all, parts);
}

#[test]
fn test_buckets_uniform() {
    let values: Vec<i64> = (0..100_000).collect();
    let column: ArrayRef = Arc::new(Int64Array::from(values));
    let hashes = stable_hash_arrays(&[column], 100_000).expect("hash");
    for buckets in [7usize, 64, 1000] {
        let mut counts = vec![0usize; buckets];
        for h in &hashes {
            counts[bucket_for(*h, buckets)] += 1;
        }
        let expected = 100_000.0 / buckets as f64;
        let worst = counts
            .iter()
            .map(|c| (*c as f64 - expected).abs() / expected)
            .fold(0.0, f64::max);
        assert!(
            worst < 5.0 / expected.sqrt(),
            "{buckets} buckets: worst deviation {worst}"
        );
    }
}

#[test]
fn test_unsupported_rejected() {
    let union = DataType::Union(
        datafusion::arrow::datatypes::UnionFields::empty(),
        datafusion::arrow::datatypes::UnionMode::Dense,
    );
    assert!(!supports_stable_hash(&union));
    assert!(supports_stable_hash(&DataType::Utf8));
    assert!(!supports_stable_hash(&DataType::List(Arc::new(
        Field::new("i", union, true)
    ))));
    let mismatched = stable_hash_arrays(&[ints(&[Some(1)])], 2);
    assert!(matches!(mismatched, Err(StableHashError::Length { .. })));
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn null(&mut self) -> bool {
        self.below(5) == 0
    }

    fn int(&mut self) -> i64 {
        match self.below(6) {
            0 => 0,
            1 => i64::MIN,
            2 => i64::MAX,
            3 => self.below(10) as i64 - 5,
            _ => self.next() as i64,
        }
    }

    fn float(&mut self) -> f64 {
        match self.below(8) {
            0 => f64::NAN,
            1 => -f64::NAN,
            2 => -0.0,
            3 => 0.0,
            4 => f64::INFINITY,
            5 => f64::NEG_INFINITY,
            _ => f64::from_bits(self.next()),
        }
    }

    fn text(&mut self) -> String {
        let len = self.below(24) as usize;
        (0..len)
            .map(|_| char::from_u32(0x20 + self.below(0x2000) as u32).unwrap_or('x'))
            .collect()
    }

    fn data(&mut self) -> Vec<u8> {
        let len = self.below(24) as usize;
        (0..len).map(|_| self.next() as u8).collect()
    }
}

const ROWS: usize = 41;

fn optional<T>(rng: &mut Rng, make: impl Fn(&mut Rng) -> T) -> Option<T> {
    if rng.null() { None } else { Some(make(rng)) }
}

fn prim<T: ArrowPrimitiveType>(
    rng: &mut Rng,
    make: impl Fn(&mut Rng) -> T::Native,
) -> PrimitiveArray<T> {
    PrimitiveArray::<T>::from_iter((0..ROWS).map(|_| optional(rng, &make)))
}

fn random_list(rng: &mut Rng) -> ListArray {
    ListArray::from_iter_primitive::<Int32Type, _, _>((0..ROWS).map(|_| {
        optional(rng, |r| {
            (0..r.below(5))
                .map(|_| optional(r, |r| r.int() as i32))
                .collect::<Vec<_>>()
        })
    }))
}

fn random_arrays(rng: &mut Rng) -> Vec<(&'static str, ArrayRef)> {
    let utc = |a: ArrayRef, unit: TimeUnit| -> ArrayRef {
        cast(&a, &DataType::Timestamp(unit, Some("UTC".into()))).expect("timestamp cast")
    };
    let mut out: Vec<(&'static str, ArrayRef)> = Vec::new();
    macro_rules! add {
        ($name:expr, $array:expr) => {
            out.push(($name, Arc::new($array) as ArrayRef))
        };
    }
    add!("null", NullArray::new(ROWS));
    add!(
        "bool",
        BooleanArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.below(2) == 1)))
    );
    add!("i8", prim::<Int8Type>(rng, |r| r.int() as i8));
    add!(
        "i16",
        Int16Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i16)))
    );
    add!("i32", prim::<Int32Type>(rng, |r| r.int() as i32));
    add!("i64", prim::<Int64Type>(rng, |r| r.int()));
    add!(
        "u8",
        UInt8Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as u8)))
    );
    add!("u16", prim::<UInt16Type>(rng, |r| r.int() as u16));
    add!(
        "u32",
        UInt32Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as u32)))
    );
    add!(
        "u64",
        UInt64Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as u64)))
    );
    add!(
        "f32",
        Float32Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.float() as f32)))
    );
    add!(
        "f64",
        Float64Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.float())))
    );
    let f32s = Float32Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.float() as f32)));
    out.push(("f16", cast(&f32s, &DataType::Float16).expect("f16")));
    add!(
        "date32",
        Date32Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i32)))
    );
    add!(
        "date64",
        Date64Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "time32s",
        Time32SecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i32)))
    );
    add!(
        "time32ms",
        Time32MillisecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i32)))
    );
    add!(
        "time64us",
        Time64MicrosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "time64ns",
        Time64NanosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "ts_s",
        TimestampSecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "ts_ms",
        TimestampMillisecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "ts_us",
        TimestampMicrosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "ts_ns",
        TimestampNanosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    let tz = TimestampNanosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())));
    out.push(("ts_ns_utc", utc(Arc::new(tz), TimeUnit::Nanosecond)));
    add!(
        "dur_s",
        DurationSecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "dur_ms",
        DurationMillisecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "dur_us",
        DurationMicrosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "dur_ns",
        DurationNanosecondArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
    );
    add!(
        "interval_ym",
        IntervalYearMonthArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i32)))
    );
    add!(
        "interval_dt",
        IntervalDayTimeArray::from_iter((0..ROWS).map(|_| optional(rng, |r| {
            datafusion::arrow::datatypes::IntervalDayTime::new(r.int() as i32, r.int() as i32)
        })))
    );
    add!(
        "interval_mdn",
        IntervalMonthDayNanoArray::from_iter((0..ROWS).map(|_| optional(rng, |r| {
            datafusion::arrow::datatypes::IntervalMonthDayNano::new(
                r.int() as i32,
                r.int() as i32,
                r.int(),
            )
        })))
    );
    add!(
        "dec32",
        Decimal32Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int() as i32)))
            .with_precision_and_scale(9, 2)
            .expect("dec32")
    );
    add!(
        "dec64",
        Decimal64Array::from_iter((0..ROWS).map(|_| optional(rng, |r| r.int())))
            .with_precision_and_scale(18, 2)
            .expect("dec64")
    );
    add!(
        "dec128",
        Decimal128Array::from_iter((0..ROWS).map(|_| optional(rng, |r| {
            if r.below(2) == 0 {
                i128::from(r.int())
            } else {
                (i128::from(r.int()) << 64) | i128::from(r.next())
            }
        })))
        .with_precision_and_scale(38, 3)
        .expect("dec128")
    );
    add!(
        "dec256",
        Decimal256Array::from_iter((0..ROWS).map(|_| optional(rng, |r| {
            if r.below(2) == 0 {
                i256::from_i128(i128::from(r.int()))
            } else {
                i256::from_parts(r.next() as u128, r.int() as i128)
            }
        })))
        .with_precision_and_scale(60, 3)
        .expect("dec256")
    );
    add!(
        "utf8",
        StringArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.text())))
    );
    add!(
        "large_utf8",
        LargeStringArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.text())))
    );
    add!(
        "utf8_view",
        StringViewArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.text())))
    );
    add!(
        "binary",
        BinaryArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.data())))
    );
    add!(
        "large_binary",
        LargeBinaryArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.data())))
    );
    add!(
        "binary_view",
        BinaryViewArray::from_iter((0..ROWS).map(|_| optional(rng, |r| r.data())))
    );
    add!(
        "fixed_binary",
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            (0..ROWS)
                .map(|_| optional(rng, |r| (0..5).map(|_| r.next() as u8).collect::<Vec<u8>>())),
            5,
        )
        .expect("fixed binary")
    );

    let dict_values: ArrayRef = Arc::new(StringArray::from_iter(
        (0..6).map(|_| optional(rng, |r| r.text())),
    ));
    add!(
        "dict_i8",
        DictionaryArray::<Int8Type>::new(
            prim::<Int8Type>(rng, |r| r.below(6) as i8),
            Arc::clone(&dict_values)
        )
    );
    add!(
        "dict_u16",
        DictionaryArray::<UInt16Type>::new(
            prim::<UInt16Type>(rng, |r| r.below(6) as u16),
            Arc::clone(&dict_values)
        )
    );

    add!("list_i32", random_list(rng));
    add!(
        "large_list_utf8",
        LargeListArray::from_iter_primitive::<Int64Type, _, _>((0..ROWS).map(|_| {
            optional(rng, |r| {
                (0..r.below(4))
                    .map(|_| optional(r, |r| r.int()))
                    .collect::<Vec<_>>()
            })
        }))
    );
    add!(
        "fixed_list",
        FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..ROWS).map(|_| optional(rng, |r| (0..3)
                .map(|_| optional(r, |r| r.int() as i32))
                .collect::<Vec<_>>())),
            3,
        )
    );
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    for _ in 0..ROWS {
        if rng.null() {
            map.append(false).expect("null map");
            continue;
        }
        for _ in 0..rng.below(4) {
            map.keys().append_value(rng.text());
            let value = optional(rng, |r| r.int() as i32);
            map.values().append_option(value);
        }
        map.append(true).expect("map");
    }
    add!("map", map.finish());

    let nested_list: ArrayRef = Arc::new(random_list(rng));
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", nested_list.data_type().clone(), true),
    ]);
    let struct_nulls = NullBuffer::from((0..ROWS).map(|_| !rng.null()).collect::<Vec<bool>>());
    add!(
        "struct",
        StructArray::new(
            fields,
            vec![
                Arc::new(prim::<Int32Type>(rng, |r| r.int() as i32)) as ArrayRef,
                Arc::new(StringArray::from_iter(
                    (0..ROWS).map(|_| optional(rng, |r| r.text()))
                )),
                nested_list,
            ],
            Some(struct_nulls),
        )
    );
    out
}

/// The reference: written from the module's specification, over scalar values, sharing no code
/// with the vectorized implementation.
mod reference {
    use super::*;

    const SEED: u64 = 0x243f_6a88_85a3_08d3;
    const K0: u64 = 0x2d35_8dcc_aa6c_78a5;
    const K1: u64 = 0xa076_1d64_78bd_642f;
    const K2: u64 = 0xe703_7ed1_a0b4_28db;
    const K3: u64 = 0x8ebc_6af0_9c88_c6e3;
    const K4: u64 = 0x5899_65cc_7537_4cc3;
    const NULL: u64 = 0x2545_f491_4f6c_dd1d;
    const STRUCT_SEED: u64 = 0x1319_8a2e_0370_7344;
    const LIST_SEED: u64 = 0xa409_3822_299f_31d0;

    fn mum(a: u64, b: u64) -> u64 {
        let product = u128::from(a) * u128::from(b);
        let low = (product & u128::from(u64::MAX)) as u64;
        let high = (product >> 64) as u64;
        low ^ high
    }

    fn word(v: u64) -> u64 {
        mum(v ^ K3, K4)
    }

    fn fold(acc: u64, h: u64) -> u64 {
        mum(acc ^ K1, h ^ K2)
    }

    fn finish(mut h: u64) -> u64 {
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^= h >> 33;
        h
    }

    fn signed(v: i64) -> u64 {
        word(u64::from_le_bytes(v.to_le_bytes()))
    }

    fn bytes(b: &[u8]) -> u64 {
        let mut acc = SEED ^ (b.len() as u64).wrapping_mul(K0);
        let mut at = 0;
        while at < b.len() {
            let end = (at + 8).min(b.len());
            let mut padded = [0u8; 8];
            padded[..end - at].copy_from_slice(&b[at..end]);
            acc = mum(u64::from_le_bytes(padded) ^ K2, acc ^ K1);
            at = end;
        }
        finish(acc)
    }

    fn float(v: f64) -> u64 {
        if v.is_nan() {
            word(0x7ff8_0000_0000_0000)
        } else if v == 0.0 {
            word(0)
        } else {
            word(v.to_bits())
        }
    }

    fn wide(v: i128) -> u64 {
        if v >= i128::from(i64::MIN) && v <= i128::from(i64::MAX) {
            signed(v as i64)
        } else {
            bytes(&v.to_le_bytes())
        }
    }

    fn elements(array: &ArrayRef, len_prefixed: bool) -> u64 {
        let mut h = if len_prefixed {
            fold(LIST_SEED, word(array.len() as u64))
        } else {
            STRUCT_SEED
        };
        for i in 0..array.len() {
            h = fold(
                h,
                scalar(&ScalarValue::try_from_array(array, i).expect("element")),
            );
        }
        h
    }

    pub fn scalar(v: &ScalarValue) -> u64 {
        use ScalarValue as S;
        if v.is_null() {
            return NULL;
        }
        match v {
            S::Boolean(Some(b)) => word(u64::from(*b)),
            S::Int8(Some(x)) => signed(i64::from(*x)),
            S::Int16(Some(x)) => signed(i64::from(*x)),
            S::Int32(Some(x))
            | S::Date32(Some(x))
            | S::Time32Second(Some(x))
            | S::Time32Millisecond(Some(x))
            | S::IntervalYearMonth(Some(x))
            | S::Decimal32(Some(x), ..) => signed(i64::from(*x)),
            S::Int64(Some(x))
            | S::Date64(Some(x))
            | S::Time64Microsecond(Some(x))
            | S::Time64Nanosecond(Some(x))
            | S::TimestampSecond(Some(x), _)
            | S::TimestampMillisecond(Some(x), _)
            | S::TimestampMicrosecond(Some(x), _)
            | S::TimestampNanosecond(Some(x), _)
            | S::DurationSecond(Some(x))
            | S::DurationMillisecond(Some(x))
            | S::DurationMicrosecond(Some(x))
            | S::DurationNanosecond(Some(x))
            | S::Decimal64(Some(x), ..) => signed(*x),
            S::UInt8(Some(x)) => word(u64::from(*x)),
            S::UInt16(Some(x)) => word(u64::from(*x)),
            S::UInt32(Some(x)) => word(u64::from(*x)),
            S::UInt64(Some(x)) => word(*x),
            S::Float16(Some(x)) => float(x.to_f64()),
            S::Float32(Some(x)) => float(f64::from(*x)),
            S::Float64(Some(x)) => float(*x),
            S::IntervalDayTime(Some(x)) => {
                fold(signed(i64::from(x.days)), signed(i64::from(x.milliseconds)))
            }
            S::IntervalMonthDayNano(Some(x)) => fold(
                fold(signed(i64::from(x.months)), signed(i64::from(x.days))),
                signed(x.nanoseconds),
            ),
            S::Decimal128(Some(x), ..) => wide(*x),
            S::Decimal256(Some(x), ..) => match x.to_i128() {
                Some(small) => wide(small),
                None => bytes(&x.to_le_bytes()),
            },
            S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s)) => bytes(s.as_bytes()),
            S::Binary(Some(b))
            | S::LargeBinary(Some(b))
            | S::BinaryView(Some(b))
            | S::FixedSizeBinary(_, Some(b)) => bytes(b),
            S::Dictionary(_, inner) => scalar(inner),
            S::Struct(array) => {
                let mut h = STRUCT_SEED;
                for column in array.columns() {
                    h = fold(
                        h,
                        scalar(&ScalarValue::try_from_array(column, 0).expect("field")),
                    );
                }
                h
            }
            S::List(array) => elements(&array.value(0), true),
            S::LargeList(array) => elements(&array.value(0), true),
            S::FixedSizeList(array) => elements(&array.value(0), true),
            S::Map(array) => {
                let entries: ArrayRef = Arc::new(array.value(0));
                elements(&entries, true)
            }
            other => panic!("reference does not cover {other:?}"),
        }
    }

    pub fn rows(columns: &[ArrayRef]) -> Vec<u64> {
        let len = columns.first().map_or(0, |c| c.len());
        (0..len)
            .map(|row| {
                let mut h = SEED;
                for column in columns {
                    let value = ScalarValue::try_from_array(column, row).expect("scalar");
                    h = fold(h, scalar(&value));
                }
                finish(h)
            })
            .collect()
    }
}

fn check(name: &str, columns: &[ArrayRef]) {
    let len = columns[0].len();
    let got = stable_hash_arrays(columns, len).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert_eq!(
        got,
        reference::rows(columns),
        "{name}: vectorized differs from reference"
    );
}

#[test]
fn test_matches_reference() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for _ in 0..8 {
        for (name, array) in random_arrays(&mut rng) {
            check(name, &[Arc::clone(&array)]);
            check(&format!("{name} sliced"), &[array.slice(9, 23)]);
            check(&format!("{name} sliced tail"), &[array.slice(30, 11)]);
            check(&format!("{name} empty"), &[array.slice(3, 0)]);
        }
    }
}

#[test]
fn test_multi_column_reference() {
    let mut rng = Rng(0x1234_5678_9abc_def1);
    for _ in 0..4 {
        let arrays = random_arrays(&mut rng);
        for pair in arrays.windows(3) {
            let columns: Vec<ArrayRef> = pair.iter().map(|(_, a)| Arc::clone(a)).collect();
            check(
                &format!("{} + {} + {}", pair[0].0, pair[1].0, pair[2].0),
                &columns,
            );
        }
    }
}
