//! Build-independent row hashing for stage bucket assignment.
//!
//! A stage writer routes each row to bucket `bucket_for(hash, buckets)`. Writers feeding one
//! downstream operator run on different machines, so the bucket of a key must not depend on the
//! CPU, the operating system or the build. DataFusion's own hashing is not a contract of that
//! kind: its algorithm is an implementation detail that changes between releases, and earlier
//! releases used a hasher that selects its algorithm from the target's CPU features. This module
//! defines one fixed function instead. It is plain 64-bit integer arithmetic over canonical
//! little-endian bytes, with fixed constants, and it has no dependency on the target.
//!
//! # The function
//!
//! Write `mix(a, b)` for the xor of the low and high halves of the 128-bit product `a * b`.
//!
//! - `word(v) = mix(v ^ K3, K4)` hashes one 64-bit word.
//! - `combine(acc, h) = mix(acc ^ K1, h ^ K2)` folds a value hash into an accumulator. It is not
//!   commutative in practice, so column order matters.
//! - `bytes(b)` seeds with `SEED ^ len * K0`, folds each 8-byte little-endian word `w` as
//!   `acc = mix(w ^ K2, acc ^ K1)`, folds the final partial word zero-padded, and returns
//!   `finalize(acc)`.
//! - A row starts at `SEED`, folds the hash of each key column in order, and ends with
//!   `finalize`, the 64-bit finalizer of MurmurHash3.
//! - The bucket is `(hash * buckets) >> 64`, computed in 128 bits.
//!
//! # Values
//!
//! Integers, dates, times, timestamps (unit and time zone are ignored) and durations hash as
//! their value sign-extended to 64 bits, so equal values of different widths agree. Booleans hash
//! as 0 or 1. Floats widen to `f64`, with every NaN mapped to one NaN and `-0.0` to `0.0`.
//! Decimals that fit 64 bits hash as integers and wider ones as their little-endian bytes; the
//! scale is not normalised, so both sides of a join must use one type, which the planner
//! guarantees. Strings and binary values hash their bytes. Dictionary arrays hash their decoded
//! values. Structs, lists and maps fold their children recursively, lists and maps together with
//! their length. A null hashes as a fixed marker at any depth, so every null key lands in one
//! bucket.
//!
//! Union and run-end encoded arrays are rejected, by [`supports`] up front and by
//! [`stable_hash_arrays`] at run time, instead of hashing them in an unspecified way.

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, PrimitiveArray, StructArray,
};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, DataType, Date32Type, Date64Type, Decimal32Type,
    Decimal64Type, Decimal128Type, Decimal256Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::error::DataFusionError;

const SEED: u64 = 0x243f_6a88_85a3_08d3;
const K0: u64 = 0x2d35_8dcc_aa6c_78a5;
const K1: u64 = 0xa076_1d64_78bd_642f;
const K2: u64 = 0xe703_7ed1_a0b4_28db;
const K3: u64 = 0x8ebc_6af0_9c88_c6e3;
const K4: u64 = 0x5899_65cc_7537_4cc3;
const NULL_HASH: u64 = 0x2545_f491_4f6c_dd1d;
const STRUCT_SEED: u64 = 0x1319_8a2e_0370_7344;
const LIST_SEED: u64 = 0xa409_3822_299f_31d0;
const CANONICAL_NAN: u64 = 0x7ff8_0000_0000_0000;

/// A key column the stable hash cannot cover.
#[derive(Debug, thiserror::Error)]
pub enum StableHashError {
    /// The column type has no defined stable hash.
    #[error("cannot hash a column of type {0} for stage bucketing")]
    Unsupported(DataType),

    /// The key arrays do not all have the row count the caller expects.
    #[error("hash key column has {found} rows, expected {expected}")]
    Length { expected: usize, found: usize },
}

impl From<StableHashError> for DataFusionError {
    fn from(err: StableHashError) -> Self {
        DataFusionError::Execution(err.to_string())
    }
}

#[inline(always)]
fn mix(a: u64, b: u64) -> u64 {
    let full = u128::from(a) * u128::from(b);
    (full as u64) ^ ((full >> 64) as u64)
}

#[inline(always)]
fn word(value: u64) -> u64 {
    mix(value ^ K3, K4)
}

#[inline(always)]
fn combine(acc: u64, hash: u64) -> u64 {
    mix(acc ^ K1, hash ^ K2)
}

#[inline(always)]
fn finalize(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

#[inline(always)]
fn signed(value: i64) -> u64 {
    word(value as u64)
}

fn bytes(data: &[u8]) -> u64 {
    let mut acc = SEED ^ (data.len() as u64).wrapping_mul(K0);
    let (words, tail) = data.as_chunks::<8>();
    for word in words {
        acc = mix(u64::from_le_bytes(*word) ^ K2, acc ^ K1);
    }
    if !tail.is_empty() {
        let mut le = [0u8; 8];
        le[..tail.len()].copy_from_slice(tail);
        acc = mix(u64::from_le_bytes(le) ^ K2, acc ^ K1);
    }
    finalize(acc)
}

fn float(value: f64) -> u64 {
    let bits = if value.is_nan() {
        CANONICAL_NAN
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    };
    word(bits)
}

fn decimal(value: i128) -> u64 {
    match i64::try_from(value) {
        Ok(small) => signed(small),
        Err(_) => bytes(&value.to_le_bytes()),
    }
}

/// True when [`stable_hash_arrays`] can hash a column of `data_type`.
pub fn supports(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(..)
        | DataType::RunEndEncoded(..)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => false,
        DataType::Struct(fields) => fields.iter().all(|f| supports(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => supports(f.data_type()),
        DataType::Dictionary(_, value) => supports(value),
        _ => true,
    }
}

/// The bucket of `hash` among `buckets`, in `0..buckets`.
///
/// Uses the high bits of the 64-bit hash (`hash * buckets >> 64`), which the finalizer mixes
/// fully.
#[inline]
pub fn bucket_for(hash: u64, buckets: usize) -> usize {
    ((u128::from(hash) * buckets as u128) >> 64) as usize
}

/// Hash each of `num_rows` rows over the key columns `arrays`, in order.
///
/// The result is the same on every target for the same logical values. With no columns every
/// row hashes the same.
pub fn stable_hash_arrays(
    arrays: &[ArrayRef],
    num_rows: usize,
) -> Result<Vec<u64>, StableHashError> {
    let mut out = vec![SEED; num_rows];
    for array in arrays {
        if array.len() != num_rows {
            return Err(StableHashError::Length {
                expected: num_rows,
                found: array.len(),
            });
        }
        visit(array.as_ref(), &mut |row, h| {
            out[row] = combine(out[row], h)
        })?;
    }
    for h in &mut out {
        *h = finalize(*h);
    }
    Ok(out)
}

/// Per-value hashes of `array`, one per element.
fn value_hashes(array: &dyn Array) -> Result<Vec<u64>, StableHashError> {
    let mut out = vec![0u64; array.len()];
    visit(array, &mut |row, h| out[row] = h)?;
    Ok(out)
}

fn visit_primitive<T, F>(array: &PrimitiveArray<T>, sink: &mut F, hash: impl Fn(T::Native) -> u64)
where
    T: ArrowPrimitiveType,
    F: FnMut(usize, u64),
{
    match array.nulls() {
        None => {
            for (row, value) in array.values().iter().enumerate() {
                sink(row, hash(*value));
            }
        }
        Some(nulls) => {
            for (row, value) in array.values().iter().enumerate() {
                sink(
                    row,
                    if nulls.is_valid(row) {
                        hash(*value)
                    } else {
                        NULL_HASH
                    },
                );
            }
        }
    }
}

fn visit_bytes<'a, F, I>(values: I, sink: &mut F)
where
    F: FnMut(usize, u64),
    I: Iterator<Item = Option<&'a [u8]>>,
{
    for (row, value) in values.enumerate() {
        sink(row, value.map_or(NULL_HASH, bytes));
    }
}

macro_rules! primitive {
    ($array:expr, $sink:expr, $ty:ty, $hash:expr) => {
        visit_primitive($array.as_primitive::<$ty>(), $sink, $hash)
    };
}

fn visit<F: FnMut(usize, u64)>(array: &dyn Array, sink: &mut F) -> Result<(), StableHashError> {
    use IntervalUnit as Iu;
    use TimeUnit as Tu;
    match array.data_type() {
        DataType::Null => (0..array.len()).for_each(|row| sink(row, NULL_HASH)),
        DataType::Boolean => {
            let array = array.as_boolean();
            for (row, value) in array.iter().enumerate() {
                sink(row, value.map_or(NULL_HASH, |b| word(u64::from(b))));
            }
        }
        DataType::Int8 => primitive!(array, sink, Int8Type, |v| signed(i64::from(v))),
        DataType::Int16 => primitive!(array, sink, Int16Type, |v| signed(i64::from(v))),
        DataType::Int32 => primitive!(array, sink, Int32Type, |v| signed(i64::from(v))),
        DataType::Int64 => primitive!(array, sink, Int64Type, signed),
        DataType::UInt8 => primitive!(array, sink, UInt8Type, |v| word(u64::from(v))),
        DataType::UInt16 => primitive!(array, sink, UInt16Type, |v| word(u64::from(v))),
        DataType::UInt32 => primitive!(array, sink, UInt32Type, |v| word(u64::from(v))),
        DataType::UInt64 => primitive!(array, sink, UInt64Type, word),
        DataType::Float16 => primitive!(array, sink, Float16Type, |v| float(v.to_f64())),
        DataType::Float32 => primitive!(array, sink, Float32Type, |v| float(f64::from(v))),
        DataType::Float64 => primitive!(array, sink, Float64Type, float),
        DataType::Date32 => primitive!(array, sink, Date32Type, |v| signed(i64::from(v))),
        DataType::Date64 => primitive!(array, sink, Date64Type, signed),
        DataType::Time32(Tu::Second) => {
            primitive!(array, sink, Time32SecondType, |v| signed(i64::from(v)))
        }
        DataType::Time32(_) => {
            primitive!(array, sink, Time32MillisecondType, |v| signed(i64::from(v)))
        }
        DataType::Time64(Tu::Microsecond) => {
            primitive!(array, sink, Time64MicrosecondType, signed)
        }
        DataType::Time64(_) => primitive!(array, sink, Time64NanosecondType, signed),
        DataType::Timestamp(Tu::Second, _) => primitive!(array, sink, TimestampSecondType, signed),
        DataType::Timestamp(Tu::Millisecond, _) => {
            primitive!(array, sink, TimestampMillisecondType, signed)
        }
        DataType::Timestamp(Tu::Microsecond, _) => {
            primitive!(array, sink, TimestampMicrosecondType, signed)
        }
        DataType::Timestamp(Tu::Nanosecond, _) => {
            primitive!(array, sink, TimestampNanosecondType, signed)
        }
        DataType::Duration(Tu::Second) => primitive!(array, sink, DurationSecondType, signed),
        DataType::Duration(Tu::Millisecond) => {
            primitive!(array, sink, DurationMillisecondType, signed)
        }
        DataType::Duration(Tu::Microsecond) => {
            primitive!(array, sink, DurationMicrosecondType, signed)
        }
        DataType::Duration(Tu::Nanosecond) => {
            primitive!(array, sink, DurationNanosecondType, signed)
        }
        DataType::Interval(Iu::YearMonth) => {
            primitive!(array, sink, IntervalYearMonthType, |v| signed(i64::from(v)))
        }
        DataType::Interval(Iu::DayTime) => primitive!(array, sink, IntervalDayTimeType, |v| {
            combine(signed(i64::from(v.days)), signed(i64::from(v.milliseconds)))
        }),
        DataType::Interval(Iu::MonthDayNano) => {
            primitive!(array, sink, IntervalMonthDayNanoType, |v| {
                let months_days = combine(signed(i64::from(v.months)), signed(i64::from(v.days)));
                combine(months_days, signed(v.nanoseconds))
            })
        }
        DataType::Decimal32(..) => primitive!(array, sink, Decimal32Type, |v| signed(i64::from(v))),
        DataType::Decimal64(..) => primitive!(array, sink, Decimal64Type, signed),
        DataType::Decimal128(..) => primitive!(array, sink, Decimal128Type, decimal),
        DataType::Decimal256(..) => {
            primitive!(array, sink, Decimal256Type, |v| match v.to_i128() {
                Some(small) => decimal(small),
                None => bytes(&v.to_le_bytes()),
            })
        }
        DataType::Utf8 => visit_bytes(
            array
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
            sink,
        ),
        DataType::LargeUtf8 => visit_bytes(
            array
                .as_string::<i64>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
            sink,
        ),
        DataType::Utf8View => visit_bytes(
            array.as_string_view().iter().map(|v| v.map(str::as_bytes)),
            sink,
        ),
        DataType::Binary => visit_bytes(array.as_binary::<i32>().iter(), sink),
        DataType::LargeBinary => visit_bytes(array.as_binary::<i64>().iter(), sink),
        DataType::BinaryView => visit_bytes(array.as_binary_view().iter(), sink),
        DataType::FixedSizeBinary(_) => visit_bytes(array.as_fixed_size_binary().iter(), sink),
        DataType::Dictionary(key, _) => visit_dictionary(array, key, sink)?,
        DataType::Struct(_) => visit_struct(array.as_struct(), sink)?,
        DataType::List(_) => visit_list(array.as_list::<i32>(), sink)?,
        DataType::LargeList(_) => visit_list(array.as_list::<i64>(), sink)?,
        DataType::FixedSizeList(..) => visit_fixed_list(array.as_fixed_size_list(), sink)?,
        DataType::Map(..) => visit_map(array.as_map(), sink)?,
        other => return Err(StableHashError::Unsupported(other.clone())),
    }
    Ok(())
}

fn visit_dictionary<F: FnMut(usize, u64)>(
    array: &dyn Array,
    key: &DataType,
    sink: &mut F,
) -> Result<(), StableHashError> {
    fn go<K: ArrowDictionaryKeyType, F: FnMut(usize, u64)>(
        array: &dyn Array,
        sink: &mut F,
    ) -> Result<(), StableHashError> {
        let dictionary = array.as_dictionary::<K>();
        let value_hashes = value_hashes(dictionary.values().as_ref())?;
        for (row, key) in dictionary.keys().iter().enumerate() {
            sink(row, key.map_or(NULL_HASH, |k| value_hashes[k.as_usize()]));
        }
        Ok(())
    }
    match key {
        DataType::Int8 => go::<Int8Type, F>(array, sink),
        DataType::Int16 => go::<Int16Type, F>(array, sink),
        DataType::Int32 => go::<Int32Type, F>(array, sink),
        DataType::Int64 => go::<Int64Type, F>(array, sink),
        DataType::UInt8 => go::<UInt8Type, F>(array, sink),
        DataType::UInt16 => go::<UInt16Type, F>(array, sink),
        DataType::UInt32 => go::<UInt32Type, F>(array, sink),
        DataType::UInt64 => go::<UInt64Type, F>(array, sink),
        other => Err(StableHashError::Unsupported(other.clone())),
    }
}

fn visit_struct<F: FnMut(usize, u64)>(
    array: &StructArray,
    sink: &mut F,
) -> Result<(), StableHashError> {
    let mut rows = vec![STRUCT_SEED; array.len()];
    for column in array.columns() {
        for (acc, h) in rows.iter_mut().zip(value_hashes(column.as_ref())?) {
            *acc = combine(*acc, h);
        }
    }
    for (row, h) in rows.into_iter().enumerate() {
        sink(row, if array.is_valid(row) { h } else { NULL_HASH });
    }
    Ok(())
}

fn visit_list<O: OffsetSizeTrait, F: FnMut(usize, u64)>(
    array: &GenericListArray<O>,
    sink: &mut F,
) -> Result<(), StableHashError> {
    visit_offsets(
        array,
        array.offsets().iter().map(|o| o.as_usize()),
        array.values(),
        sink,
    )
}

fn visit_map<F: FnMut(usize, u64)>(array: &MapArray, sink: &mut F) -> Result<(), StableHashError> {
    let entries: ArrayRef = std::sync::Arc::new(array.entries().clone());
    visit_offsets(
        array,
        array.offsets().iter().map(|o| *o as usize),
        &entries,
        sink,
    )
}

/// Fold the child values between consecutive offsets into one hash per row.
fn visit_offsets<F: FnMut(usize, u64)>(
    array: &dyn Array,
    offsets: impl Iterator<Item = usize>,
    values: &ArrayRef,
    sink: &mut F,
) -> Result<(), StableHashError> {
    let offsets: Vec<usize> = offsets.collect();
    let (Some(&first), Some(&last)) = (offsets.first(), offsets.last()) else {
        return Ok(());
    };
    let child = value_hashes(values.slice(first, last - first).as_ref())?;
    for row in 0..array.len() {
        if array.is_null(row) {
            sink(row, NULL_HASH);
            continue;
        }
        let (lo, hi) = (offsets[row] - first, offsets[row + 1] - first);
        let mut h = combine(LIST_SEED, word((hi - lo) as u64));
        for element in &child[lo..hi] {
            h = combine(h, *element);
        }
        sink(row, h);
    }
    Ok(())
}

fn visit_fixed_list<F: FnMut(usize, u64)>(
    array: &FixedSizeListArray,
    sink: &mut F,
) -> Result<(), StableHashError> {
    let size = usize::try_from(array.value_length()).unwrap_or(0);
    let child = value_hashes(array.values().as_ref())?;
    for row in 0..array.len() {
        if array.is_null(row) {
            sink(row, NULL_HASH);
            continue;
        }
        let mut h = combine(LIST_SEED, word(size as u64));
        for element in &child[row * size..(row + 1) * size] {
            h = combine(h, *element);
        }
        sink(row, h);
    }
    Ok(())
}
