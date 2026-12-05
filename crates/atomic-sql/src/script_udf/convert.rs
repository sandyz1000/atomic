//! Arrow columns to rows of JSON arguments, and JSON results back to an Arrow array.
//!
//! The mapping is exact and documented in the SQL guide:
//!
//! | Arrow type | JSON value the function sees | JSON value it must return |
//! | --- | --- | --- |
//! | `Boolean` | `true` / `false` | boolean |
//! | `Int8` .. `Int64`, `UInt8` .. `UInt64` | integer | integer in range of the type |
//! | `Float32`, `Float64` | finite number | any number |
//! | `Utf8`, `LargeUtf8` | string | string |
//! | `Binary`, `LargeBinary` | base64 string (standard alphabet, padded) | base64 string |
//! | `Date32` | `"YYYY-MM-DD"` | ISO-8601 date string |
//! | `Timestamp` | ISO-8601 string; zone-aware values carry their offset | ISO-8601 string |
//! | `Decimal128(p, s)` | decimal string, for example `"12.30"` | decimal string |
//! | `NULL` | `null` | `null` |
//!
//! JavaScript numbers are doubles, so a 64-bit integer whose magnitude exceeds 2^53 - 1 cannot
//! travel to or from a JavaScript function exactly; both directions fail with a typed error
//! instead of rounding. Python integers are exact. Decimal values travel as strings in both
//! languages for the same reason.

use std::io::Write;
use std::sync::Arc;

use atomic_compute::sandbox::Language;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BinaryBuilder, BooleanBuilder, Float32Builder,
    Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, LargeBinaryBuilder,
    LargeStringBuilder, StringBuilder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use serde_json::Value;

use super::error::ScriptUdfError;

/// Largest integer a JavaScript number holds exactly.
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

type Cell<'a> = Box<dyn Fn(usize, &mut Vec<u8>) -> Result<(), String> + 'a>;

fn value_error(name: &str, row: usize, reason: impl Into<String>) -> ScriptUdfError {
    ScriptUdfError::Value {
        name: name.to_string(),
        row,
        reason: reason.into(),
    }
}

/// Date, timestamp and decimal columns travel as the strings Arrow's own formatter renders.
fn as_text(array: &ArrayRef) -> Result<ArrayRef, ScriptUdfError> {
    match array.data_type() {
        DataType::Date32 | DataType::Timestamp(..) | DataType::Decimal128(..) => {
            cast(array, &DataType::Utf8).map_err(|e| ScriptUdfError::Wire(e.to_string()))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn write_null(out: &mut Vec<u8>) {
    out.extend_from_slice(b"null");
}

fn write_text(out: &mut Vec<u8>, text: &str) -> Result<(), String> {
    serde_json::to_writer(out, text).map_err(|e| e.to_string())
}

macro_rules! integer_cell {
    ($array:expr, $arrow:ty) => {
        integer_cell!($array, $arrow, |_| Ok::<(), String>(()))
    };
    ($array:expr, $arrow:ty, $limit_check:expr) => {{
        let values = $array.as_primitive::<$arrow>();
        let check = $limit_check;
        Box::new(move |row: usize, out: &mut Vec<u8>| {
            if values.is_null(row) {
                write_null(out);
                return Ok(());
            }
            let value = values.value(row);
            check(value)?;
            write!(out, "{value}").map_err(|e| e.to_string())
        }) as Cell
    }};
}

macro_rules! float_cell {
    ($array:expr, $arrow:ty) => {{
        let values = $array.as_primitive::<$arrow>();
        Box::new(move |row: usize, out: &mut Vec<u8>| {
            if values.is_null(row) {
                write_null(out);
                return Ok(());
            }
            let value = values.value(row);
            if !value.is_finite() {
                return Err(
                    "a non-finite float (NaN or infinity) cannot be sent to a script".into(),
                );
            }
            serde_json::to_writer(out, &value).map_err(|e| e.to_string())
        }) as Cell
    }};
}

fn exact_integer_check(language: Language) -> impl Fn(i64) -> Result<(), String> + Copy {
    move |value: i64| {
        if language == Language::JavaScript && value.unsigned_abs() > MAX_SAFE_INTEGER as u64 {
            return Err(unsafe_integer());
        }
        Ok(())
    }
}

fn unsafe_integer() -> String {
    "an integer beyond 2^53 - 1 is not exact in a JavaScript number; use a Python UDF, or \
     cast the column to a string or decimal"
        .into()
}

fn cell(array: &ArrayRef, language: Language) -> Result<Cell<'_>, ScriptUdfError> {
    Ok(match array.data_type() {
        DataType::Boolean => {
            let values = array.as_boolean();
            Box::new(move |row, out| {
                if values.is_null(row) {
                    write_null(out);
                } else if values.value(row) {
                    out.extend_from_slice(b"true");
                } else {
                    out.extend_from_slice(b"false");
                }
                Ok(())
            })
        }
        DataType::Int8 => integer_cell!(array, Int8Type),
        DataType::Int16 => integer_cell!(array, Int16Type),
        DataType::Int32 => integer_cell!(array, Int32Type),
        DataType::Int64 => integer_cell!(array, Int64Type, exact_integer_check(language)),
        DataType::UInt8 => integer_cell!(array, UInt8Type),
        DataType::UInt16 => integer_cell!(array, UInt16Type),
        DataType::UInt32 => integer_cell!(array, UInt32Type),
        DataType::UInt64 => integer_cell!(array, UInt64Type, move |value: u64| {
            if language == Language::JavaScript && value > MAX_SAFE_INTEGER as u64 {
                return Err(unsafe_integer());
            }
            Ok(())
        }),
        DataType::Float32 => float_cell!(array, Float32Type),
        DataType::Float64 => float_cell!(array, Float64Type),
        DataType::Utf8 => {
            let values = array.as_string::<i32>();
            Box::new(move |row, out| {
                if values.is_null(row) {
                    write_null(out);
                    return Ok(());
                }
                write_text(out, values.value(row))
            })
        }
        DataType::LargeUtf8 => {
            let values = array.as_string::<i64>();
            Box::new(move |row, out| {
                if values.is_null(row) {
                    write_null(out);
                    return Ok(());
                }
                write_text(out, values.value(row))
            })
        }
        DataType::Binary => {
            let values = array.as_binary::<i32>();
            Box::new(move |row, out| {
                if values.is_null(row) {
                    write_null(out);
                    return Ok(());
                }
                write_text(out, &STANDARD.encode(values.value(row)))
            })
        }
        DataType::LargeBinary => {
            let values = array.as_binary::<i64>();
            Box::new(move |row, out| {
                if values.is_null(row) {
                    write_null(out);
                    return Ok(());
                }
                write_text(out, &STANDARD.encode(values.value(row)))
            })
        }
        other => {
            return Err(ScriptUdfError::UnsupportedType {
                type_name: other.to_string(),
            });
        }
    })
}

/// The argument columns of one batch as a JSON array of argument arrays, one per row.
///
/// `name` and the row index go into a typed error when a value cannot be represented.
pub(crate) fn arguments_json(
    name: &str,
    language: Language,
    columns: &[ArrayRef],
    rows: usize,
) -> Result<String, ScriptUdfError> {
    let prepared = columns.iter().map(as_text).collect::<Result<Vec<_>, _>>()?;
    let cells = prepared
        .iter()
        .map(|array| cell(array, language))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = Vec::with_capacity(rows * cells.len() * 8 + 2);
    out.push(b'[');
    for row in 0..rows {
        if row > 0 {
            out.push(b',');
        }
        out.push(b'[');
        for (position, write) in cells.iter().enumerate() {
            if position > 0 {
                out.push(b',');
            }
            write(row, &mut out).map_err(|reason| {
                value_error(name, row, format!("argument {}: {reason}", position + 1))
            })?;
        }
        out.push(b']');
    }
    out.push(b']');
    String::from_utf8(out).map_err(|e| ScriptUdfError::Wire(e.to_string()))
}

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

fn integer(value: &Value, language: Language) -> Result<i128, String> {
    let Value::Number(number) = value else {
        return Err(format!("expected an integer, got {}", kind_of(value)));
    };
    let integer = match (number.as_i64(), number.as_u64()) {
        (Some(i), _) => i128::from(i),
        (None, Some(u)) => i128::from(u),
        (None, None) => return Err("expected an integer, got a non-integer number".into()),
    };
    if language == Language::JavaScript && integer.unsigned_abs() > MAX_SAFE_INTEGER as u128 {
        return Err(unsafe_integer());
    }
    Ok(integer)
}

fn float(value: &Value) -> Result<f64, String> {
    match value {
        Value::Number(number) => number
            .as_f64()
            .filter(|f| f.is_finite())
            .ok_or_else(|| "expected a finite number".to_string()),
        other => Err(format!("expected a number, got {}", kind_of(other))),
    }
}

fn text(value: &Value) -> Result<&str, String> {
    match value {
        Value::String(text) => Ok(text),
        other => Err(format!("expected a string, got {}", kind_of(other))),
    }
}

/// Build one column from `values`, calling `convert` for every non-null value.
fn build<'a, B, T>(
    name: &str,
    values: &'a [Value],
    mut builder: B,
    append: impl Fn(&mut B, T),
    null: impl Fn(&mut B),
    convert: impl Fn(&'a Value) -> Result<T, String>,
) -> Result<ArrayRef, ScriptUdfError>
where
    B: ArrayBuilder,
{
    for (row, value) in values.iter().enumerate() {
        if value.is_null() {
            null(&mut builder);
        } else {
            append(
                &mut builder,
                convert(value).map_err(|r| value_error(name, row, r))?,
            );
        }
    }
    Ok(builder.finish())
}

macro_rules! integer_column {
    ($name:expr, $values:expr, $language:expr, $builder:ty, $native:ty, $label:literal) => {
        build(
            $name,
            $values,
            <$builder>::with_capacity($values.len()),
            |b, v| b.append_value(v),
            |b| b.append_null(),
            |value| {
                let integer = integer(value, $language)?;
                <$native>::try_from(integer)
                    .map_err(|_| concat!("integer is out of range for ", $label).to_string())
            },
        )
    };
}

/// Convert a function's results to an array of `data_type`.
///
/// `values` must hold one JSON value per input row. The error names the first row whose value
/// does not fit; it never quotes the value.
pub(crate) fn results_array(
    name: &str,
    language: Language,
    values: &[Value],
    data_type: &DataType,
) -> Result<ArrayRef, ScriptUdfError> {
    match data_type {
        DataType::Boolean => build(
            name,
            values,
            BooleanBuilder::with_capacity(values.len()),
            |b, v: bool| b.append_value(v),
            |b| b.append_null(),
            |value| match value {
                Value::Bool(flag) => Ok(*flag),
                other => Err(format!("expected a boolean, got {}", kind_of(other))),
            },
        ),
        DataType::Int8 => integer_column!(name, values, language, Int8Builder, i8, "int8"),
        DataType::Int16 => integer_column!(name, values, language, Int16Builder, i16, "int16"),
        DataType::Int32 => integer_column!(name, values, language, Int32Builder, i32, "int32"),
        DataType::Int64 => integer_column!(name, values, language, Int64Builder, i64, "int64"),
        DataType::UInt8 => integer_column!(name, values, language, UInt8Builder, u8, "uint8"),
        DataType::UInt16 => integer_column!(name, values, language, UInt16Builder, u16, "uint16"),
        DataType::UInt32 => integer_column!(name, values, language, UInt32Builder, u32, "uint32"),
        DataType::UInt64 => integer_column!(name, values, language, UInt64Builder, u64, "uint64"),
        DataType::Float32 => build(
            name,
            values,
            Float32Builder::with_capacity(values.len()),
            |b, v: f32| b.append_value(v),
            |b| b.append_null(),
            |value| {
                let narrowed = float(value)? as f32;
                if narrowed.is_finite() {
                    Ok(narrowed)
                } else {
                    Err("number is out of range for float32".to_string())
                }
            },
        ),
        DataType::Float64 => build(
            name,
            values,
            Float64Builder::with_capacity(values.len()),
            |b, v: f64| b.append_value(v),
            |b| b.append_null(),
            float,
        ),
        DataType::Utf8 => build(
            name,
            values,
            StringBuilder::with_capacity(values.len(), values.len() * 8),
            |b, v: &str| b.append_value(v),
            |b| b.append_null(),
            text,
        ),
        DataType::LargeUtf8 => build(
            name,
            values,
            LargeStringBuilder::with_capacity(values.len(), values.len() * 8),
            |b, v: &str| b.append_value(v),
            |b| b.append_null(),
            text,
        ),
        DataType::Binary => build(
            name,
            values,
            BinaryBuilder::with_capacity(values.len(), values.len() * 8),
            |b, v: Vec<u8>| b.append_value(v),
            |b| b.append_null(),
            |value| decode_base64(text(value)?),
        ),
        DataType::LargeBinary => build(
            name,
            values,
            LargeBinaryBuilder::with_capacity(values.len(), values.len() * 8),
            |b, v: Vec<u8>| b.append_value(v),
            |b| b.append_null(),
            |value| decode_base64(text(value)?),
        ),
        DataType::Date32 | DataType::Timestamp(..) | DataType::Decimal128(..) => {
            parsed_text(name, values, data_type)
        }
        other => Err(ScriptUdfError::UnsupportedType {
            type_name: other.to_string(),
        }),
    }
}

fn decode_base64(text: &str) -> Result<Vec<u8>, String> {
    STANDARD
        .decode(text)
        .map_err(|_| "expected a base64 string".to_string())
}

/// Dates, timestamps and decimals come back as strings that Arrow's own parser reads. A string
/// the parser rejects becomes null in a safe cast, which is how the failing row is found.
fn parsed_text(
    name: &str,
    values: &[Value],
    data_type: &DataType,
) -> Result<ArrayRef, ScriptUdfError> {
    let strings = build(
        name,
        values,
        StringBuilder::with_capacity(values.len(), values.len() * 16),
        |b, v: &str| b.append_value(v),
        |b| b.append_null(),
        |value| text(value).map_err(|r| format!("{r} (ISO-8601 or decimal text)")),
    )?;
    let options = CastOptions {
        safe: true,
        ..CastOptions::default()
    };
    let parsed = cast_with_options(&strings, data_type, &options)
        .map_err(|e| ScriptUdfError::Wire(e.to_string()))?;
    for row in 0..values.len() {
        if strings.is_valid(row) && parsed.is_null(row) {
            return Err(value_error(
                name,
                row,
                format!("not a valid value of type {data_type}"),
            ));
        }
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        BinaryArray, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use serde_json::json;

    use super::*;

    fn json_of(columns: &[ArrayRef], language: Language) -> serde_json::Value {
        let text = arguments_json("f", language, columns, columns[0].len()).expect("json");
        serde_json::from_str(&text).expect("valid json")
    }

    #[test]
    fn test_args_scalars() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![Some(1), None])),
            Arc::new(Float64Array::from(vec![Some(1.5), Some(2.0)])),
            Arc::new(StringArray::from(vec![Some("a\"b"), None])),
        ];
        assert_eq!(
            json_of(&columns, Language::Python),
            json!([[1, 1.5, "a\"b"], [null, 2.0, null]])
        );
    }

    #[test]
    fn test_args_text_types() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from(vec![Some(19723), None])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_704_067_200_123_456), None])
                    .with_timezone("UTC"),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1230), None])
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
            Arc::new(BinaryArray::from(vec![Some(b"hi".as_slice()), None])),
        ];
        assert_eq!(
            json_of(&columns, Language::JavaScript),
            json!([
                ["2024-01-01", "2024-01-01T00:00:00.123456Z", "12.30", "aGk="],
                [null, null, null, null]
            ])
        );
    }

    #[test]
    fn test_args_unsafe_integer() {
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![1, i64::MAX]))];
        let error = arguments_json("f", Language::JavaScript, &columns, 2).expect_err("unsafe");
        assert!(
            matches!(error, ScriptUdfError::Value { row: 1, .. }),
            "{error}"
        );
        assert!(arguments_json("f", Language::Python, &columns, 2).is_ok());
    }

    #[test]
    fn test_args_nonfinite() {
        let columns: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(vec![1.0, f64::NAN]))];
        let error = arguments_json("f", Language::Python, &columns, 2).expect_err("nan");
        assert!(
            matches!(error, ScriptUdfError::Value { row: 1, .. }),
            "{error}"
        );
    }

    #[test]
    fn test_results_int_range() {
        let values = vec![json!(1), json!(300)];
        let error =
            results_array("f", Language::Python, &values, &DataType::Int8).expect_err("range");
        assert!(
            matches!(error, ScriptUdfError::Value { row: 1, .. }),
            "{error}"
        );
    }

    #[test]
    fn test_results_float_for_int() {
        let values = vec![json!(1), json!(2.5)];
        let error =
            results_array("f", Language::Python, &values, &DataType::Int64).expect_err("float");
        assert!(
            matches!(error, ScriptUdfError::Value { row: 1, .. }),
            "{error}"
        );
    }

    #[test]
    fn test_results_wrong_kind() {
        let values = vec![json!("x")];
        let error =
            results_array("f", Language::Python, &values, &DataType::Boolean).expect_err("kind");
        assert!(error.to_string().contains("expected a boolean"), "{error}");
    }

    #[test]
    fn test_results_bad_decimal() {
        let values = vec![json!("1.50"), json!("not a number")];
        let error = results_array("f", Language::Python, &values, &DataType::Decimal128(10, 2))
            .expect_err("decimal");
        assert!(
            matches!(error, ScriptUdfError::Value { row: 1, .. }),
            "{error}"
        );
    }

    #[test]
    fn test_results_decimal_overflow() {
        let values = vec![json!("123456789.12")];
        assert!(
            results_array("f", Language::Python, &values, &DataType::Decimal128(5, 2)).is_err()
        );
    }

    #[test]
    fn test_results_binary() {
        let values = vec![json!("aGk="), json!(null)];
        let array =
            results_array("f", Language::Python, &values, &DataType::Binary).expect("binary");
        assert_eq!(array.as_binary::<i32>().value(0), b"hi");
        assert!(array.is_null(1));
    }
}
