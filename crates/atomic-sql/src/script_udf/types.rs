//! The Arrow types a script UDF may declare, and their textual names.
//!
//! The names are the contract of the bindings and of the plan encoding: canonical names are
//! written to the wire, and the parser also accepts a few SQL spellings.
//!
//! | name | Arrow type |
//! | --- | --- |
//! | `boolean` | `Boolean` |
//! | `int8`, `int16`, `int32`, `int64` | `Int8` .. `Int64` |
//! | `uint8`, `uint16`, `uint32`, `uint64` | `UInt8` .. `UInt64` |
//! | `float32`, `float64` | `Float32`, `Float64` |
//! | `utf8`, `large_utf8` | `Utf8`, `LargeUtf8` |
//! | `binary`, `large_binary` | `Binary`, `LargeBinary` |
//! | `date32` | `Date32` |
//! | `timestamp(<unit>)`, `timestamp(<unit>, <tz>)` | `Timestamp`, unit `s`, `ms`, `us` or `ns` |
//! | `decimal(<precision>, <scale>)` | `Decimal128` |
//!
//! Accepted aliases: `bool`, `tinyint`, `smallint`, `int`, `integer`, `bigint`, `long`,
//! `float`, `real`, `double`, `string`, `text`, `varchar`, `bytes`, `date`.

use datafusion::arrow::datatypes::{DataType, TimeUnit};

use super::error::ScriptUdfError;

/// Largest decimal precision `Decimal128` holds.
const MAX_DECIMAL_PRECISION: u8 = 38;

/// The canonical name of a supported type, or the typed error for an unsupported one.
pub fn type_name(data_type: &DataType) -> Result<String, ScriptUdfError> {
    Ok(match data_type {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "int8".into(),
        DataType::Int16 => "int16".into(),
        DataType::Int32 => "int32".into(),
        DataType::Int64 => "int64".into(),
        DataType::UInt8 => "uint8".into(),
        DataType::UInt16 => "uint16".into(),
        DataType::UInt32 => "uint32".into(),
        DataType::UInt64 => "uint64".into(),
        DataType::Float32 => "float32".into(),
        DataType::Float64 => "float64".into(),
        DataType::Utf8 => "utf8".into(),
        DataType::LargeUtf8 => "large_utf8".into(),
        DataType::Binary => "binary".into(),
        DataType::LargeBinary => "large_binary".into(),
        DataType::Date32 => "date32".into(),
        DataType::Timestamp(unit, None) => format!("timestamp({})", unit_name(unit)),
        DataType::Timestamp(unit, Some(tz)) => format!("timestamp({}, {tz})", unit_name(unit)),
        DataType::Decimal128(precision, scale) => format!("decimal({precision}, {scale})"),
        other => {
            return Err(ScriptUdfError::UnsupportedType {
                type_name: other.to_string(),
            });
        }
    })
}

fn unit_name(unit: &TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

fn parse_unit(text: &str) -> Option<TimeUnit> {
    match text {
        "s" => Some(TimeUnit::Second),
        "ms" => Some(TimeUnit::Millisecond),
        "us" => Some(TimeUnit::Microsecond),
        "ns" => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

/// Parse a type name; see the module docs for the grammar.
pub fn parse_type(text: &str) -> Result<DataType, ScriptUdfError> {
    let unsupported = || ScriptUdfError::UnsupportedType {
        type_name: text.to_string(),
    };
    let lowered = text.trim().to_ascii_lowercase();
    let simple = match lowered.as_str() {
        "boolean" | "bool" => Some(DataType::Boolean),
        "int8" | "tinyint" => Some(DataType::Int8),
        "int16" | "smallint" => Some(DataType::Int16),
        "int32" | "int" | "integer" => Some(DataType::Int32),
        "int64" | "bigint" | "long" => Some(DataType::Int64),
        "uint8" => Some(DataType::UInt8),
        "uint16" => Some(DataType::UInt16),
        "uint32" => Some(DataType::UInt32),
        "uint64" => Some(DataType::UInt64),
        "float32" | "float" | "real" => Some(DataType::Float32),
        "float64" | "double" => Some(DataType::Float64),
        "utf8" | "string" | "text" | "varchar" => Some(DataType::Utf8),
        "large_utf8" => Some(DataType::LargeUtf8),
        "binary" | "bytes" => Some(DataType::Binary),
        "large_binary" => Some(DataType::LargeBinary),
        "date32" | "date" => Some(DataType::Date32),
        _ => None,
    };
    if let Some(data_type) = simple {
        return Ok(data_type);
    }
    let (head, rest) = lowered.split_once('(').ok_or_else(unsupported)?;
    let inner = rest.strip_suffix(')').ok_or_else(unsupported)?;
    match head.trim() {
        "timestamp" => {
            // The zone keeps its case, so read it from the original text.
            let original_inner = &text.trim()[head.len() + 1..text.trim().len() - 1];
            let (unit, zone) = match original_inner.split_once(',') {
                Some((unit, zone)) => (unit.trim(), Some(zone.trim())),
                None => (original_inner.trim(), None),
            };
            let unit = parse_unit(&unit.to_ascii_lowercase()).ok_or_else(unsupported)?;
            let zone = zone.filter(|z| !z.is_empty()).map(Into::into);
            Ok(DataType::Timestamp(unit, zone))
        }
        "decimal" | "decimal128" => {
            let (precision, scale) = inner.split_once(',').ok_or_else(unsupported)?;
            let precision: u8 = precision.trim().parse().map_err(|_| unsupported())?;
            let scale: i8 = scale.trim().parse().map_err(|_| unsupported())?;
            if precision == 0
                || precision > MAX_DECIMAL_PRECISION
                || scale < 0
                || scale > precision as i8
            {
                return Err(unsupported());
            }
            Ok(DataType::Decimal128(precision, scale))
        }
        _ => Err(unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_name_roundtrip() {
        for text in [
            "boolean",
            "int8",
            "int64",
            "uint64",
            "float32",
            "float64",
            "utf8",
            "large_utf8",
            "binary",
            "large_binary",
            "date32",
            "timestamp(us)",
            "timestamp(ns, UTC)",
            "timestamp(ms, Europe/Paris)",
            "decimal(10, 2)",
        ] {
            let parsed = parse_type(text).expect(text);
            assert_eq!(type_name(&parsed).expect("name"), text);
        }
    }

    #[test]
    fn test_aliases() {
        assert_eq!(parse_type("BIGINT").expect("type"), DataType::Int64);
        assert_eq!(parse_type("String").expect("type"), DataType::Utf8);
        assert_eq!(parse_type("double").expect("type"), DataType::Float64);
    }

    #[test]
    fn test_nested_rejected() {
        for text in [
            "list<int64>",
            "struct",
            "map",
            "decimal(40, 2)",
            "timestamp(h)",
            "int128",
        ] {
            assert!(
                matches!(
                    parse_type(text),
                    Err(ScriptUdfError::UnsupportedType { .. })
                ),
                "{text}"
            );
        }
        assert!(
            type_name(&DataType::List(std::sync::Arc::new(
                datafusion::arrow::datatypes::Field::new("i", DataType::Int32, true)
            )))
            .is_err()
        );
    }
}
