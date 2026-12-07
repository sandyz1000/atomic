//! The reference a plan carries for a script UDF.
//!
//! A UDF registered by name travels as an empty buffer. A script UDF travels as [`TAG`]
//! followed by a protobuf message with the language, source and signature, so the two forms
//! never collide and a decoder can tell them apart from the first byte.
//!
//! The reference also carries the sandbox limits the driver asked for. A worker applies the
//! lower of those and its own (`ATOMIC_CODE_*`), so a plan can tighten a worker's limits and can
//! never loosen them.

use std::time::Duration;

use atomic_compute::sandbox::{Language, SandboxLimits};
use datafusion::logical_expr::Volatility;
use prost::Message;

use super::ScriptUdfSpec;
use super::error::ScriptUdfError;
use super::types::{parse_type, type_name};

/// First byte of a script UDF reference.
pub const TAG: u8 = 0x53;

const VERSION: u32 = 1;

const LANG_JS: u32 = 1;
const LANG_PYTHON: u32 = 2;

#[derive(Clone, PartialEq, prost::Message)]
struct ScriptUdfProto {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(uint32, tag = "3")]
    language: u32,
    #[prost(string, tag = "4")]
    source: String,
    #[prost(string, repeated, tag = "5")]
    arg_types: Vec<String>,
    #[prost(string, tag = "6")]
    return_type: String,
    #[prost(uint32, tag = "7")]
    volatility: u32,
    #[prost(uint64, tag = "8")]
    timeout_ms: u64,
    #[prost(uint64, tag = "9")]
    heap_bytes: u64,
    #[prost(uint64, tag = "10")]
    max_output_bytes: u64,
}

fn volatility_code(volatility: Volatility) -> u32 {
    match volatility {
        Volatility::Immutable => 0,
        Volatility::Stable => 1,
        Volatility::Volatile => 2,
    }
}

/// Append the reference for `spec`, with the limits it was registered under, to `buf`.
pub fn encode(
    spec: &ScriptUdfSpec,
    limits: &SandboxLimits,
    buf: &mut Vec<u8>,
) -> Result<(), ScriptUdfError> {
    let message = ScriptUdfProto {
        version: VERSION,
        name: spec.name.clone(),
        language: match spec.language {
            Language::JavaScript => LANG_JS,
            Language::Python => LANG_PYTHON,
        },
        source: spec.source.clone(),
        arg_types: spec
            .arg_types
            .iter()
            .map(type_name)
            .collect::<Result<_, _>>()?,
        return_type: type_name(&spec.return_type)?,
        volatility: volatility_code(spec.volatility),
        timeout_ms: u64::try_from(limits.timeout.as_millis()).unwrap_or(u64::MAX),
        heap_bytes: limits.heap_bytes as u64,
        max_output_bytes: limits.max_output_bytes as u64,
    };
    buf.push(TAG);
    message
        .encode(buf)
        .map_err(|e| ScriptUdfError::Wire(e.to_string()))
}

/// Whether `buf` is a script UDF reference.
pub fn is_script_reference(buf: &[u8]) -> bool {
    buf.first() == Some(&TAG)
}

/// A script UDF reference read from a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptReference {
    pub spec: ScriptUdfSpec,
    /// The limits the sender asked for; fields it did not set keep the defaults.
    pub requested: SandboxLimits,
}

/// The lower of each limit in `a` and `b`.
pub fn lowest(a: &SandboxLimits, b: &SandboxLimits) -> SandboxLimits {
    SandboxLimits {
        timeout: a.timeout.min(b.timeout),
        heap_bytes: a.heap_bytes.min(b.heap_bytes),
        max_output_bytes: a.max_output_bytes.min(b.max_output_bytes),
        max_source_bytes: a.max_source_bytes.min(b.max_source_bytes),
    }
}

/// Read the reference in `buf`, which must start with [`TAG`].
pub fn decode(buf: &[u8]) -> Result<ScriptReference, ScriptUdfError> {
    let body = buf
        .strip_prefix(&[TAG])
        .ok_or_else(|| ScriptUdfError::Wire("not a script UDF reference".into()))?;
    let message = ScriptUdfProto::decode(body).map_err(|e| ScriptUdfError::Wire(e.to_string()))?;
    if message.version != VERSION {
        return Err(ScriptUdfError::Wire(format!(
            "script UDF '{}' has wire version {}, this build reads {VERSION}",
            message.name, message.version
        )));
    }
    let language = match message.language {
        LANG_JS => Language::JavaScript,
        LANG_PYTHON => Language::Python,
        other => {
            return Err(ScriptUdfError::Wire(format!(
                "script UDF '{}' has unknown language code {other}",
                message.name
            )));
        }
    };
    let volatility = match message.volatility {
        0 => Volatility::Immutable,
        1 => Volatility::Stable,
        2 => Volatility::Volatile,
        other => {
            return Err(ScriptUdfError::Wire(format!(
                "script UDF '{}' has unknown volatility code {other}",
                message.name
            )));
        }
    };
    let spec = ScriptUdfSpec {
        name: message.name,
        language,
        source: message.source,
        arg_types: message
            .arg_types
            .iter()
            .map(|t| parse_type(t))
            .collect::<Result<_, _>>()?,
        return_type: parse_type(&message.return_type)?,
        volatility,
    };
    spec.check()?;
    let mut requested = SandboxLimits::default();
    if message.timeout_ms > 0 {
        requested.timeout = Duration::from_millis(message.timeout_ms);
    }
    if message.heap_bytes > 0 {
        requested.heap_bytes = usize::try_from(message.heap_bytes).unwrap_or(usize::MAX);
    }
    if message.max_output_bytes > 0 {
        requested.max_output_bytes =
            usize::try_from(message.max_output_bytes).unwrap_or(usize::MAX);
    }
    Ok(ScriptReference { spec, requested })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};

    use super::*;

    fn spec() -> ScriptUdfSpec {
        ScriptUdfSpec {
            name: "scale".into(),
            language: Language::Python,
            source: "lambda a, b: a * b".into(),
            arg_types: vec![DataType::Int64, DataType::Decimal128(10, 2)],
            return_type: DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            volatility: Volatility::Stable,
        }
    }

    #[test]
    fn test_roundtrip() {
        let limits = SandboxLimits {
            timeout: Duration::from_millis(1500),
            heap_bytes: 64 * 1024 * 1024,
            ..SandboxLimits::default()
        };
        let mut buf = Vec::new();
        encode(&spec(), &limits, &mut buf).expect("encode");

        assert!(is_script_reference(&buf));
        let reference = decode(&buf).expect("decode");
        assert_eq!(reference.spec, spec());
        assert_eq!(reference.requested, limits);
    }

    #[test]
    fn test_lowest_wins() {
        let low = SandboxLimits {
            timeout: Duration::from_secs(1),
            heap_bytes: 1 << 30,
            ..SandboxLimits::default()
        };
        let high = SandboxLimits {
            timeout: Duration::from_secs(90),
            heap_bytes: 1 << 20,
            ..SandboxLimits::default()
        };

        let merged = lowest(&low, &high);

        assert_eq!(merged.timeout, Duration::from_secs(1));
        assert_eq!(merged.heap_bytes, 1 << 20);
    }

    #[test]
    fn test_empty_not_script() {
        assert!(!is_script_reference(&[]));
        assert!(decode(&[]).is_err());
    }

    #[test]
    fn test_garbage_wire() {
        assert!(matches!(
            decode(&[TAG, 0xff, 0xff, 0xff]),
            Err(ScriptUdfError::Wire(_))
        ));
    }

    #[test]
    fn test_future_version() {
        let mut body = ScriptUdfProto {
            version: 99,
            ..ScriptUdfProto::default()
        }
        .encode_to_vec();
        body.insert(0, TAG);
        assert!(matches!(decode(&body), Err(ScriptUdfError::Wire(m)) if m.contains("version 99")));
    }
}
