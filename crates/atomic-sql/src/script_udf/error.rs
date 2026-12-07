use atomic_compute::runtimes::code_policy::CodeShippingError;
use atomic_compute::sandbox::SandboxError;

/// A script UDF that cannot be registered, decoded or evaluated. Every failure is a typed value;
/// none of the messages quote row data, only the index of the row (within the Arrow batch the
/// function was called on).
#[derive(Debug, thiserror::Error)]
pub enum ScriptUdfError {
    /// The declaration is malformed: bad name, no arguments, source too large.
    #[error("script_udf[invalid_spec] '{name}': {reason}")]
    InvalidSpec { name: String, reason: String },

    /// A declared argument or return type is not one of the supported scalar types.
    #[error(
        "script_udf[unsupported_type]: type '{type_name}' is not supported; script UDFs take and \
         return boolean, integer, float, utf8, binary, date32, timestamp and decimal types, not \
         nested types"
    )]
    UnsupportedType { type_name: String },

    /// The sandbox refused or failed the function: syntax error, runtime error, timeout, memory
    /// or output limit. `source.kind()` names which.
    #[error("script_udf[{}] '{name}': {source}", .source.kind())]
    Sandbox {
        name: String,
        /// Boxed: a sandbox error is large, and every conversion returns this type.
        #[source]
        source: Box<SandboxError>,
    },

    /// An argument value cannot be sent to the function, or a returned value does not fit the
    /// declared type.
    #[error("script_udf[bad_value] '{name}': row {row}: {reason}")]
    Value {
        name: String,
        row: usize,
        reason: String,
    },

    /// The function returned a different number of results than there were rows.
    #[error("script_udf[bad_result] '{name}': {reason}")]
    BadResult { name: String, reason: String },

    /// This process may not run shipped code. The message starts with the stable code
    /// `code_shipping_disabled` or `code_shipping_no_token`.
    #[error("{0}")]
    CodeShipping(#[from] CodeShippingError),

    /// The UDF reference in a plan is malformed or from a newer wire version.
    #[error("script_udf[wire] {0}")]
    Wire(String),
}

impl ScriptUdfError {
    /// Stable machine-readable tag.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::InvalidSpec { .. } => "invalid_spec",
            Self::UnsupportedType { .. } => "unsupported_type",
            Self::Sandbox { source, .. } => source.kind(),
            Self::Value { .. } => "bad_value",
            Self::BadResult { .. } => "bad_result",
            Self::CodeShipping(e) => e.code(),
            Self::Wire(_) => "wire",
        }
    }

    /// Line, column (1-based, in the function's source) and row (0-based, within the batch) of
    /// the failure, where they are known.
    pub fn location(&self) -> (Option<u32>, Option<u32>, Option<usize>) {
        match self {
            Self::Sandbox { source, .. } => source
                .location()
                .map_or((None, None, None), |at| (at.line, at.column, at.row_index)),
            Self::Value { row, .. } => (None, None, Some(*row)),
            _ => (None, None, None),
        }
    }

    /// A declaration that cannot be accepted, with the reason.
    pub fn invalid(name: &str, reason: impl Into<String>) -> Self {
        Self::InvalidSpec {
            name: name.to_string(),
            reason: reason.into(),
        }
    }
}

/// The kind tag of an error message that came from a script UDF, wherever it traveled.
///
/// A worker reports a failure as text, so the driver recovers the tag from the
/// `script_udf[<kind>]` marker or the `code_shipping_` code the message carries.
pub fn kind_in_message(message: &str) -> Option<&str> {
    if let Some(start) = message.find("script_udf[") {
        let rest = &message[start + "script_udf[".len()..];
        return rest.split_once(']').map(|(kind, _)| kind);
    }
    ["code_shipping_disabled", "code_shipping_no_token"]
        .into_iter()
        .find(|code| message.contains(&format!("{code}:")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_kind_in_message() {
        assert_eq!(
            kind_in_message("stage 1 task 0: External error: script_udf[timeout] 'f': timed out"),
            Some("timeout")
        );
        assert_eq!(
            kind_in_message("External error: code_shipping_disabled: this worker does not run"),
            Some("code_shipping_disabled")
        );
        assert_eq!(kind_in_message("plain failure"), None);
    }

    #[test]
    fn test_sandbox_kind() {
        let error = ScriptUdfError::Sandbox {
            name: "f".into(),
            source: Box::new(SandboxError::Timeout { limit_ms: 5 }),
        };
        assert_eq!(error.kind(), "timeout");
        assert!(error.to_string().starts_with("script_udf[timeout] 'f'"));
    }
}
