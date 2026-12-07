//! The one-line-header reply format both language harnesses speak: `K<rows_in>,<rows_out>\n<json>`
//! on success, `E<json error>` on a typed failure.

use serde::Deserialize;

use super::{SandboxError, SandboxResult, SourceLocation};

#[derive(Debug)]
pub(crate) struct Reply {
    pub rows_in: usize,
    pub rows_out: usize,
    pub body: String,
}

#[derive(Debug, Deserialize)]
struct ErrorInfo {
    kind: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    line: Option<u32>,
    #[serde(default)]
    column: Option<u32>,
    #[serde(default)]
    row_index: Option<usize>,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    expected: Option<String>,
    #[serde(default)]
    got: Option<String>,
}

/// Parse a harness reply. `first_line_prefix` is the number of characters the harness put
/// before the user's source on its first line; columns on line 1 are shifted back by it.
pub(crate) fn parse_reply(
    raw: String,
    first_line_prefix: u32,
    max_output: usize,
) -> SandboxResult<Reply> {
    if let Some(rest) = raw.strip_prefix('K') {
        let (header, body) = rest
            .split_once('\n')
            .ok_or_else(|| SandboxError::Internal("malformed harness reply".into()))?;
        let (rows_in, rows_out) = header
            .split_once(',')
            .and_then(|(a, b)| Some((a.parse().ok()?, b.parse().ok()?)))
            .ok_or_else(|| SandboxError::Internal("malformed harness reply header".into()))?;
        if body.len() > max_output {
            return Err(SandboxError::OutputTooLarge {
                limit_bytes: max_output,
            });
        }
        return Ok(Reply {
            rows_in,
            rows_out,
            body: body.to_string(),
        });
    }
    let Some(json) = raw.strip_prefix('E') else {
        return Err(SandboxError::Internal("unrecognized harness reply".into()));
    };
    let info: ErrorInfo = serde_json::from_str(json)
        .map_err(|e| SandboxError::Internal(format!("malformed harness error: {e}")))?;
    Err(into_error(info, first_line_prefix))
}

fn into_error(info: ErrorInfo, first_line_prefix: u32) -> SandboxError {
    let column = match (info.line, info.column) {
        (Some(1), Some(c)) => Some(c.saturating_sub(first_line_prefix).max(1)),
        (_, c) => c,
    };
    let at = SourceLocation {
        line: info.line,
        column,
        row_index: info.row_index,
    };
    let message = info.message;
    match info.kind.as_str() {
        "syntax" => SandboxError::Syntax { message, at },
        "rejected" => SandboxError::Rejected { message, at },
        "wrong_return_type" => SandboxError::WrongReturnType {
            op: info.op.unwrap_or_default(),
            expected: info.expected.unwrap_or_default(),
            got: info.got.unwrap_or_default(),
            at,
        },
        "not_serializable" => SandboxError::NotSerializable { message, at },
        "unsupported_key" => SandboxError::UnsupportedKey { message, at },
        "invalid_input" => SandboxError::InvalidInput(message),
        "memory" => SandboxError::MemoryLimit { limit_bytes: 0 },
        "unavailable" => SandboxError::Unavailable {
            language: "python".into(),
            reason: message,
        },
        _ => SandboxError::Runtime { message, at },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ok_reply() {
        let r = parse_reply("K3,2\n[1,2]".into(), 0, 100).unwrap();
        assert_eq!((r.rows_in, r.rows_out, r.body.as_str()), (3, 2, "[1,2]"));
    }

    #[test]
    fn test_output_cap() {
        let err = parse_reply("K1,1\n[123456]".into(), 0, 3).unwrap_err();
        assert_eq!(err.kind(), "output_too_large");
    }

    #[test]
    fn test_prefix_shift() {
        let err = parse_reply(
            r#"E{"kind":"runtime","message":"boom","line":1,"column":12,"row_index":4}"#.into(),
            9,
            100,
        )
        .unwrap_err();
        let at = err.location().unwrap();
        assert_eq!(
            (at.line, at.column, at.row_index),
            (Some(1), Some(3), Some(4))
        );
    }
}
