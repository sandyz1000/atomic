//! The string form of sandbox calls used by the language bindings: arguments are plain
//! strings, the result is one JSON document, and nothing is thrown for a failed function.
//!
//! Success: `{"ok":true,"rows":[...],"rowsIn":N,"rowsOut":M,"durationMs":D}`.
//! Failure: `{"ok":false,"error":{"kind":"...","message":"...","line":L,"column":C,"rowIndex":R}}`
//! (`line`, `column` and `rowIndex` are `null` when not applicable).

use serde::Serialize;

use super::{
    Language, SandboxError, SandboxLimits, SandboxOp, SandboxOutput, SandboxResult, SandboxRunner,
};

#[derive(Serialize)]
struct Failure<'a> {
    ok: bool,
    error: &'a super::ErrorReport,
}

fn render(result: SandboxResult<SandboxOutput>) -> String {
    match result {
        Ok(out) => format!(
            r#"{{"ok":true,"rows":{},"rowsIn":{},"rowsOut":{},"durationMs":{}}}"#,
            out.rows_json,
            out.rows_in,
            out.rows_out,
            out.duration.as_millis()
        ),
        Err(e) => render_error(&e),
    }
}

fn render_error(e: &SandboxError) -> String {
    let report = e.to_report();
    serde_json::to_string(&Failure {
        ok: false,
        error: &report,
    })
    .unwrap_or_else(|_| {
        r#"{"ok":false,"error":{"kind":"internal","message":"unserializable error"}}"#.into()
    })
}

fn parse_args(
    language: &str,
    limits_json: Option<&str>,
) -> SandboxResult<(Language, SandboxLimits)> {
    let language = language.parse::<Language>()?;
    let base = SandboxLimits::from_env();
    let limits = match limits_json.map(str::trim).filter(|s| !s.is_empty()) {
        Some(json) => SandboxLimits::from_json(base, json)
            .map_err(|e| SandboxError::InvalidInput(format!("limits: {e}")))?,
        None => base,
    };
    Ok((language, limits))
}

impl SandboxRunner {
    /// [`run`](Self::run) with string arguments, returning the JSON envelope described in the
    /// module docs. `limits_json` is `{"timeoutMs","heapMb","maxOutputBytes","maxSourceBytes"}`,
    /// any subset, over the environment defaults.
    pub fn transform_json(
        &self,
        language: &str,
        op: &str,
        source: &str,
        rows_json: &str,
        limits_json: Option<&str>,
    ) -> String {
        render(
            parse_args(language, limits_json).and_then(|(language, limits)| {
                let op = op.parse::<SandboxOp>()?;
                self.run(language, op, source, rows_json, &limits)
            }),
        )
    }

    /// [`dry_run`](Self::dry_run) with string arguments; same envelope.
    pub fn dry_run_json(
        &self,
        language: &str,
        op: &str,
        source: &str,
        rows_json: &str,
        sample_rows: Option<usize>,
        limits_json: Option<&str>,
    ) -> String {
        render(
            parse_args(language, limits_json).and_then(|(language, limits)| {
                let op = op.parse::<SandboxOp>()?;
                self.dry_run(language, op, source, rows_json, sample_rows, &limits)
            }),
        )
    }

    /// [`validate`](Self::validate) with string arguments: `{"ok":true}` or the failure envelope.
    pub fn validate_json(&self, language: &str, source: &str, limits_json: Option<&str>) -> String {
        match parse_args(language, limits_json)
            .and_then(|(language, limits)| self.validate(language, source, &limits))
        {
            Ok(()) => r#"{"ok":true}"#.to_string(),
            Err(e) => render_error(&e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ok_envelope() {
        let text = SandboxRunner::new().transform_json(
            "python",
            "map",
            "lambda x: x + 1",
            "[1,2]",
            Some(r#"{"timeoutMs":5000}"#),
        );
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["ok"], true);
        assert_eq!(v["rows"], serde_json::json!([2, 3]));
        assert_eq!(v["rowsIn"], 2);
    }

    #[test]
    fn test_error_envelope() {
        let text =
            SandboxRunner::new().transform_json("python", "bogus", "lambda x: x", "[1]", None);
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["ok"], false);
        assert_eq!(v["error"]["kind"], "invalid_input");
    }

    #[test]
    fn test_bad_limits() {
        let text = SandboxRunner::new().transform_json("js", "map", "x => x", "[1]", Some("{nope"));
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["error"]["kind"], "invalid_input");
    }
}
