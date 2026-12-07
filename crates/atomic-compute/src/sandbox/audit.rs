//! Append-only JSONL audit log of agent code executions.
//!
//! One line per execution: timestamp, origin, language, source SHA-256, the full source, input
//! row count, duration and outcome. It records the failure kind only, never the error message,
//! and never any row data: messages can quote values from the data.
//!
//! The path comes from `ATOMIC_AUDIT_LOG` (or [`AuditLog::to_path`]). With no path the log is
//! disabled. A failed write is logged as a warning and does not fail the job.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use sha2::{Digest, Sha256};

static WRITE_LOCK: Mutex<()> = Mutex::new(());

/// Where an execution was requested from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditOrigin {
    /// `SandboxRunner` (local mode, dry runs, validation).
    Sandbox,
    /// A Python or JavaScript step executed by a worker.
    Worker,
}

pub(crate) struct AuditEntry<'a> {
    pub origin: AuditOrigin,
    pub mode: &'a str,
    pub language: &'a str,
    pub op: Option<&'a str>,
    pub source: &'a str,
    pub source_sha256_of: Option<&'a [u8]>,
    pub input_rows: Option<usize>,
    pub duration: Duration,
    pub outcome: &'a str,
}

#[derive(Serialize)]
struct Line<'a> {
    ts_ms: u128,
    origin: AuditOrigin,
    mode: &'a str,
    language: &'a str,
    op: Option<&'a str>,
    source_sha256: String,
    source: &'a str,
    input_rows: Option<usize>,
    duration_ms: u128,
    outcome: &'a str,
}

/// Destination of audit lines.
#[derive(Debug, Clone, Default)]
pub struct AuditLog {
    path: Option<PathBuf>,
}

impl AuditLog {
    /// Reads `ATOMIC_AUDIT_LOG`; disabled when unset or empty.
    pub fn from_env() -> Self {
        let path = std::env::var_os("ATOMIC_AUDIT_LOG")
            .filter(|p| !p.is_empty())
            .map(PathBuf::from);
        Self { path }
    }

    pub fn to_path(path: impl Into<PathBuf>) -> Self {
        Self {
            path: Some(path.into()),
        }
    }

    pub fn disabled() -> Self {
        Self { path: None }
    }

    pub fn is_enabled(&self) -> bool {
        self.path.is_some()
    }

    pub(crate) fn record(&self, entry: &AuditEntry<'_>) {
        let Some(path) = &self.path else { return };
        // The hash covers the shipped bytes: the source text, or the pickled function for
        // Python worker steps where no source text exists.
        let digest = Sha256::digest(entry.source_sha256_of.unwrap_or(entry.source.as_bytes()));
        let line = Line {
            ts_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0),
            origin: entry.origin,
            mode: entry.mode,
            language: entry.language,
            op: entry.op,
            source_sha256: digest.iter().map(|b| format!("{b:02x}")).collect(),
            source: entry.source,
            input_rows: entry.input_rows,
            duration_ms: entry.duration.as_millis(),
            outcome: entry.outcome,
        };
        let Ok(mut text) = serde_json::to_string(&line) else {
            return;
        };
        text.push('\n');
        let _guard = WRITE_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let written = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut f| f.write_all(text.as_bytes()));
        if let Err(e) = written {
            log::warn!("audit log write to {} failed: {e}", path.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_append_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let log = AuditLog::to_path(&path);
        for outcome in ["ok", "timeout"] {
            log.record(&AuditEntry {
                origin: AuditOrigin::Sandbox,
                mode: "run",
                language: "js",
                op: Some("map"),
                source: "x => x",
                source_sha256_of: None,
                input_rows: Some(3),
                duration: Duration::from_millis(5),
                outcome,
            });
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["outcome"], "timeout");
        assert_eq!(lines[0]["source"], "x => x");
        assert_eq!(lines[0]["source_sha256"].as_str().unwrap().len(), 64);
    }

    #[test]
    fn test_disabled_noop() {
        AuditLog::disabled().record(&AuditEntry {
            origin: AuditOrigin::Worker,
            mode: "run",
            language: "python",
            op: None,
            source: "",
            source_sha256_of: None,
            input_rows: None,
            duration: Duration::ZERO,
            outcome: "ok",
        });
    }
}
