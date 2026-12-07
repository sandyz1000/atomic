use std::time::Duration;

use serde::Deserialize;

const MIB: usize = 1024 * 1024;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
pub const DEFAULT_HEAP_BYTES: usize = 256 * MIB;
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 64 * MIB;
pub const DEFAULT_MAX_SOURCE_BYTES: usize = 64 * 1024;

/// Resource limits for one sandboxed job. Defaults follow the code-execution policy: 60 s
/// wall clock, 256 MiB memory, 64 MiB output, 64 KiB source.
///
/// Environment overrides (read by [`SandboxLimits::from_env`]): `ATOMIC_CODE_TIMEOUT_SECS`,
/// `ATOMIC_CODE_HEAP_MB`, `ATOMIC_CODE_MAX_OUTPUT_MB`, `ATOMIC_CODE_MAX_SOURCE_BYTES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxLimits {
    /// Wall-clock budget for one job.
    pub timeout: Duration,
    /// JS: V8 heap limit. Python: address-space and resident-memory limit of the subprocess.
    pub heap_bytes: usize,
    pub max_output_bytes: usize,
    pub max_source_bytes: usize,
}

impl Default for SandboxLimits {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
            heap_bytes: DEFAULT_HEAP_BYTES,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_source_bytes: DEFAULT_MAX_SOURCE_BYTES,
        }
    }
}

fn env_num(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

impl SandboxLimits {
    /// Defaults overridden by the `ATOMIC_CODE_*` environment variables.
    pub fn from_env() -> Self {
        let mut limits = Self::default();
        if let Some(secs) = env_num("ATOMIC_CODE_TIMEOUT_SECS").filter(|v| *v > 0) {
            limits.timeout = Duration::from_secs(secs);
        }
        if let Some(mb) = env_num("ATOMIC_CODE_HEAP_MB").filter(|v| *v > 0) {
            limits.heap_bytes = mb as usize * MIB;
        }
        if let Some(mb) = env_num("ATOMIC_CODE_MAX_OUTPUT_MB").filter(|v| *v > 0) {
            limits.max_output_bytes = mb as usize * MIB;
        }
        if let Some(bytes) = env_num("ATOMIC_CODE_MAX_SOURCE_BYTES").filter(|v| *v > 0) {
            limits.max_source_bytes = bytes as usize;
        }
        limits
    }

    /// Parse the camelCase JSON form the bindings accept. Missing fields keep `base`'s value.
    pub fn from_json(base: Self, json: &str) -> Result<Self, serde_json::Error> {
        let patch: LimitsPatch = serde_json::from_str(json)?;
        let mut limits = base;
        if let Some(ms) = patch.timeout_ms {
            limits.timeout = Duration::from_millis(ms.max(1));
        }
        if let Some(mb) = patch.heap_mb {
            limits.heap_bytes = (mb.max(8) as usize).saturating_mul(MIB);
        }
        if let Some(bytes) = patch.max_output_bytes {
            limits.max_output_bytes = bytes as usize;
        }
        if let Some(bytes) = patch.max_source_bytes {
            limits.max_source_bytes = bytes as usize;
        }
        Ok(limits)
    }

    pub(crate) fn check_source(&self, source: &str) -> Result<(), super::SandboxError> {
        if source.len() > self.max_source_bytes {
            return Err(super::SandboxError::SourceTooLarge {
                len: source.len(),
                max: self.max_source_bytes,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LimitsPatch {
    timeout_ms: Option<u64>,
    heap_mb: Option<u64>,
    max_output_bytes: Option<u64>,
    max_source_bytes: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_patch() {
        let l = SandboxLimits::from_json(SandboxLimits::default(), r#"{"timeoutMs":500}"#).unwrap();
        assert_eq!(l.timeout, Duration::from_millis(500));
        assert_eq!(l.heap_bytes, DEFAULT_HEAP_BYTES);
    }

    #[test]
    fn test_unknown_field() {
        assert!(SandboxLimits::from_json(SandboxLimits::default(), r#"{"nope":1}"#).is_err());
    }
}
